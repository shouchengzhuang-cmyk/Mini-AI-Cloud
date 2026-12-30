"""Project-local, append-only policy switches and their transactional audit."""

import uuid

from sqlalchemy import func, or_, select, text
from sqlalchemy.ext.asyncio import AsyncSession

from core.enums import ProjectRole
from core.rbac import (
    MembershipStatus,
    Permission,
    PermissionDenied,
    Principal,
    PrincipalKind,
    ProjectStatus,
    UserStatus,
    require_permission,
)
from models.identity import ApiKey, ProjectMembership, User
from models.scheduling import SchedulerPolicyRevision
from repositories.audit import AuditRepository
from repositories.clock import database_utcnow
from repositories.identity import ProjectRepository


class PolicyConflict(ValueError):
    """The caller must refresh the project state before issuing a new request."""


async def latest_revision(
    session: AsyncSession, project_id: uuid.UUID
) -> SchedulerPolicyRevision | None:
    return await session.scalar(
        select(SchedulerPolicyRevision)
        .where(SchedulerPolicyRevision.project_id == project_id)
        .order_by(SchedulerPolicyRevision.version.desc())
        .limit(1)
    )


async def _lock_owner(session: AsyncSession, principal: Principal) -> uuid.UUID:
    """Serialize revisions, including the first one, before rechecking current authority."""
    require_permission(principal, Permission.SCHEDULER_MANAGE)
    if principal.kind != PrincipalKind.API_KEY or principal.project_id is None:
        raise PermissionDenied(Permission.SCHEDULER_MANAGE)
    dialect = session.get_bind().dialect.name
    if dialect == "sqlite":
        # SQLite ignores FOR UPDATE. Reserve the writer before taking the first read.
        await session.execute(text("BEGIN IMMEDIATE"))
    project = await ProjectRepository.get(session, principal.project_id, for_update=True)
    if project is None or project.status != ProjectStatus.ACTIVE:
        raise PermissionDenied(Permission.SCHEDULER_MANAGE)
    now = func.clock_timestamp() if dialect == "postgresql" else func.current_timestamp()
    actor = await session.scalar(
        select(ApiKey.user_id)
        .join(User, User.id == ApiKey.user_id)
        .join(
            ProjectMembership,
            (ProjectMembership.user_id == ApiKey.user_id)
            & (ProjectMembership.project_id == ApiKey.project_id),
        )
        .where(
            ApiKey.id == principal.api_key_id,
            ApiKey.user_id == principal.user_id,
            ApiKey.project_id == project.id,
            ApiKey.revoked_at.is_(None),
            or_(ApiKey.expires_at.is_(None), ApiKey.expires_at > now),
            User.status == UserStatus.ACTIVE,
            ProjectMembership.status == MembershipStatus.ACTIVE,
            ProjectMembership.role == ProjectRole.OWNER,
        )
        .with_for_update()
    )
    if actor is None:
        raise PermissionDenied(Permission.SCHEDULER_MANAGE)
    return actor


async def change_policy(
    session: AsyncSession,
    *,
    principal: Principal,
    default_policy: str,
    policy: str | None,
    expected_version: int,
    request_id: uuid.UUID,
    experiment_id: str,
    snapshot_digest: str,
) -> SchedulerPolicyRevision:
    """Run as the first operation in a fresh transaction. None requests rollback."""
    actor = await _lock_owner(session, principal)
    project_id = principal.project_id
    assert project_id is not None
    operation = "rollback" if policy is None else "apply"
    replay = await session.scalar(
        select(SchedulerPolicyRevision).where(
            SchedulerPolicyRevision.project_id == project_id,
            SchedulerPolicyRevision.request_id == request_id,
        )
    )
    if replay is not None:
        if (
            replay.actor_user_id == actor
            and replay.operation == operation
            and replay.version == expected_version + 1
            and (policy is None or policy == replay.policy)
            and replay.experiment_id == experiment_id
            and replay.snapshot_digest == snapshot_digest
        ):
            return replay
        raise PolicyConflict("Request ID already belongs to a different change")

    current = await latest_revision(session, project_id)
    if expected_version != (current.version if current else 0):
        raise PolicyConflict("The project policy version has changed")
    previous = current.policy if current else default_policy
    if policy is None:
        if current is None:
            raise PolicyConflict("No preceding policy to restore")
        if current.experiment_id != experiment_id or current.snapshot_digest != snapshot_digest:
            raise PolicyConflict("Rollback must reference the active experiment and snapshot")
        policy = current.previous_policy
    if policy == previous:
        raise PolicyConflict("The requested policy is already active")

    revision = SchedulerPolicyRevision(
        project_id=project_id,
        version=expected_version + 1,
        request_id=request_id,
        actor_user_id=actor,
        policy=policy,
        previous_policy=previous,
        operation=operation,
        experiment_id=experiment_id,
        snapshot_digest=snapshot_digest,
        created_at=await database_utcnow(session),
    )
    session.add(revision)
    await AuditRepository.record(
        session,
        project_id=project_id,
        actor_type=principal.kind.value,
        actor_user_id=actor,
        api_key_id=principal.api_key_id,
        action=f"scheduler.policy.{operation}",
        resource_type="scheduler_policy_revision",
        resource_id=str(revision.version),
        outcome="success",
        request_id=str(request_id),
        source_ip=None,
        occurred_at=revision.created_at,
        details={
            "previous_policy": previous,
            "policy": policy,
            "experiment_id": experiment_id,
            "snapshot_digest": snapshot_digest,
        },
    )
    return revision
