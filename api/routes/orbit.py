"""Project batch scheduling research, dry runs and explicit owner changes."""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated

from fastapi import APIRouter, Depends, Request, Response
from sqlalchemy import select
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from api.dependencies import get_app_settings, get_database, require_api_permission
from api.errors import APIError, ConflictError, ServiceUnavailableError
from api.schemas.orbit import (
    OrbitSnapshot,
    PolicyApplication,
    PolicyPreview,
    PolicyProposal,
    PolicyReference,
    PolicyRevision,
    PolicyRollback,
    PolicyShadow,
    PolicyState,
)
from api.services.orbit_snapshot import (
    begin_read_view,
    read_project_view,
    render_snapshot,
    shadow_decisions,
)
from core.config import Settings
from core.database import Database
from core.rbac import Permission, PermissionDenied, Principal, PrincipalKind, has_permission
from models.scheduling import SchedulerPolicyRevision
from repositories.clock import database_utcnow
from repositories.scheduler_policy import PolicyConflict, change_policy, latest_revision

router = APIRouter(
    prefix="/api/v1/orbit",
    tags=["orbit"],
    dependencies=[Depends(require_api_permission(Permission.WORKER_READ))],
)


def _project(
    principal: Annotated[Principal, Depends(require_api_permission(Permission.TASK_READ))],
    response: Response,
) -> uuid.UUID:
    if principal.kind != PrincipalKind.API_KEY or principal.project_id is None:
        raise APIError(403, "PROJECT_KEY_REQUIRED", "Use a project API key for ORBIT")
    response.headers["Cache-Control"] = "private, no-store"
    return principal.project_id


ProjectId = Annotated[uuid.UUID, Depends(_project)]
Store = Annotated[Database, Depends(get_database)]
Config = Annotated[Settings, Depends(get_app_settings)]
Owner = Annotated[Principal, Depends(require_api_permission(Permission.SCHEDULER_MANAGE))]


def _demo(request: Request, settings: Settings) -> bool:
    return settings.app_env == "test" and getattr(request.app.state, "orbit_demo", False) is True


def _writable(settings: Settings) -> bool:
    return settings.scheduler_mode == "global" and settings.app_env != "production"


@asynccontextmanager
async def _read_view(db: Database) -> AsyncIterator[AsyncSession]:
    try:
        async with db.session() as session, session.begin():
            await begin_read_view(session)
            yield session
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError("ORBIT_STORE", "Could not read project state") from exc
    except ValueError as exc:
        # Do not echo invalid persisted inventory, labels or tasks into API errors.
        raise ConflictError("ORBIT_INVALID_STATE", "Invalid project or inventory data") from exc


def _reference(settings: Settings, revision: SchedulerPolicyRevision | None) -> PolicyReference:
    return PolicyReference(
        policy=revision.policy if revision else settings.scheduling_policy,
        version=revision.version if revision else 0,
        mode=settings.scheduler_mode,
        aging_interval_seconds=settings.scheduler_aging_interval_seconds,
    )


async def _snapshot(
    db: Database,
    project: uuid.UUID,
    settings: Settings,
    *,
    fake: bool,
    durations: dict[str, float] | None = None,
) -> OrbitSnapshot:
    async with _read_view(db) as session:
        captured_at = await database_utcnow(session)
        current = _reference(settings, await latest_revision(session, project))
        view = await read_project_view(session, project, fake=fake)
        return render_snapshot(view, current, captured_at, fake=fake, durations=durations or {})


@router.get("/snapshot")
async def project_snapshot(db: Store, project: ProjectId, settings: Config) -> OrbitSnapshot:
    """Export a consistent project queue and physical inventory without changing either."""
    return await _snapshot(db, project, settings, fake=False)


@router.get("/snapshot/fake")
async def demo_snapshot(
    request: Request, db: Store, project: ProjectId, settings: Config
) -> OrbitSnapshot:
    """Only explicitly isolated test applications can export fake accelerator state."""
    if not _demo(request, settings):
        raise APIError(403, "ORBIT_DEMO_REQUIRED", "Fake snapshots require an isolated demo")
    durations = getattr(request.app.state, "orbit_durations", {})
    return await _snapshot(db, project, settings, fake=True, durations=durations)


@router.get("/policy")
async def project_policy(
    db: Store,
    project: ProjectId,
    settings: Config,
    principal: Annotated[Principal, Depends(require_api_permission(Permission.TASK_READ))],
) -> PolicyState:
    """Return the project's policy and its latest 100 committed changes, newest first."""
    async with _read_view(db) as session:
        revisions = (
            await session.scalars(
                select(SchedulerPolicyRevision)
                .where(SchedulerPolicyRevision.project_id == project)
                .order_by(SchedulerPolicyRevision.version.desc())
                .limit(100)
            )
        ).all()
        current = _reference(settings, revisions[0] if revisions else None)
        return PolicyState(
            **current.model_dump(),
            writable=_writable(settings) and has_permission(principal, Permission.SCHEDULER_MANAGE),
            history=[PolicyRevision.model_validate(row) for row in revisions],
        )


async def _preview(
    session: AsyncSession, project: uuid.UUID, settings: Settings, proposal: PolicyProposal
) -> PolicyPreview:
    if settings.scheduler_mode != "global":
        raise ConflictError("ORBIT_POLICY_MODE", "Placement policies require global scheduling")
    current = _reference(settings, await latest_revision(session, project))
    if proposal.expected_version != current.version:
        raise ConflictError("ORBIT_POLICY_CONFLICT", "The project policy version has changed")
    return PolicyPreview(current=current.policy, candidate=proposal.policy, version=current.version)


@router.post("/policy/preview")
async def preview_policy(
    proposal: PolicyProposal, db: Store, project: ProjectId, settings: Config, owner: Owner
) -> PolicyPreview:
    """Validate a proposal and show its diff without changing the policy."""
    async with _read_view(db) as session:
        return await _preview(session, project, settings, proposal)


@router.post("/policy/shadow")
async def shadow_policy(
    request: Request,
    proposal: PolicyProposal,
    db: Store,
    project: ProjectId,
    settings: Config,
    owner: Owner,
) -> PolicyShadow:
    """Compare the current and proposed ranking independently for each queued task."""
    async with _read_view(db) as session:
        preview = await _preview(session, project, settings, proposal)
        view = await read_project_view(session, project, fake=_demo(request, settings))
        decisions = await shadow_decisions(session, view, preview.current, preview.candidate)
        return PolicyShadow(**preview.model_dump(), decisions=decisions)


async def _change(
    db: Database, settings: Settings, owner: Principal, change: PolicyRollback | PolicyApplication
) -> PolicyRevision:
    if not _writable(settings):
        raise APIError(403, "ORBIT_READ_ONLY", "This controller does not accept policy changes")
    try:
        async with db.session() as session, session.begin():
            row = await change_policy(
                session,
                principal=owner,
                default_policy=settings.scheduling_policy,
                policy=change.policy if isinstance(change, PolicyApplication) else None,
                expected_version=change.expected_version,
                request_id=change.request_id,
                experiment_id=change.experiment_id,
                snapshot_digest=change.snapshot_digest,
            )
            return PolicyRevision.model_validate(row)
    except PermissionDenied as exc:
        raise APIError(403, "PERMISSION_DENIED", "Project owner authorization required") from exc
    except PolicyConflict as exc:
        raise ConflictError("ORBIT_POLICY_CONFLICT", str(exc)) from exc
    except SQLAlchemyError as exc:
        raise ServiceUnavailableError("ORBIT_STORE", "Could not commit policy change") from exc


@router.post("/policy/apply", dependencies=[Depends(_project)])
async def apply_policy(
    change: PolicyApplication, db: Store, settings: Config, owner: Owner
) -> PolicyRevision:
    """Confirm a policy change for future decisions of this project only."""
    return await _change(db, settings, owner, change)


@router.post("/policy/rollback", dependencies=[Depends(_project)])
async def rollback_policy(
    change: PolicyRollback, db: Store, settings: Config, owner: Owner
) -> PolicyRevision:
    """Restore the previous policy as a new revision, even when the lab is unavailable."""
    return await _change(db, settings, owner, change)
