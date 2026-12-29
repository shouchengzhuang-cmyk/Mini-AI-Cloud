"""Fenced ingestion of a trusted node collector's single-container evidence."""

from datetime import UTC, datetime, timedelta
from typing import Annotated
from uuid import UUID

from pydantic import AwareDatetime, BaseModel, ConfigDict, Field
from sqlalchemy import DateTime, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from core.enums import AllocationAuthority, RuntimeType, TaskStatus, WorkerStatus
from core.runtime_profiles import RuntimeProfileCatalog
from models.scheduling import ResourceReservation
from models.task import Task
from models.usage import TaskExecution
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.reservations import AllocationObservationConflict, ReservationRepository
from worker.kubernetes_runtime import TASK_CONTAINER_NAME

_Name = Annotated[
    str, Field(min_length=1, max_length=255, pattern=r"^[A-Za-z0-9][A-Za-z0-9._:/-]*$")
]
_AUTHORITY = AllocationAuthority.KUBERNETES_DEVICE_PLUGIN.value


class _Record(BaseModel):
    model_config = ConfigDict(extra="forbid", frozen=True, strict=True)


class PodIdentity(_Record):
    namespace: _Name
    name: _Name
    uid: _Name
    node: _Name
    job_uid: _Name
    container_name: _Name
    container_id: _Name


class DeviceAllocation(_Record):
    resource_name: _Name = Field(alias="resourceName")
    device_ids: tuple[_Name, ...] = Field(alias="deviceIds", min_length=1, max_length=256)


class ContainerResources(_Record):
    name: _Name
    devices: tuple[DeviceAllocation, ...] = Field(min_length=1, max_length=1)


class PodResources(_Record):
    namespace: _Name
    name: _Name
    containers: tuple[ContainerResources, ...] = Field(min_length=1, max_length=1)


class AllocationEvidence(_Record):
    project_id: UUID
    task_id: UUID
    execution_id: UUID
    worker_id: _Name
    worker_session_id: UUID
    observed_at: AwareDatetime
    source_node: _Name
    before: PodIdentity
    pod_resources: PodResources
    after: PodIdentity


def _utc(value: datetime) -> datetime:
    return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


def _check_pod(evidence: AllocationEvidence, execution: TaskExecution, task: Task) -> None:
    identity = evidence.before
    pod = evidence.pod_resources
    if (
        identity != evidence.after
        or identity.node != evidence.source_node
        or identity.node != task.kubernetes_node_name
        or identity.namespace != pod.namespace
        or identity.name != pod.name
        or identity.container_name != TASK_CONTAINER_NAME
        or pod.containers[0].name != identity.container_name
        or execution.runtime_type != RuntimeType.KUBERNETES.value
        or execution.runtime_resource_kind != "job"
        or execution.runtime_namespace != identity.namespace
        or execution.runtime_resource_uid != identity.job_uid
        or execution.observed_pod_uid != identity.uid
        or execution.observed_pod_name != identity.name
    ):
        raise AllocationObservationConflict("Pod or container identity mismatch")


async def record_pod_resources(
    session: AsyncSession, evidence: AllocationEvidence, catalog: RuntimeProfileCatalog
) -> bool:
    """Call in a fresh transaction. Return False on an exact replay; never renew the lease."""
    allocation = evidence.pod_resources.containers[0].devices[0]
    ids = tuple(sorted(allocation.device_ids))
    if len(set(ids)) != len(ids):
        raise AllocationObservationConflict("duplicate device identity")

    # Match the task transition lock order. Never trust preloaded identity-map objects.
    task = await session.get(Task, evidence.task_id, with_for_update=True, populate_existing=True)
    if (
        task is None
        or task.project_id != evidence.project_id
        or task.execution_id != evidence.execution_id
        or task.worker_id != evidence.worker_id
        or task.status != TaskStatus.RUNNING
        or task.runtime_type != RuntimeType.KUBERNETES
        or task.allocation_authority != _AUTHORITY
        or task.lease_expires_at is None
        or task.started_at is None
        or task.gpu_count != len(ids)
        or not task.runtime_profile_id
        or not task.runtime_profile_version
        or not task.runtime_profile_digest
    ):
        raise AllocationObservationConflict("task is not the active Kubernetes allocation")

    worker = await session.get(
        Worker, evidence.worker_id, with_for_update=True, populate_existing=True
    )
    if (
        worker is None
        or worker.worker_session_id != evidence.worker_session_id
        or worker.status == WorkerStatus.OFFLINE
    ):
        raise AllocationObservationConflict("stale Worker session")
    reservation = await session.scalar(
        select(ResourceReservation)
        .where(ResourceReservation.execution_id == evidence.execution_id)
        .execution_options(populate_existing=True)
        .with_for_update()
    )
    execution = await session.get(
        TaskExecution, evidence.execution_id, with_for_update=True, populate_existing=True
    )
    if (
        reservation is None
        or reservation.legacy_unbound
        or reservation.released_at is not None
        or reservation.state != "active"
        or execution is None
        or execution.finished_at is not None
        # TaskExecution keeps the assigned status until settlement.
        or execution.status != TaskStatus.ASSIGNED.value
    ):
        raise AllocationObservationConflict("execution has no active reservation")

    _check_pod(evidence, execution, task)
    profile = catalog.load_exact(
        profile_id=task.runtime_profile_id,
        profile_version=task.runtime_profile_version,
        semantic_digest=task.runtime_profile_digest,
    )
    if (
        profile.vendor.value != task.selected_vendor
        or profile.kind.value != task.selected_kind
        or profile.allocation_authority.value != _AUTHORITY
        or profile.kubernetes.resource_name != allocation.resource_name
    ):
        raise AllocationObservationConflict("resource does not match the pinned profile")
    for row in (execution, reservation):
        if (
            row.task_id != task.id
            or row.project_id != task.project_id
            or row.worker_id != worker.id
            or row.worker_session_id != worker.worker_session_id
            or row.allocation_authority != _AUTHORITY
            or row.gpu_count != task.gpu_count
            or row.requested_vendor != task.selected_vendor
            or row.requested_kind != task.selected_kind
            or row.requested_profile_id != task.runtime_profile_id
            or row.requested_profile_version != task.runtime_profile_version
            or row.requested_profile_digest != task.runtime_profile_digest
        ):
            raise AllocationObservationConflict("reservation or execution does not match the task")

    # PostgreSQL CURRENT_TIMESTAMP is frozen at transaction start, before lock waits.
    if session.get_bind().dialect.name == "postgresql":
        now = await session.scalar(select(func.clock_timestamp(type_=DateTime(timezone=True))))
        if now is None:
            raise AllocationObservationConflict("database clock unavailable")
    else:
        now = await database_utcnow(session)
    if (
        _utc(task.lease_expires_at) <= now
        or evidence.observed_at >= _utc(task.lease_expires_at)
        or evidence.observed_at < _utc(task.started_at)
        or evidence.observed_at < _utc(reservation.created_at)
        or evidence.observed_at < _utc(execution.assigned_at)
        or not -timedelta(seconds=2) <= now - evidence.observed_at <= timedelta(seconds=30)
    ):
        raise AllocationObservationConflict("expired lease or stale collection")
    return await ReservationRepository.record_observed_allocation(
        session,
        execution_id=execution.id,
        vendor=profile.vendor,
        device_ids=ids,
        observed_at=evidence.observed_at.astimezone(UTC),
    )
