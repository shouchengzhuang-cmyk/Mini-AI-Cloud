"""Read-only, project-scoped evidence for the optional Observatory client."""

import asyncio
import json
import sqlite3
import uuid
from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, FastAPI, Query, Request, Response
from pydantic import field_validator
from sqlalchemy import and_, case, or_, select

from api.dependencies import get_database, require_api_permission
from api.errors import APIError, NotFoundError
from api.schemas.common import ResponseModel
from core.database import Database
from core.enums import TaskStatus
from core.rbac import Permission, Principal
from models.scheduling import (
    GPUDevice,
    PlacementAttempt,
    ReservationGPUDevice,
    ResourceReservation,
)
from models.task import Task
from models.worker import Worker
from scheduler.admission import AdmissionRejectionReason
from scheduler.evidence import DecisionRecorder, DecisionSnapshot
from scheduler.policies import RejectionReason
from worker import device_metrics

_ATTEMPT_CODES = frozenset(
    {
        *RejectionReason,
        *AdmissionRejectionReason,
        "no_online_workers",
        "preemption_in_progress",
        "project_quota_exceeded",
        "placement_conflict",
        "runtime_profile_unavailable",
        "rejected",
    }
)
_RELEASE_CODES = frozenset({*TaskStatus, "doctor_terminal_task", "execution_lease_expired"})

router = APIRouter(
    prefix="/api/v1/observatory",
    tags=["observatory"],
    dependencies=[Depends(require_api_permission(Permission.WORKER_READ))],
)


def _project(
    response: Response,
    principal: Annotated[Principal, Depends(require_api_permission(Permission.TASK_READ))],
) -> uuid.UUID:
    if principal.project_id is None:
        raise APIError(403, "PROJECT_REQUIRED", "A project-scoped principal is required")
    response.headers["Cache-Control"] = "private, no-store"
    return principal.project_id


class DeviceEvidence(ResponseModel):
    device_key: uuid.UUID
    compute_arch: str | None
    capabilities: list[str]
    kubernetes_resource_name: str | None
    kubernetes_node_name: str | None
    telemetry: device_metrics.Sample | None = None
    device_index: int
    vendor: str
    accelerator_kind: str
    model: str
    memory_total_mb: int
    memory_free_mb: int
    health: str
    fake: bool
    last_seen_at: datetime
    reserved: bool
    task_id: uuid.UUID | None


class WorkerDevices(ResponseModel):
    worker_id: str
    inventory_generation: int
    inventory_updated_at: datetime
    items: list[DeviceEvidence]
    truncated: bool


class AttemptEvidence(ResponseModel):
    id: uuid.UUID
    created_at: datetime
    timestamp_source: Literal["database_offset", "assumed_host_local"]
    policy: str
    outcome: str
    worker_id: str | None
    reason: str | None
    effective_priority: int
    snapshot: DecisionSnapshot | None
    snapshot_gap: str | None

    @field_validator("created_at")
    @classmethod
    def normalize_timestamp(cls, value: datetime) -> datetime:
        # record_attempt uses local wall time. SQLite drops its offset; the
        # response identifies the host-zone assumption for these rows.
        return value.astimezone(UTC)

    @field_validator("reason")
    @classmethod
    def known_reason(cls, value: str | None) -> str | None:
        return value if value is None or value in _ATTEMPT_CODES else "redacted"


class ReservationEvidence(ResponseModel):
    worker_id: str
    execution_id: uuid.UUID
    created_at: datetime
    released_at: datetime | None
    release_reason: str | None
    cpu_millicores: int
    memory_mb: int
    gpu_count: int
    allocation_authority: str
    requested_vendor: str | None
    plugin_observed_at: datetime | None = None
    plugin_device_count: int | None = None

    @classmethod
    def from_reservation(cls, row: ResourceReservation) -> "ReservationEvidence":
        result = cls.model_validate(row)
        ids = row.observed_device_ids_json
        if (
            row.allocation_authority == "kubernetes_device_plugin"
            and row.observed_at is not None
            and ids
            and len(set(ids)) == len(ids) == row.gpu_count
            and row.observed_vendor == row.requested_vendor
        ):
            result.plugin_observed_at = (
                row.observed_at if row.observed_at.tzinfo else row.observed_at.replace(tzinfo=UTC)
            )
            result.plugin_device_count = len(ids)
        return result

    @field_validator("release_reason")
    @classmethod
    def known_reason(cls, value: str | None) -> str | None:
        return value if value is None or value in _RELEASE_CODES else "redacted"


class TaskDecisions(ResponseModel):
    storage: Literal["disabled", "process", "host", "redis"]
    task_id: uuid.UUID
    items: list[AttemptEvidence]
    reservations: list[ReservationEvidence]
    truncated: bool


@router.get("/workers/{worker_id}/devices")
async def worker_devices(
    worker_id: str,
    project: Annotated[uuid.UUID, Depends(_project)],
    database: Annotated[Database, Depends(get_database)],
    limit: Annotated[int, Query(ge=1, le=256)] = 128,
) -> WorkerDevices:
    """Current inventory and exact-device bindings. No cross-project owner identifiers."""
    # Use one statement to avoid pairing a new generation with stale device rows.
    query = (
        select(
            Worker.inventory_generation,
            Worker.inventory_updated_at,
            GPUDevice.id.label("device_key"),
            GPUDevice.device_uuid,
            GPUDevice.compute_arch,
            GPUDevice.capabilities_json.label("capabilities"),
            GPUDevice.kubernetes_resource_name,
            GPUDevice.kubernetes_node_name,
            GPUDevice.device_index,
            GPUDevice.vendor,
            GPUDevice.accelerator_kind,
            GPUDevice.model,
            GPUDevice.memory_total_mb,
            GPUDevice.memory_free_mb,
            GPUDevice.health,
            GPUDevice.fake,
            GPUDevice.last_seen_at,
            ReservationGPUDevice.id.is_not(None).label("reserved"),
            Task.id.label("task_id"),
        )
        .select_from(Worker)
        .outerjoin(
            GPUDevice,
            and_(
                GPUDevice.worker_id == Worker.id,
                GPUDevice.inventory_generation == Worker.inventory_generation,
                GPUDevice.health != "missing",
            ),
        )
        .outerjoin(
            ReservationGPUDevice,
            and_(
                ReservationGPUDevice.gpu_device_id == GPUDevice.id,
                ReservationGPUDevice.released_at.is_(None),
            ),
        )
        .outerjoin(
            ResourceReservation,
            and_(
                ResourceReservation.id == ReservationGPUDevice.reservation_id,
                ResourceReservation.worker_id == Worker.id,
                ResourceReservation.project_id == project,
                ResourceReservation.released_at.is_(None),
            ),
        )
        .outerjoin(Task, and_(Task.id == ResourceReservation.task_id, Task.project_id == project))
        .where(Worker.id == worker_id)
        .order_by(GPUDevice.vendor, GPUDevice.device_index)
        .limit(limit + 1)
    )
    async with database.session() as session:
        rows = (await session.execute(query)).all()
    if not rows:
        raise NotFoundError("WORKER_NOT_FOUND", "Worker not found")
    visible = [row for row in rows[:limit] if row.device_index is not None]
    keys = {
        row.device_key: device_metrics.key(worker_id, row.vendor, row.device_uuid)
        for row in visible
        if not row.fake
        and not row.kubernetes_resource_name
        and row.health != "inventory-only"
        and row.vendor in {"nvidia", "huawei-ascend"}
    }
    sources = {
        keys[row.device_key]: "nvml" if row.vendor == "nvidia" else "dcmi"
        for row in visible
        if row.device_key in keys
    }
    samples = await asyncio.to_thread(device_metrics.snapshot, sources) if sources else {}
    return WorkerDevices(
        worker_id=worker_id,
        inventory_generation=rows[0].inventory_generation,
        inventory_updated_at=rows[0].inventory_updated_at,
        items=[
            DeviceEvidence.model_validate(row).model_copy(
                update={"telemetry": samples.get(keys.get(row.device_key, ""))}
            )
            for row in visible
        ],
        truncated=len(rows) > limit,
    )


@router.get("/tasks/{task_id}/decisions")
async def task_decisions(
    task_id: uuid.UUID,
    request: Request,
    project: Annotated[uuid.UUID, Depends(_project)],
    database: Annotated[Database, Depends(get_database)],
    limit: Annotated[int, Query(ge=1, le=100)] = 25,
) -> TaskDecisions:
    """Newest recorded placement attempts and reservations for one authorized task."""
    recorder: DecisionRecorder | None = getattr(request.app.state, "observatory_recorder", None)
    async with database.session() as session:
        scoped = select(Task.id).where(Task.id == task_id, Task.project_id == project)
        if await session.scalar(scoped) is None:
            raise NotFoundError("TASK_NOT_FOUND", "Task not found")
        # Never select detail: it can include other projects' preemption victim IDs.
        attempts = (
            await session.execute(
                select(
                    PlacementAttempt.id,
                    PlacementAttempt.created_at,
                    PlacementAttempt.policy,
                    PlacementAttempt.outcome,
                    PlacementAttempt.worker_id,
                    PlacementAttempt.reason,
                    PlacementAttempt.effective_priority,
                )
                .where(PlacementAttempt.task_id == scoped.scalar_subquery())
                .order_by(PlacementAttempt.created_at.desc(), PlacementAttempt.id.desc())
                .limit(limit + 1)
            )
        ).all()
        reservations = (
            await session.scalars(
                select(ResourceReservation)
                .where(
                    ResourceReservation.task_id == task_id,
                    ResourceReservation.project_id == project,
                )
                .order_by(ResourceReservation.created_at.desc(), ResourceReservation.id.desc())
                .limit(limit + 1)
            )
        ).all()

    items: list[AttemptEvidence] = []
    snapshots = (
        await asyncio.to_thread(
            recorder.lookup, project, task_id, [row.id for row in attempts[:limit]]
        )
        if recorder
        else None
    )
    for row in attempts[:limit]:
        snapshot = snapshots.get(row.id) if snapshots is not None else None
        gap = None
        if snapshot is None:
            gap = "not_captured_or_expired" if snapshots is not None else "observer_unavailable"
        items.append(
            AttemptEvidence(
                **row._mapping,
                timestamp_source="database_offset"
                if row.created_at.tzinfo
                else "assumed_host_local",
                snapshot=snapshot,
                snapshot_gap=gap,
            )
        )
    return TaskDecisions(
        storage=recorder.storage if recorder else "disabled",
        task_id=task_id,
        items=items,
        reservations=[ReservationEvidence.from_reservation(r) for r in reservations[:limit]],
        truncated=len(attempts) > limit or len(reservations) > limit,
    )


class HistoryPoint(ResponseModel):
    seq: int
    observed_at: datetime
    device: DeviceEvidence


class DevicePage(ResponseModel):
    worker_id: str
    device_key: uuid.UUID
    storage: Literal["disabled", "local", "unavailable"]
    items: list[HistoryPoint]
    next_before: int | None = None


def _utc(value: datetime) -> datetime:
    return value if value.tzinfo else value.replace(tzinfo=UTC)


@router.get("/workers/{worker_id}/devices/{device_key}/history")
async def device_history(
    worker_id: str,
    device_key: uuid.UUID,
    project: Annotated[uuid.UUID, Depends(_project)],
    database: Annotated[Database, Depends(get_database)],
    limit: Annotated[int, Query(ge=1, le=256)] = 60,
    before: Annotated[int | None, Query(ge=1, le=2**63 - 1)] = None,
) -> DevicePage:
    """Read actual sampler records. A logical reservation is not a measured allocation."""
    async with database.session() as session:
        card = (
            await session.execute(
                select(
                    GPUDevice.device_uuid,
                    GPUDevice.health,
                    GPUDevice.vendor,
                    GPUDevice.accelerator_kind,
                    GPUDevice.fake,
                    GPUDevice.kubernetes_resource_name,
                    GPUDevice.model,
                ).where(GPUDevice.worker_id == worker_id, GPUDevice.id == device_key)
            )
        ).one_or_none()
    if not card:
        raise NotFoundError("DEVICE_NOT_FOUND", "Device not found")
    page = DevicePage(worker_id=worker_id, device_key=device_key, storage="disabled", items=[])
    if card.fake or card.kubernetes_resource_name or card.health == "inventory-only":
        return page
    identity = device_metrics.key(worker_id, card.vendor, card.device_uuid)
    try:
        journal = await asyncio.to_thread(device_metrics.history)
        if journal is None:
            return page
        events = await asyncio.to_thread(
            journal.read, identity, kind="device.sample", before=before, limit=limit + 1
        )
        points: list[HistoryPoint] = []
        for event in events[-limit:]:
            record = device_metrics.DeviceRecord.model_validate_json(json.dumps(event.payload))
            tele = record.telemetry
            expected_source = "nvml" if card.vendor == "nvidia" else "dcmi"
            if (
                record.vendor != card.vendor
                or record.health == "inventory-only"
                or record.model != card.model
                or record.memory_free_mb > record.memory_total_mb
                or (
                    tele
                    and (
                        not 0 <= (tele.sampled_at - event.observed_at).total_seconds() <= 20
                        or tele.source != expected_source
                    )
                )
            ):
                raise ValueError("inconsistent sample")
            point = DeviceEvidence(
                **record.model_dump(),
                device_key=device_key,
                accelerator_kind=card.accelerator_kind,
                kubernetes_resource_name=None,
                kubernetes_node_name=None,
                fake=False,
                last_seen_at=event.observed_at,
                reserved=False,
                task_id=None,
            )
            points.append(HistoryPoint(seq=event.seq, observed_at=event.observed_at, device=point))
    except (sqlite3.Error, OSError, RuntimeError, ValueError, OverflowError):
        page.storage = "unavailable"
        return page

    page.storage = "local"
    if not points:
        return page
    page.items = points
    if len(events) > limit:
        page.next_before = points[0].seq
    # Avoid holding the control-plane connection over any file I/O. Only exact
    # bindings in this project can annotate a historical hardware measurement.
    start = min(p.observed_at for p in points).astimezone(UTC)
    end = max(
        p.device.telemetry.sampled_at if p.device.telemetry else p.observed_at for p in points
    ).astimezone(UTC)
    visible_task = case(
        (and_(ResourceReservation.project_id == project, Task.project_id == project), Task.id),
        else_=None,
    )
    active = (
        select(ReservationGPUDevice.created_at, ReservationGPUDevice.released_at, visible_task)
        .join(ResourceReservation, ReservationGPUDevice.reservation_id == ResourceReservation.id)
        .join(Task, Task.id == ResourceReservation.task_id)
        .where(
            ReservationGPUDevice.gpu_device_id == device_key,
            ResourceReservation.worker_id == worker_id,
            ReservationGPUDevice.created_at <= end,
            or_(
                ReservationGPUDevice.released_at.is_(None), ReservationGPUDevice.released_at > start
            ),
        )
        .order_by(ReservationGPUDevice.created_at.desc())
        .limit(2049)
    )
    async with database.session() as session:
        rows = (await session.execute(active)).all()
    # Skip attribution when incomplete or ambiguous rather than choosing a task arbitrarily.
    if len(rows) <= 2048:
        for p in points:
            sampled = p.device.telemetry.sampled_at if p.device.telemetry else p.observed_at
            matched = [
                (begin, finish, task)
                for begin, finish, task in rows
                if _utc(begin) <= sampled and (finish is None or p.observed_at < _utc(finish))
            ]
            if len(matched) == 1:
                begin, finish, task = matched[0]
                if (
                    task is not None
                    and _utc(begin) <= p.observed_at
                    and (finish is None or sampled < _utc(finish))
                ):
                    p.device.reserved = True
                    p.device.task_id = task
    return page


def install_evidence(app: FastAPI) -> None:
    app.include_router(router)
