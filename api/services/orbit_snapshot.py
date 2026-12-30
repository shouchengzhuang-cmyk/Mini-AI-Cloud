"""One bounded read view for both the v3 export and side-effect-free shadow placement."""

import uuid
from collections import Counter, defaultdict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime

from sqlalchemy import func, select, text
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import load_only

from api.errors import APIError, ConflictError
from api.schemas.accelerators import AcceleratorRequest
from api.schemas.orbit import (
    OrbitDevice,
    OrbitSnapshot,
    OrbitTask,
    OrbitWorker,
    PolicyReference,
    ShadowDecision,
    SnapshotBody,
    SnapshotQuality,
)
from core.accelerators import vendor_kind_is_compatible
from core.enums import (
    ACTIVE_TASK_STATUSES,
    AcceleratorKind,
    AcceleratorVendor,
    RuntimeType,
    TaskStatus,
    WorkerStatus,
    WorkloadType,
)
from core.project_identity import PROJECT_NAME, PROJECT_VERSION
from models.scheduling import GPUDevice, ReservationGPUDevice
from models.task import Task
from models.worker import Worker
from repositories.scheduling import SchedulingRepository, task_snapshot
from repositories.tasks import _unsatisfied_dependencies
from scheduler.policies import RejectionReason, choose_placement

MAX_WORKERS = 512
MAX_DEVICES = 8192
MAX_TASKS = 4096
MAX_SHADOW_PAIRS = 262_144
_VISIBLE = ACTIVE_TASK_STATUSES | {TaskStatus.QUEUED}
_TOPOLOGY = {
    "region": "region",
    "zone": "zone",
    "rack": "rack",
    "topology.kubernetes.io/zone": "zone",
    "topology.kubernetes.io/region": "region",
}


async def begin_read_view(session: AsyncSession) -> None:
    """Establish isolation before the first query on a fresh, dedicated session."""
    dialect = session.get_bind().dialect.name
    if dialect == "postgresql":
        await session.execute(text("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY"))
    elif dialect == "sqlite":
        # The sqlite driver can otherwise defer BEGIN until the first write.
        await session.execute(text("BEGIN"))
    else:
        raise APIError(503, "UNSUPPORTED_SNAPSHOT_STORE", "Snapshot isolation is unavailable")


def _check_limit(count: int, maximum: int, label: str) -> None:
    if count > maximum:
        raise APIError(413, "ORBIT_LIMIT", f"ORBIT supports at most {maximum} {label}")


class _Aliases:
    """Preserve label and toleration equality without disclosing arbitrary strings."""

    def __init__(self) -> None:
        self._tokens: dict[str, str] = {}

    def token(self, value: str) -> str:
        return self._tokens.setdefault(value, f"value-{len(self._tokens) + 1}")

    def labels(self, raw: dict[str, str]) -> dict[str, str]:
        return {self.token(k): self.token(v) for k, v in sorted(raw.items())}

    def constraints(self, raw: list[dict[str, str]]) -> list[dict[str, str]]:
        result = []
        for item in raw:
            entry = {key: self.token(item[key]) for key in ("key", "value") if key in item}
            if "effect" in item:
                effect = item["effect"]
                if effect not in {"NoSchedule", "PreferNoSchedule", "NoExecute"}:
                    raise ConflictError("ORBIT_INVALID_EFFECT", "Unknown scheduling effect")
                entry["effect"] = effect
            result.append(entry)
        return result


def _filter_reason(task: Task, blocked: bool, *, fake: bool) -> str | None:
    if task.workload_type != WorkloadType.BATCH_JOB:
        return "non_batch"
    if task.runtime_type == RuntimeType.KUBERNETES and task.gpu_count:
        return "kubernetes_vendor_admission"
    if task.status == TaskStatus.QUEUED and (blocked or task.cancel_requested):
        return "blocked_or_cancelled"
    if not fake and task.runtime_type == RuntimeType.FAKE:
        return "fake_runtime"
    if not fake and (task.gpu_count or task.accelerator_request_json is not None):
        # A legacy count is not sufficient evidence of a physical device request.
        if not task.accelerator_request_json:
            return "missing_typed_accelerator"
        try:
            request = AcceleratorRequest.model_validate(task.accelerator_request_json)
            if request.legacy_gpu_values() != (task.gpu_count, task.gpu_memory_mb, task.gpu_model):
                return "inconsistent_accelerator"
        except ValueError:
            return "unrepresentable_accelerator"
    return None


@dataclass(slots=True)
class ProjectView:
    workers: list[Worker]
    tasks: list[Task]
    devices: dict[str, list[OrbitDevice]]
    worker_ids: dict[str, str]
    task_ids: dict[uuid.UUID, str]
    device_ids: dict[str, str]
    quality: SnapshotQuality


async def read_project_view(
    session: AsyncSession, project: uuid.UUID, *, fake: bool
) -> ProjectView:
    workers = sorted(
        await session.scalars(select(Worker).limit(MAX_WORKERS + 1)), key=lambda row: row.id
    )
    _check_limit(len(workers), MAX_WORKERS, "workers")
    worker_ids = {row.id: f"worker-{i:04d}" for i, row in enumerate(workers, 1)}
    rows = await session.execute(
        select(GPUDevice, ReservationGPUDevice.gpu_device_id)
        .outerjoin(
            ReservationGPUDevice,
            (ReservationGPUDevice.gpu_device_id == GPUDevice.id)
            & ReservationGPUDevice.released_at.is_(None),
        )
        .limit(MAX_DEVICES + 1)
    )
    inventory = sorted(rows, key=lambda row: (row[0].worker_id, row[0].device_uuid))
    _check_limit(len(inventory), MAX_DEVICES, "devices")
    devices: dict[str, list[OrbitDevice]] = defaultdict(list)
    device_ids: dict[str, str] = {}
    seen: set[str] = set()
    quality = SnapshotQuality()
    for i, (device, allocation) in enumerate(inventory, 1):
        if device.fake != fake or (not fake and device.device_uuid.upper().startswith("FAKE-")):
            raise ConflictError("ORBIT_INVENTORY_SOURCE", "Inventory does not match this source")
        vendor, kind = AcceleratorVendor(device.vendor), AcceleratorKind(device.accelerator_kind)
        if (
            device.worker_id not in worker_ids
            or not vendor_kind_is_compatible(vendor, kind)
            or any(
                not value or value.strip() != value or not value.isprintable()
                for value in (device.device_uuid, device.model, device.health)
            )
            or device.device_uuid in seen
            or (
                device.memory_free_mb is not None and device.memory_free_mb > device.memory_total_mb
            )
        ):
            raise ConflictError("ORBIT_INVALID_INVENTORY", "Ambiguous accelerator inventory")
        seen.add(device.device_uuid)
        alias = f"device-{i:06d}"
        device_ids[str(device.id)] = alias
        devices[device.worker_id].append(
            OrbitDevice(
                id=alias,
                uuid=alias,
                vendor=vendor,
                kind=kind,
                model=device.model,
                memory_total_mb=device.memory_total_mb,
                memory_free_mb=device.memory_free_mb,
                health=device.health,
                healthy=device.health == "healthy",
                allocated=allocation is not None,
                fake=fake,
            )
        )
    if any(d.vendor != AcceleratorVendor.NVIDIA for group in devices.values() for d in group):
        quality.approximations.append("Non-NVIDIA devices are inventory only for Mini placement.")

    task_rows = (
        await session.execute(
            select(Task, _unsatisfied_dependencies(Task.id))
            .options(
                load_only(
                    Task.id,
                    Task.status,
                    Task.runtime_type,
                    Task.workload_type,
                    Task.queued_at,
                    Task.priority,
                    Task.queue_order,
                    Task.cpu_millicores,
                    Task.memory_limit_mb,
                    Task.gpu_count,
                    Task.gpu_memory_mb,
                    Task.gpu_model,
                    Task.labels,
                    Task.tolerations,
                    Task.timeout_seconds,
                    Task.project_id,
                    Task.cancel_requested,
                    Task.accelerator_request_json,
                )
            )
            .where(Task.project_id == project, Task.status.in_(_VISIBLE))
            .order_by(Task.queue_order, Task.id)
            .limit(MAX_TASKS + 1)
        )
    ).all()
    _check_limit(len(task_rows), MAX_TASKS, "active and queued tasks")
    filtered: Counter[str] = Counter()
    other = await session.execute(
        select(Task.status, func.count())
        .where(Task.project_id == project, Task.status.not_in(_VISIBLE))
        .group_by(Task.status)
    )
    for status, count in other:
        filtered[status.value] = count
    tasks = []
    for task, blocked in task_rows:
        reason = _filter_reason(task, blocked, fake=fake)
        if reason is not None:
            filtered[reason] += 1
        else:
            tasks.append(task)
    quality.filtered = [f"{reason}: {count}" for reason, count in sorted(filtered.items())]
    queued = sum(t.status == TaskStatus.QUEUED for t in tasks)
    _check_limit(queued * len(workers), MAX_SHADOW_PAIRS, "worker-task comparisons")
    task_ids = {tid: f"task-{i:06d}" for i, tid in enumerate(sorted(t.id for t in tasks), 1)}
    return ProjectView(workers, tasks, devices, worker_ids, task_ids, device_ids, quality)


def _queued_at(task: Task) -> datetime | None:
    value = task.queued_at
    if value is None:
        return None
    return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)


def render_snapshot(
    view: ProjectView,
    policy: PolicyReference,
    captured_at: datetime,
    *,
    fake: bool,
    durations: Mapping[str, float],
) -> OrbitSnapshot:
    aliases = _Aliases()
    workers = [
        OrbitWorker(
            id=view.worker_ids[w.id],
            status=w.status,
            overcommitted=w.overcommitted,
            runtime_types=sorted(w.runtime_types),
            concurrency=w.concurrency,
            running_tasks=w.running_tasks,
            cpu_allocatable_millicores=w.cpu_allocatable_millicores,
            reserved_cpu_millicores=round(w.reserved_cpu * 1000),
            memory_allocatable_mb=w.memory_allocatable_mb,
            reserved_memory_mb=w.reserved_memory_mb,
            labels=aliases.labels(w.labels),
            taints=aliases.constraints(w.taints),
            topology={
                name: aliases.token(w.labels[key])
                for key, name in _TOPOLOGY.items()
                if key in w.labels
            },
            gpu_devices=view.devices.get(w.id, []),
        )
        for w in view.workers
    ]
    quality = view.quality.model_copy(deep=True)
    if any(not worker.topology for worker in workers):
        quality.missing.append("Some workers have no recognized topology labels.")
    if any(t.queued_at is None for t in view.tasks):
        quality.missing.append("Jobs without a queue timestamp retain their original priority.")
    if fake:
        quality.approximations.append("The demo backlog starts together without prior queue aging.")
    else:
        quality.approximations.append(
            "Backlog ready at capture. Prior waiting ages priority only."
        )
    if not fake and any(t.gpu_count and t.gpu_memory_mb == 0 for t in view.tasks):
        quality.approximations.append(
            "A zero GPU memory request means no memory floor for the typed NVIDIA request."
        )
    if any(t.status != TaskStatus.QUEUED for t in view.tasks):
        quality.approximations.append("Running tasks are already reserved, without a release ETA.")
    tasks = []
    for t in view.tasks:
        duration = durations.get(str(t.id)) if fake else None
        tasks.append(
            OrbitTask(
                id=view.task_ids[t.id],
                project_id="project-0001",
                status=t.status,
                runtime_type=t.runtime_type,
                cpu_millicores=t.cpu_millicores,
                memory_mb=t.memory_limit_mb,
                gpu_count=t.gpu_count,
                gpu_memory_mb=t.gpu_memory_mb,
                gpu_model=t.gpu_model,
                labels=aliases.labels(t.labels),
                tolerations=aliases.constraints(t.tolerations),
                priority=t.priority,
                queue_order=t.queue_order,
                queued_at=None if fake else _queued_at(t),
                arrival_time=0.0,
                duration_seconds=60.0 if duration is None else duration,
                duration_source="estimate" if duration is None else "demo",
                timeout_seconds=t.timeout_seconds,
            )
        )
    if any(t.duration_source == "estimate" for t in tasks):
        quality.approximations.append(
            "Unknown duration uses a 60 s estimate independent of timeout."
        )
    body = SnapshotBody(
        snapshot_id=uuid.uuid4(),
        captured_at=captured_at,
        producer=f"{PROJECT_NAME}/{PROJECT_VERSION}",
        source="FAKE_RUNTIME" if fake else "MINI",
        policy=policy,
        workers=workers,
        tasks=tasks,
        quality=quality,
    )
    return OrbitSnapshot(**body.model_dump(), digest=body.content_digest())


async def shadow_decisions(
    session: AsyncSession, view: ProjectView, current: str, candidate: str
) -> list[ShadowDecision]:
    queued = [t for t in view.tasks if t.status == TaskStatus.QUEUED]
    workers = await SchedulingRepository.worker_snapshots(session)
    offline = {
        view.worker_ids[w.id]: RejectionReason.WORKER_NOT_ONLINE.value
        for w in view.workers
        if w.status != WorkerStatus.ONLINE
    }
    decisions = []
    for row in queued:
        task = task_snapshot(row)
        before, rejected = choose_placement(task, workers, policy=current)
        after, _ = choose_placement(task, workers, policy=candidate)
        decisions.append(
            ShadowDecision(
                task_id=view.task_ids[row.id],
                current_worker=view.worker_ids[before.worker_id] if before else None,
                candidate_worker=view.worker_ids[after.worker_id] if after else None,
                current_gpu_device_ids=[view.device_ids[d] for d in before.gpu_device_ids]
                if before
                else [],
                candidate_gpu_device_ids=[view.device_ids[d] for d in after.gpu_device_ids]
                if after
                else [],
                rejected=offline | {view.worker_ids[k]: v.value for k, v in rejected.items()},
            )
        )
    return decisions
