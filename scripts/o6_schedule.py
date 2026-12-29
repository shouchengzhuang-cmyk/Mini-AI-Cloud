"""Private Mini scheduler and project-scoped Observatory view for one hardware drill."""

import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.observatory_evidence import install_evidence
from core.accelerators import AcceleratorDevice
from core.database import Database
from core.enums import ProjectRole, TaskStatus
from core.rbac import Principal, PrincipalKind
from models import Base
from models.identity import Project
from models.scheduling import GPUDevice, ReservationGPUDevice, ResourceReservation
from models.task import Task
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scheduler.global_scheduler import GlobalScheduler

WORKER = "o6-local"
DEVICE_PATH = f"/api/v1/observatory/workers/{WORKER}/devices"


class Trial:
    def __init__(
        self,
        db: Database,
        project: uuid.UUID,
        worker_session: uuid.UUID,
        image: str,
        devices: tuple[AcceleratorDevice, ...],
    ) -> None:
        self.db, self.project, self.worker_session = db, project, worker_session
        self.image, self.devices = image, devices
        self.scheduler = GlobalScheduler(
            db.session_factory,
            scheduler_id="o6-private",
            lease_seconds=1800,
            policy="binpack",
            aging_interval_seconds=60,
            cpu_price_per_hour=0,
            memory_price_per_gb_hour=0,
            gpu_price_per_hour=0,
            batch_size=1,
        )
        self.app = FastAPI()
        install_evidence(self.app)
        register_exception_handlers(self.app)
        self.app.state.database = db
        principal = Principal(
            kind=PrincipalKind.API_KEY,
            project_id=project,
            user_id=uuid.uuid4(),
            api_key_id=uuid.uuid4(),
            key_prefix="o6",
            role=ProjectRole.ADMIN,
        )
        # In-process only. No listener and no token.
        self.app.dependency_overrides[get_principal] = lambda: principal

    async def submit(self) -> uuid.UUID:
        async with self.db.session() as session, session.begin():
            task = await TaskRepository.create_queued(
                session,
                image=self.image,
                command=["o6-probe"],
                environment={},
                timeout_seconds=1800,
                max_retries=0,
                cpu_limit=1,
                memory_limit_mb=256,
                labels={},
                network_enabled=False,
                gpu_count=len(self.devices),
                idempotency_key=None,
                request_hash=None,
                project_id=self.project,
            )
            return task.id

    async def assign(self, task_id: uuid.UUID) -> tuple[uuid.UUID, list[str]]:
        placement = await self.scheduler.run_once()
        if not placement.placed or placement.task_id != task_id or placement.worker_id != WORKER:
            raise RuntimeError("placement failed")
        async with self.db.session() as session, session.begin():
            task = await TaskRepository.take_global_assignment(
                session, worker_id=WORKER, worker_session_id=self.worker_session, lease_seconds=1800
            )
            if not task or task.id != task_id or not task.execution_id:
                raise RuntimeError("assignment ownership missing")
            ids = list(
                await session.scalars(
                    select(GPUDevice.device_uuid)
                    .join(ReservationGPUDevice, ReservationGPUDevice.gpu_device_id == GPUDevice.id)
                    .join(
                        ResourceReservation,
                        ResourceReservation.id == ReservationGPUDevice.reservation_id,
                    )
                    .where(
                        ResourceReservation.project_id == self.project,
                        ResourceReservation.task_id == task.id,
                        ResourceReservation.execution_id == task.execution_id,
                        ResourceReservation.released_at.is_(None),
                        ReservationGPUDevice.released_at.is_(None),
                        GPUDevice.worker_id == WORKER,
                    )
                    .order_by(GPUDevice.device_index)
                )
            )
            if sorted(ids) != sorted(d.device_id for d in self.devices):
                raise RuntimeError("incomplete physical reservation")
            for step in (TaskRepository.mark_pulling, TaskRepository.mark_starting):
                await step(
                    session,
                    task_id=task_id,
                    worker_id=WORKER,
                    execution_id=task.execution_id,
                    worker_session_id=self.worker_session,
                    lease_seconds=1800,
                )
            return task.execution_id, ids

    async def running(self, task: uuid.UUID, execution: uuid.UUID) -> None:
        async with self.db.session() as session, session.begin():
            await TaskRepository.mark_running(
                session,
                task_id=task,
                worker_id=WORKER,
                execution_id=execution,
                worker_session_id=self.worker_session,
                lease_seconds=1800,
            )

    async def contention(self) -> uuid.UUID:
        other = await self.submit()
        result = await self.scheduler.run_once()
        async with self.db.session() as session:
            task = await session.get(Task, other)
            if (
                result.placed
                or result.task_id != other
                or not task
                or task.status != TaskStatus.QUEUED
                or task.execution_id
            ):
                raise RuntimeError("contender not queued")
        return other

    async def finish(self, task: uuid.UUID, execution: uuid.UUID, *, success: bool) -> None:
        async with self.db.session() as session, session.begin():
            outcome = await TaskRepository.finish_execution(
                session,
                task_id=task,
                worker_id=WORKER,
                execution_id=execution,
                worker_session_id=self.worker_session,
                target=TaskStatus.SUCCEEDED if success else TaskStatus.FAILED,
                exit_code=0 if success else 137,
                error_message=None,
                retry_max_backoff_seconds=60,
                cpu_price_per_hour=0,
                gpu_price_per_hour=0,
            )
            if not outcome.accepted:
                raise RuntimeError("completion ownership rejected")

    async def observe(self, task: uuid.UUID | None) -> dict[str, object]:
        async with AsyncClient(transport=ASGITransport(app=self.app), base_url="http://o6") as api:
            response = await api.get(DEVICE_PATH)
            response.raise_for_status()
            payload = response.json()
        rows = payload["items"]
        indexes = {d.device_index: d for d in self.devices}
        if len(rows) != len(indexes) or {r["device_index"] for r in rows} != set(indexes):
            raise RuntimeError("inventory mismatch")
        for row in rows:
            device = indexes[row["device_index"]]
            if (
                row["reserved"] != bool(task)
                or row["task_id"] != (str(task) if task else None)
                or row["fake"] != device.fake
                or row["vendor"] != device.vendor.value
            ):
                raise RuntimeError("observed owner or source mismatch")
        return {
            "devices": len(rows),
            "reserved": sum(r["reserved"] for r in rows),
            "inventory_generation": payload["inventory_generation"],
            "telemetry": [
                {
                    "slot": row["device_index"],
                    "reading": (
                        {
                            k: row["telemetry"][k]
                            for k in (
                                "source",
                                "sampled_at",
                                "utilization_pct",
                                "temperature_c",
                                "power_w",
                            )
                        }
                        if row.get("telemetry")
                        else None
                    ),
                }
                for row in rows
            ],
        }


@asynccontextmanager
async def private_trial(image: str, devices: tuple[AcceleratorDevice, ...]) -> AsyncIterator[Trial]:
    db = Database("sqlite+aiosqlite:///:memory:")
    project = uuid.uuid4()
    try:
        async with db.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with db.session() as session, session.begin():
            session.add(Project(id=project, name="O6", slug="o6"))
            worker = await WorkerRepository.register(
                session,
                worker_id=WORKER,
                hostname=WORKER,
                concurrency=2,
                cpu_count=4,
                memory_total_mb=4096,
                docker_version=None,
                labels={},
                gpu_count=len(devices),
                gpu_model=None,
                gpu_memory_mb=sum(d.memory_total_mb for d in devices),
            )
            await session.flush()
            await WorkerRepository.replace_gpu_inventory(
                session,
                worker_id=WORKER,
                worker_session_id=worker.worker_session_id,
                devices=[
                    {
                        "uuid": d.device_id,
                        "index": d.device_index,
                        "model": d.model,
                        "memory_total_mb": d.memory_total_mb,
                        "memory_free_mb": d.memory_free_mb,
                        "health": d.health,
                        "compute_arch": d.compute_arch,
                        "fake": d.fake,
                        "vendor": d.vendor.value,
                        "accelerator_kind": d.kind.value,
                    }
                    for d in devices
                ],
            )
        yield Trial(db, project, worker.worker_session_id, image, devices)
    finally:
        await db.dispose()
