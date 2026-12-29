"""Single-run Mini state. All lifecycle transitions go through Mini repositories."""

from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, TypedDict
from uuid import UUID, uuid4

import aiosqlite
from sqlalchemy import func, select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool

from core.database import Database
from core.enums import RuntimeType, WorkerStatus
from models import Base
from models.identity import Project
from models.service import (
    ModelService,
    ReplicaHealth,
    ReplicaStatus,
    ServiceReplica,
    ServingRuntime,
)
from models.usage import ServingRequestUsage
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.quotas import QuotaRepository
from repositories.services import ServiceRepository
from repositories.workers import WorkerRepository
from scheduler.serving import (
    ServingGPUDeviceSnapshot,
    ServingPlacementRequest,
    ServingWorkerSnapshot,
    choose_single_node_gang_placement,
)

# Covers a full 60s request drain plus endpoint probes during reconfiguration.
TTL = timedelta(seconds=90)


class Owner(TypedDict):
    replica_id: UUID
    execution_id: UUID
    generation: int
    worker_id: str
    worker_session_id: UUID


@dataclass(frozen=True)
class Claim:
    name: str
    url: str
    service: UUID
    owner: Owner

    def evidence(self) -> dict[str, Any]:
        return {
            "replica_id": self.name,
            "worker_id": self.owner["worker_id"],
            "service_id": str(self.service),
            "mini_replica_id": str(self.owner["replica_id"]),
            "execution_id": str(self.owner["execution_id"]),
            "generation": self.owner["generation"],
        }


def valid(row: ServiceReplica, now: datetime) -> bool:
    return row.lease_expires_at is not None and row.lease_expires_at.replace(tzinfo=UTC) > now


class RunDatabase(Database):
    def __init__(self) -> None:
        # A queue with one borrower avoids interleaved transactions on SQLite StaticPool.
        uri = f"file:storm-{uuid4().hex}?mode=memory&cache=shared"
        self._anchor = aiosqlite.connect(uri, uri=True)
        self.engine = create_async_engine(
            f"sqlite+aiosqlite:///{uri}&uri=true",
            poolclass=AsyncAdaptedQueuePool,
            pool_size=1,
            max_overflow=0,
            hide_parameters=True,
        )
        self.session_factory = async_sessionmaker(self.engine, expire_on_commit=False)
        self.project = uuid4()

    async def initialize(self) -> None:
        # Cancelling a query can invalidate the pooled connection. Keep its database alive.
        await self._anchor
        async with self.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with self.session() as session, session.begin():
            session.add(Project(id=self.project, name="STORM simulation", slug="storm"))
            await session.flush()
            await QuotaRepository.initialize(session, project_id=self.project)

    async def dispose(self) -> None:
        try:
            await super().dispose()
        finally:
            await self._anchor.close()

    async def register(self, session: AsyncSession, worker: str) -> UUID:
        row = await WorkerRepository.register(
            session,
            worker_id=worker,
            worker_session_id=uuid4(),
            hostname=worker,
            concurrency=1,
            cpu_count=1,
            memory_total_mb=1024,
            docker_version=None,
            labels={"runtime": "fake", "mode": "simulation"},
            runtime_types=["fake"],
            gpu_count=0,
            gpu_model=None,
            gpu_memory_mb=0,
        )
        return row.worker_session_id

    async def place(
        self, session: AsyncSession, name: str, url: str, worker: str, token: UUID
    ) -> Claim:
        # The orchestrator owns the endpoint. Only its synthetic slot is eligible.
        device = ServingGPUDeviceSnapshot(f"sim-{name}", 0, "sim", 0, fake=True)
        placement, reason = choose_single_node_gang_placement(
            ServingPlacementRequest(1, allow_fake=True),
            (ServingWorkerSnapshot(worker, (device,)),),
        )
        if not placement:
            raise RuntimeError(f"placement rejected: {reason}")
        service = await ServiceRepository.get_by_name(
            session, project_id=self.project, name=name, for_update=True
        )
        if service is None:
            service = await ServiceRepository.create(
                session,
                project_id=self.project,
                name=name,
                model="storm-sim",
                runtime=ServingRuntime.FAKE,
                runtime_type=RuntimeType.FAKE,
                image=None,
                cpu_millicores=1,
                memory_mb=16,
                gpu_count=0,
                gpu_memory_mb=0,
                desired_replicas=1,
            )
        else:
            service = await ServiceRepository.set_desired_replicas(
                session, service_id=service.id, project_id=self.project, desired_replicas=1
            )
            if service is None:
                raise RuntimeError("missing service")
        await ServiceRepository.reconcile_locked(session, service)
        rows = await ServiceRepository.list_replicas(session, service.id)
        (row,) = [r for r in rows if r.status == ReplicaStatus.PENDING]
        owner = Owner(
            replica_id=row.id,
            execution_id=uuid4(),
            worker_id=placement.worker_id,
            generation=row.generation,
            worker_session_id=token,
        )
        expires = await database_utcnow(session) + TTL
        if not await ServiceRepository.bind_replica_execution(
            session, **owner, lease_expires_at=expires
        ):
            raise RuntimeError("placement fenced")
        # STARTING still accepts a retry by this owner. A different execution must lose.
        challenger = owner.copy()
        challenger["execution_id"] = uuid4()
        if await ServiceRepository.bind_replica_execution(
            session, **challenger, lease_expires_at=expires
        ):
            raise RuntimeError("competing execution acquired the same replica")
        if not await ServiceRepository.mark_replica_loading(session, **owner, endpoint_url=url):
            raise RuntimeError("loading fenced")
        if not await ServiceRepository.mark_replica_running(session, **owner, endpoint_url=url):
            raise RuntimeError("publication fenced")
        if not await ServiceRepository.record_replica_health(
            session, **owner, health=ReplicaHealth.HEALTHY
        ):
            raise RuntimeError("probe fenced")
        return Claim(name, url, service.id, owner)

    async def retire(self, session: AsyncSession, claim: Claim) -> None:
        service = await ServiceRepository.set_desired_replicas(
            session, service_id=claim.service, project_id=self.project, desired_replicas=0
        )
        if service is None:
            raise RuntimeError("missing service")
        await ServiceRepository.reconcile_locked(session, service)
        row = await session.get(ServiceReplica, claim.owner["replica_id"])
        if row and row.status in {ReplicaStatus.DRAINING, ReplicaStatus.STOPPING}:
            if not await ServiceRepository.mark_replica_terminal(
                session, **claim.owner, status=ReplicaStatus.STOPPED
            ):
                raise RuntimeError("retirement fenced")

    async def routable(self, claim: Claim) -> bool:
        async with self.session() as session:
            row = await session.get(ServiceReplica, claim.owner["replica_id"])
            worker = await session.get(Worker, claim.owner["worker_id"])
            return bool(
                row
                and worker
                and row.worker_id == worker.id
                and row.generation == claim.owner["generation"]
                and row.service_id == claim.service
                and worker.status == WorkerStatus.ONLINE
                and worker.worker_session_id == claim.owner["worker_session_id"]
                and row.execution_id == claim.owner["execution_id"]
                and row.endpoint_url == claim.url
                and row.status == ReplicaStatus.RUNNING
                and row.health == ReplicaHealth.HEALTHY
                and valid(row, await database_utcnow(session))
            )

    async def audit(self, active: dict[str, Claim]) -> dict[str, Any]:
        async with self.session() as session:
            now = await database_utcnow(session)
            workers = {w.id: w for w in await session.scalars(select(Worker))}
            rows = list(await session.scalars(select(ServiceReplica)))
            live = {r.id: r for r in rows if r.status == ReplicaStatus.RUNNING}
            expected = {c.owner["replica_id"]: c for c in active.values()}
            leases = {r.id for r in rows if valid(r, now)}
            leased = {r.id for r in rows if r.lease_expires_at is not None}
            requests = sum(r.active_requests for r in rows)
            usage = await session.scalar(select(func.count()).select_from(ServingRequestUsage))
            desired = set(
                await session.scalars(
                    select(ModelService.id).where(ModelService.desired_replicas > 0)
                )
            )
            consistent = 0
            for key, claim in expected.items():
                row = live.get(key)
                node = workers.get(claim.owner["worker_id"])
                if (
                    row
                    and node
                    and node.status == WorkerStatus.ONLINE
                    and node.worker_session_id == claim.owner["worker_session_id"]
                    and row.worker_id == node.id
                    and row.service_id == claim.service
                    and row.generation == claim.owner["generation"]
                    and row.execution_id == claim.owner["execution_id"]
                    and row.health == ReplicaHealth.HEALTHY
                    and row.endpoint_url == claim.url
                ):
                    consistent += 1
            return {
                "ok": (
                    expected.keys() == live.keys() == leases == leased
                    and consistent == len(expected)
                    and desired == {c.service for c in active.values()}
                    and not any(r.active_requests and r.id not in live for r in rows)
                ),
                "active_leases": len(leases),
                "expired_leases": len(leased - leases),
                "running": len(live),
                "consistent": consistent,
                "online_workers": sum(w.status == WorkerStatus.ONLINE for w in workers.values()),
                "lost": sum(r.status == ReplicaStatus.LOST for r in rows),
                "active_requests": requests,
                "usage_rows": usage,
            }
