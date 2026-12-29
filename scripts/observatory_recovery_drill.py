"""Run real local fault drills. Only scripts/observatory_drill.sh provisions the databases."""

import asyncio
import os
import signal
import sys
import uuid
from asyncio.subprocess import Process
from collections import Counter
from collections.abc import Mapping
from datetime import UTC, datetime
from typing import Any

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.observatory_recovery import install_recovery
from api.services.outbox import OutboxDispatcher
from api.services.reaper import Reaper
from core.config import Settings
from core.database import Database
from core.enums import ProjectRole, TaskStatus, WorkerStatus
from core.rbac import Principal, PrincipalKind
from core.redis import EVENT_STREAM, READY_STREAM, RedisQueue
from models.outbox import OutboxEvent
from models.scheduling import ReservationGPUDevice
from models.task import Task
from models.usage import ProjectQuotaState, UsageLedger
from models.worker import Worker
from repositories.tasks import TaskRepository
from scripts.observatory_evidence_drill import (
    DATABASE,
    PROJECT,
    REDIS,
    initialize,
    isolated,
    scheduler,
    submit,
)
from worker.fake_runtime import FakeComputeRuntime
from worker.main import WorkerService
from worker.runtime_registry import RuntimeRegistry


class DeliveryWitness(RedisQueue):
    """Preserve Redis acknowledgments before Workers XACK + XDEL ready entries."""

    def __init__(self) -> None:
        super().__init__(REDIS, log_stream_maxlen=100)
        self.published: list[tuple[uuid.UUID, str]] = []

    async def publish_outbox(
        self, *, event_id: uuid.UUID, event_type: str, payload: Mapping[str, Any]
    ) -> str:
        message = await super().publish_outbox(
            event_id=event_id, event_type=event_type, payload=payload
        )
        self.published.append((event_id, message))
        return message


def settings(name: str) -> Settings:
    return Settings(
        app_env="test",
        database_url=DATABASE,
        redis_url=REDIS,
        scheduler_mode="global",
        worker_id=name,
        worker_runtime_types="fake",
        fake_gpu_count=2,
        accelerator_inventory_providers="fake",
        heartbeat_interval=0.5,
        lease_renew_interval=0.5,
        task_lease_seconds=7,
        worker_offline_timeout=4,
        recovery_cleanup_grace_seconds=0,
        worker_concurrency=2,
        scheduler_poll_interval=0.1,
        worker_shutdown_timeout=1,
        artifact_workspace_root="/tmp/workspaces",
        artifact_local_root="/tmp/artifacts",
    )


async def worker(name: str) -> None:
    service = WorkerService(settings(name))
    delay = 85 if name == "original" else 5
    service.executor.runtime = service.runtime = RuntimeRegistry(
        {"fake": FakeComputeRuntime(delay_seconds=delay)}
    )
    async with asyncio.TaskGroup() as tasks:
        tasks.create_task(service.run())
        if name != "original":
            return
        while True:
            if service.active:
                old = next(iter(service.active.values()))
                break
            await asyncio.sleep(0.1)
        channel = service.queue.client
        await channel.set("drill:active", str(old.execution_id))
        while True:
            if await channel.get("drill:resume"):
                break
            await asyncio.sleep(0.1)
        async with service.database.session() as session, session.begin():
            renewed = await TaskRepository.renew_lease(
                session,
                task_id=old.task_id,
                worker_id=name,
                execution_id=old.execution_id,
                worker_session_id=service.worker_session_id,
                lease_seconds=7,
            )
            finished = await TaskRepository.finish_execution(
                session,
                task_id=old.task_id,
                worker_id=name,
                execution_id=old.execution_id,
                worker_session_id=service.worker_session_id,
                target=TaskStatus.SUCCEEDED,
                exit_code=0,
                error_message=None,
                retry_max_backoff_seconds=60,
                cpu_price_per_hour=1,
                gpu_price_per_hour=1,
            )
        assert not renewed and not finished.accepted
        await channel.set("drill:rejected", str(old.execution_id))
        print(
            f"resumed worker pid={os.getpid()} renew={renewed} finish={finished.accepted}",
            flush=True,
        )


async def api(db: Database, task_id: uuid.UUID, stage: str) -> None:
    app = FastAPI()
    register_exception_handlers(app)
    install_recovery(app)
    app.state.database = db
    principal = Principal(
        kind=PrincipalKind.API_KEY,
        project_id=PROJECT,
        user_id=uuid.uuid4(),
        api_key_id=uuid.uuid4(),
        key_prefix="test",
        role=ProjectRole.ADMIN,
    )
    app.dependency_overrides[get_principal] = lambda: principal
    async with AsyncClient(transport=ASGITransport(app=app), base_url="http://drill") as client:
        response = await client.get(f"/api/v1/observatory/tasks/{task_id}/recovery")
        response.raise_for_status()
        data = response.json()
    assert data["status"] == ("running" if stage == "expired" else stage)
    print(
        f"API pid={os.getpid()} status={data['status']} lease={data['lease_state']} "
        f"recovery={data['recovery_count']} retries={data['retry_count']}",
        flush=True,
    )
    if stage == "running":
        assert data["lease_state"] == "active" and data["recovery_count"] == 0
    elif stage == "expired":
        assert data["lease_state"] == "expired" and data["attempts"][0]["fence"] == "current"
    elif stage == "queued":
        assert data["attempts"][0]["fence"] == "lease_revoked"
    elif stage == "succeeded":
        assert data["retry_count"] == 0 and data["recovery_count"] == 1
        old, new = data["attempts"]
        assert old["worker_id"] == "original" and old["error_code"] == "WORKER_LOST"
        assert old["fence"] == "lease_revoked" and old["released_at"]
        assert new["worker_id"] == "replacement" and new["released_at"]
        assert new["execution_id"] != old["execution_id"]
        assert all(row["processed_at"] for row in data["outbox"])
        path = [e["status"] for e in data["events"]]
        print(" → ".join(path), flush=True)
        assert [s for s in path if s in {"running", "failed", "retrying", "succeeded"}] == [
            "running",
            "failed",
            "retrying",
            "running",
            "succeeded",
        ]


async def spawn(*args: str) -> Process:
    return await asyncio.create_subprocess_exec(
        sys.executable, "-m", "scripts.observatory_recovery_drill", *args
    )


async def run(*args: str) -> None:
    child = await spawn(*args)
    assert await child.wait() == 0, args


async def online(db: Database, name: str) -> None:
    async with asyncio.timeout(90):
        while True:
            async with db.session() as session:
                row = await session.get(Worker, name)
                if row and row.status == WorkerStatus.ONLINE:
                    return
            await asyncio.sleep(0.1)


async def wait_task(db: Database, task_id: uuid.UUID, state: TaskStatus) -> Task:
    async with asyncio.timeout(60):
        while True:
            async with db.session() as session:
                row = await session.get(Task, task_id)
                assert row and row.status != TaskStatus.FAILED
                if row.status == state:
                    return row
            await asyncio.sleep(0.1)


async def dispatch(db: Database, queue: RedisQueue) -> None:
    first, second = OutboxDispatcher(db, queue), OutboxDispatcher(db, queue)
    await asyncio.gather(first.dispatch_once(), second.dispatch_once())


async def audit(db: Database, queue: DeliveryWitness, task_id: uuid.UUID) -> None:
    async with db.session() as session:
        ledger = (
            await session.scalars(select(UsageLedger).where(UsageLedger.task_id == task_id))
        ).all()
        assert len(ledger) == 2 and len({row.execution_id for row in ledger}) == 2
        assert all(row.cost >= 0 for row in ledger)
        devices = (await session.scalars(select(ReservationGPUDevice))).all()
        assert len(devices) == 2 and all(row.released_at for row in devices)
        for worker_row in await session.scalars(select(Worker)):
            assert (
                worker_row.reserved_gpus
                == worker_row.reserved_cpu
                == worker_row.reserved_memory_mb
                == worker_row.running_tasks
                == 0
            )
        quota = await session.get(ProjectQuotaState, PROJECT)
        assert (
            quota
            and quota.reserved_gpus
            == quota.reserved_cpu_millicores
            == quota.reserved_memory_mb
            == 0
        )
        events = (
            await session.scalars(select(OutboxEvent).where(OutboxEvent.aggregate_id == task_id))
        ).all()
        assert all(e.processed_at for e in events)
        types = Counter(e.event_type for e in events)
        assert types == {"task.ready": 2, "task.assigned": 2, "task.terminal": 1}, types
        stream = [entry["event_id"] for _, entry in await queue.client.xrange(EVENT_STREAM)]
        assert set(stream) == {str(e.id) for e in events if e.event_type != "task.ready"}
        assert not await queue.client.xrange(READY_STREAM)
        delivered = Counter(event_id for event_id, _ in queue.published)
        assert set(delivered) == {e.id for e in events} and len(queue.published) == len(events) + 1
        assert len(set(queue.published)) == len(queue.published)
        assert [e.event_type for e in events if delivered[e.id] > 1] == ["task.ready"]
        print(
            f"outbox={dict(types)} deliveries={len(queue.published)} ledger={len(ledger)} "
            f"released={len(devices)}",
            flush=True,
        )


async def drill(db: Database, mode: str) -> None:
    await initialize(db)
    queue = DeliveryWitness()
    children = []
    try:
        original = await spawn("worker", "original")
        children.append(original)
        await online(db, "original")
        task_id = await submit(db, fake=True)
        await dispatch(db, queue)
        await run("schedule")
        await dispatch(db, queue)
        first = await wait_task(db, task_id, TaskStatus.RUNNING)
        await run("api", str(task_id), "running")
        assert await queue.client.get("drill:active") == str(first.execution_id)
        if mode == "kill":
            original.kill()
            assert await original.wait() == -signal.Signals["SIGKILL"]
        else:
            original.send_signal(signal.Signals["SIGSTOP"])
        print(f"{mode} original pid={original.pid}", flush=True)
        await asyncio.sleep(0.3)
        async with db.session() as session:
            frozen = await session.get(Task, task_id)
            node = await session.get(Worker, "original")
            assert frozen and frozen.lease_expires_at and node
            deadline = frozen.lease_expires_at
            heartbeat = node.last_heartbeat_at
        replacement = await spawn("worker", "replacement")
        children.append(replacement)
        await online(db, "replacement")
        await asyncio.sleep(max(0, (deadline - datetime.now(UTC)).total_seconds()) + 0.3)
        async with db.session() as session:
            node = await session.get(Worker, "original")
            assert node and node.last_heartbeat_at == heartbeat
        await api(db, task_id, "expired")
        reapers = [Reaper(db, settings("reaper")) for _ in range(2)]
        groups = await asyncio.gather(*(r.run_once() for r in reapers))
        assert sum(row[1] for row in groups) == 1, groups
        assert (await reapers[0].run_once())[1] == 0
        print(f"concurrent reapers={groups}", flush=True)
        await run("api", str(task_id), "queued")
        await dispatch(db, queue)
        async with db.session() as session:
            event = await session.scalar(
                select(OutboxEvent)
                .where(OutboxEvent.event_type == "task.ready")
                .order_by(OutboxEvent.created_at.desc())
            )
            assert event and event.processed_at
            await queue.publish_outbox(
                event_id=event.id, event_type=event.event_type, payload=event.payload
            )
        await run("schedule")
        await dispatch(db, queue)
        second = await wait_task(db, task_id, TaskStatus.RUNNING)
        assert second.worker_id == "replacement" and second.execution_id != first.execution_id
        if mode == "pause":
            await queue.client.set("drill:resume", "now")
            original.send_signal(signal.Signals["SIGCONT"])
            async with asyncio.timeout(8):
                for _ in range(70):
                    if await queue.client.get("drill:rejected") == str(first.execution_id):
                        break
                    await asyncio.sleep(0.1)
                else:
                    raise AssertionError("No stale writer verdict")
            current = await wait_task(db, task_id, TaskStatus.RUNNING)
            assert current.execution_id == second.execution_id
        await wait_task(db, task_id, TaskStatus.SUCCEEDED)
        await dispatch(db, queue)
        await run("api", str(task_id), "succeeded")
        await audit(db, queue, task_id)
    finally:
        for child in children:
            if child.returncode is None:
                child.kill()
                await child.wait()
        await queue.close()


async def main(role: str, *args: str) -> None:
    isolated()
    db = Database(DATABASE)
    try:
        if role == "worker":
            await worker(args[0])
        elif role == "api":
            await api(db, uuid.UUID(args[0]), args[1])
        elif role == "schedule":
            result = await scheduler(db, "drill", None, lease=15).run_once()
            assert result.placed
            print(f"scheduler pid={os.getpid()} placed={result.worker_id}", flush=True)
        elif role in {"pause", "kill"}:
            await drill(db, role)
        else:
            raise ValueError(role)
    finally:
        await db.dispose()


if __name__ == "__main__":
    asyncio.run(main(*sys.argv[1:]))
