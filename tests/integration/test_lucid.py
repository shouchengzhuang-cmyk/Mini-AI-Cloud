"""Run one case with pytest -q -s tests/integration/test_lucid.py -k test_d.

Every case starts from a fresh SQLite database. Device records, Redis and the
runtime are local test doubles. The API, scheduler and accounting code are real.
"""

import asyncio
import uuid
from datetime import timedelta
from unittest.mock import patch

import pytest
from httpx import AsyncClient
from sqlalchemy import Connection, event, func, select
from sqlalchemy.ext.asyncio import AsyncSession

from api.services.outbox import OutboxDispatcher
from api.services.reaper import Reaper
from core.config import Settings
from core.database import Database
from core.enums import TaskStatus, WorkerStatus
from core.redis import READY_STREAM, RedisQueue
from models.outbox import OutboxEvent
from models.scheduling import PlacementAttempt, ReservationGPUDevice, ResourceReservation
from models.task import Task, TaskEvent, TaskLog
from models.usage import ProjectQuotaState, TaskExecution, UsageLedger
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.outbox import OutboxRepository
from repositories.scheduling import SchedulingRepository, task_snapshot
from repositories.tasks import LEGACY_PROJECT_ID, TaskRepository
from repositories.workers import WorkerRepository
from scheduler import Scheduler, TaskAssignment
from scheduler.evidence import DecisionRecorder
from scheduler.global_scheduler import GlobalScheduler
from scheduler.policies import WorkerSnapshot, choose_placement
from worker.executor import TaskExecutor
from worker.fake_runtime import FakeComputeRuntime
from worker.heartbeat import ActiveExecution

pytestmark = pytest.mark.integration

CPU_JOB = {
    "image": "python:3.12-slim",
    "command": ["echo", "ready"],
    "cpu_limit": 1.0,
    "memory_limit_mb": 1024,
    "network_enabled": False,
}


async def _register(db: Database, name: str, cards: int) -> uuid.UUID:
    async with db.session() as session, session.begin():
        worker = await WorkerRepository.register(
            session,
            worker_id=name,
            hostname=f"{name}.invalid",
            concurrency=4,
            cpu_count=8,
            memory_total_mb=8192,
            docker_version="test",
            labels={"node": name},
            gpu_count=cards,
            gpu_model="LUCID-16" if cards else None,
            gpu_memory_mb=16384 * cards,
        )
        await session.flush()
        await WorkerRepository.replace_gpu_inventory(
            session,
            worker_id=name,
            worker_session_id=worker.worker_session_id,
            devices=[
                {
                    "uuid": f"GPU-{name}-{i}",
                    "index": i,
                    "model": "LUCID-16",
                    "memory_total_mb": 16384,
                    "memory_free_mb": 16384,
                    "fake": True,
                }
                for i in range(cards)
            ],
        )
        return worker.worker_session_id


async def _submit(
    db: Database,
    cards: int,
    *,
    node: str | None = None,
    priority: int = 50,
    order: int = 0,
    cpu: float = 1.0,
) -> uuid.UUID:
    async with db.session() as session, session.begin():
        task = await TaskRepository.create_queued(
            session,
            image="python:3.12-slim",
            command=["echo", "ready"],
            environment={},
            timeout_seconds=30,
            max_retries=0,
            cpu_limit=cpu,
            memory_limit_mb=1024,
            labels={"node": node} if node else {},
            network_enabled=False,
            gpu_count=cards,
            priority=priority,
            idempotency_key=None,
            request_hash=None,
        )
        task.queue_order = order
        return task.id


def _scheduler(
    db: Database, policy: str = "spread", name: str = "S1", recorder: DecisionRecorder | None = None
) -> GlobalScheduler:
    return GlobalScheduler(
        db.session_factory,
        scheduler_id=name,
        lease_seconds=60,
        policy=policy,
        aging_interval_seconds=60,
        cpu_price_per_hour=0,
        memory_price_per_gb_hour=0,
        gpu_price_per_hour=0,
        batch_size=1,
        decision_recorder=recorder,
    )


async def _timeline(db: Database, task_id: uuid.UUID) -> str:
    async with db.session() as session:
        states = await session.scalars(
            select(TaskEvent.status)
            .where(TaskEvent.task_id == task_id)
            .order_by(TaskEvent.sequence)
        )
        return " > ".join(states)


async def _take(db: Database, node: str, sid: uuid.UUID) -> TaskAssignment:
    scheduler = Scheduler(db.session, lease_seconds=60, mode="global", worker_session_id=sid)
    assignment = await scheduler.claim_for_worker(worker_id=node)
    assert assignment is not None
    return assignment


async def _start(db: Database, node: str, sid: uuid.UUID) -> TaskAssignment:
    """Drive the persistent state machine without running a container."""
    job = await _take(db, node, sid)
    async with db.session() as session, session.begin():
        for step in (
            TaskRepository.mark_pulling,
            TaskRepository.mark_starting,
            TaskRepository.mark_running,
        ):
            await step(
                session,
                task_id=job.task_id,
                worker_id=node,
                worker_session_id=sid,
                execution_id=job.execution_id,
                lease_seconds=60,
            )
    return job


async def _finish(db: Database, job: TaskAssignment, sid: uuid.UUID) -> bool:
    async with db.session() as session, session.begin():
        result = await TaskRepository.finish_execution(
            session,
            task_id=job.task_id,
            worker_id=job.worker_id,
            worker_session_id=sid,
            execution_id=job.execution_id,
            target=TaskStatus.SUCCEEDED,
            exit_code=0,
            error_message=None,
            retry_max_backoff_seconds=0,
            cpu_price_per_hour=0,
            gpu_price_per_hour=0,
        )
        return result.accepted


async def test_a_lifecycle(
    database: Database, api_client: AsyncClient, redis_queue: RedisQueue
) -> None:
    sid = await _register(database, "A", 0)
    created = await api_client.post("/api/v1/tasks", json=CPU_JOB)
    assert created.status_code == 201
    key = uuid.UUID(created.json()["id"])
    placed = await _scheduler(database).run_once()
    assert placed.placed and placed.task_id == key and placed.worker_id == "A"
    async with database.session() as session:
        reservation = (await session.scalars(select(ResourceReservation))).one()
        assert reservation.state == "active" and reservation.task_id == key
        assert (reservation.cpu_millicores, reservation.memory_mb) == (1000, 1024)
    job = await _take(database, "A", sid)
    assert job.task_id == key and job.execution_id == reservation.execution_id
    runtime = FakeComputeRuntime()
    executor = TaskExecutor(
        database,
        redis_queue,
        runtime,
        worker_id="A",
        worker_session_id=sid,
        settings=Settings(database_url=str(database.engine.url), control_plane_enabled=False),
    )

    # SQLite ignores FOR UPDATE. Serialize this case's system and stdout log
    # writers before either reads the per-task log sequence.
    @event.listens_for(database.engine.sync_engine, "begin")
    def begin_writer(connection: Connection) -> None:
        connection.exec_driver_sql("BEGIN IMMEDIATE")

    try:
        result = await executor.execute(ActiveExecution(key, job.execution_id))
    finally:
        event.remove(database.engine.sync_engine, "begin", begin_writer)
        await runtime.close()
    assert result.accepted and result.status == TaskStatus.SUCCEEDED
    states = await _timeline(database, key)
    assert states == (
        "pending > queued > scheduling > assigned > preparing > pulling > "
        "starting > running > succeeded"
    )
    async with database.session() as session:
        settled = (await session.scalars(select(ResourceReservation))).one()
        assert settled.id == reservation.id and settled.state == "released"
        assert settled.released_at is not None
        ledger = (await session.scalars(select(UsageLedger))).one()
        assert ledger.task_id == job.task_id
        assert ledger.execution_id == job.execution_id
        logs = (await session.scalars(select(TaskLog).order_by(TaskLog.sequence))).all()
        assert [log.sequence for log in logs] == list(range(1, len(logs) + 1))
        assert {"stdout", "system"} <= {log.stream.value for log in logs}
        quota = await session.get(ProjectQuotaState, LEGACY_PROJECT_ID)
        assert quota and quota.running_tasks == quota.reserved_cpu_millicores == 0
        assert quota.reserved_memory_mb == 0
        outbox = sorted(await session.scalars(select(OutboxEvent.event_type)))
        assert outbox == ["task.assigned", "task.ready", "task.terminal"]
    print(f"A HTTP={created.status_code} {states}")
    print(f"A task_id={key} execution_id={job.execution_id}")
    print(f"A reserved_for={reservation.execution_id} ledger_for={ledger.execution_id}")
    print(f"A reservation={reservation.state}>{settled.state} ledger=1 outbox={outbox}")


async def _cluster(db: Database) -> uuid.UUID:
    sessions = {name: await _register(db, name, 4) for name in "ABC"}
    for name, cards in (("B", 2), ("C", 4)):
        key = await _submit(db, cards, node=name)
        placed = await _scheduler(db).run_once()
        assert placed.placed and placed.task_id == key and placed.worker_id == name
        assert (await _start(db, name, sessions[name])).task_id == key
    assert await _free(db) == [4, 2, 0]
    return sessions["A"]


async def _free(db: Database) -> list[int]:
    async with db.session() as session:
        workers = await SchedulingRepository.worker_snapshots(session)
        return [sum(g.healthy and not g.allocated for g in w.gpu_devices) for w in workers]


async def test_b_fragmentation(database: Database) -> None:
    sid = await _cluster(database)
    scheduler = _scheduler(database)
    first = await _submit(database, 2, priority=80, order=1)
    assert (await scheduler.run_once()).worker_id == "A"
    job = await _start(database, "A", sid)
    assert job.task_id == first
    second = await _submit(database, 4, priority=70, order=2)
    blocked = await scheduler.run_once()
    free = await _free(database)
    assert free == [2, 2, 0]
    assert not blocked.placed and blocked.reason == "insufficient_gpu"
    async with database.session() as session:
        task = await session.get(Task, second)
        assert task and task.status == TaskStatus.QUEUED and task.execution_id is None
        assert task.unschedulable_reason == blocked.reason
        assert not await session.scalar(
            select(ResourceReservation.id).where(ResourceReservation.task_id == second)
        )
        print(f"B free={free} J2={task.status} reason={task.unschedulable_reason}")
    assert await _finish(database, job, sid)
    released = await _free(database)
    assert released == [4, 2, 0]
    retried = await scheduler.run_once()
    assert retried.placed and retried.task_id == second and retried.worker_id == "A"
    final = await _free(database)
    assert final == [0, 2, 0]
    print(f"B released={released} J2={retried.worker_id} free={final}")


@pytest.mark.parametrize("policy", ["spread", "binpack"])
async def test_c_policy(database: Database, policy: str) -> None:
    await _cluster(database)
    recorder = DecisionRecorder()
    scheduler = _scheduler(database, policy, recorder=recorder)
    first = await _submit(database, 2, priority=80, order=1)
    placed = await scheduler.run_once()
    assert placed.placed and placed.task_id == first
    async with database.session() as session:
        attempt = (
            await session.scalars(select(PlacementAttempt).where(PlacementAttempt.task_id == first))
        ).one()
        task = await session.get(Task, first)
        assert task is not None
        devices = sorted(task.gpu_device_ids)
    observation = recorder.get(LEGACY_PROJECT_ID, first, attempt.id)
    assert observation is not None and not observation.truncated
    scores = {c.worker_id: c.score for c in observation.candidates if c.rank}
    assert [(c.worker_id, c.reason) for c in observation.candidates if c.reason] == [
        ("C", "insufficient_gpu")
    ]
    free = await _free(database)
    second = await _submit(database, 4, priority=70, order=2)
    following = await scheduler.run_once()
    assert following.task_id == second
    if policy == "spread":
        assert scores == {"A": (0.5, 0, 0), "B": (1, 0, 1)}
        assert placed.worker_id == "A" and devices == ["GPU-A-0", "GPU-A-1"]
        assert free == [2, 2, 0]
        assert not following.placed and following.reason == "insufficient_gpu"
    else:
        assert scores == {"A": (0, -0.5, -0.125, -0.125), "B": (0, -1, -0.25, -0.25)}
        assert placed.worker_id == "B" and devices == ["GPU-B-2", "GPU-B-3"]
        assert free == [4, 0, 0]
        assert following.placed and following.worker_id == "A"
    print(f"C {policy} scores={scores}")
    print(f"C J1={placed.worker_id} free={free} J2={following.worker_id or following.reason}")


async def test_c_cpu_counterexample(database: Database) -> None:
    """Keep the same free GPUs, but let CPU dominate A's score for a one-card job."""
    sid = await _cluster(database)
    cpu_job = await _submit(database, 0, node="A", cpu=6.0)
    assert (await _scheduler(database).run_once()).worker_id == "A"
    assert (await _start(database, "A", sid)).task_id == cpu_job
    key = await _submit(database, 1)
    async with database.session() as session:
        task = await session.get(Task, key)
        assert task is not None
        request = task_snapshot(task)
        workers = await SchedulingRepository.worker_snapshots(session)
    spread, _ = choose_placement(request, workers, policy="spread")
    packed, _ = choose_placement(request, workers, policy="binpack")
    assert spread and spread.worker_id == "B" and spread.score == (0.75, 0, 1)
    assert packed and packed.worker_id == "A" and packed.score == (0, -0.875, -0.875, -0.25)
    free = await _free(database)
    assert free == [4, 2, 0]
    print(f"C CPU free={free} spread={spread.worker_id} binpack={packed.worker_id}")


async def test_d_race(database: Database, monkeypatch: pytest.MonkeyPatch) -> None:
    """Pause S1 after the read. Let S2 reserve the only device for a new urgent job."""
    await _register(database, "A", 1)
    first = await _submit(database, 1, priority=10)
    s1 = _scheduler(database, name="S1")
    s2 = _scheduler(database, name="S2")
    read = SchedulingRepository.worker_snapshots
    paused = asyncio.Event()
    resume = asyncio.Event()
    seen: list[str] = []

    async def pause_first_read(session: AsyncSession) -> list[WorkerSnapshot]:
        workers = await read(session)
        (worker,) = workers
        (device,) = worker.gpu_devices
        assert device.healthy and not device.allocated
        seen.append(device.uuid)
        if not paused.is_set():
            paused.set()
            await resume.wait()
        return workers

    # Only control the interleaving. No mocked score, write, exception or winner.
    monkeypatch.setattr(SchedulingRepository, "worker_snapshots", staticmethod(pause_first_read))
    async with asyncio.timeout(20), asyncio.TaskGroup() as group:
        pending = group.create_task(s1.run_once())
        await paused.wait()
        urgent = await _submit(database, 1, priority=100)
        winner = await s2.run_once()
        resume.set()
    loser = pending.result()
    assert seen == ["GPU-A-0", "GPU-A-0"]
    assert winner.placed and winner.task_id == urgent
    assert not loser.placed and loser.task_id == first and loser.reason == "placement_conflict"
    async with database.session() as session:
        attempts = (
            await session.scalars(select(PlacementAttempt).order_by(PlacementAttempt.scheduler_id))
        ).all()
        assert [(a.scheduler_id, a.outcome) for a in attempts] == [
            ("S1", "conflict"),
            ("S2", "placed"),
        ]
        assert attempts[0].detail == "a selected GPU was allocated concurrently"
        reservation = (await session.scalars(select(ResourceReservation))).one()
        link = (await session.scalars(select(ReservationGPUDevice))).one()
        assert reservation.task_id == urgent and reservation.released_at is None
        assert link.reservation_id == reservation.id and link.released_at is None
        task = await session.get(Task, first)
        assert task and task.status == TaskStatus.QUEUED and task.execution_id is None
        quota = await session.get(ProjectQuotaState, LEGACY_PROJECT_ID)
        assert quota and quota.queued_tasks == quota.running_tasks == quota.reserved_gpus == 1
        print(f"D seen={seen} S1={loser.reason} S2={attempts[1].outcome}")
        print(f"D {attempts[0].detail} reserved={quota.reserved_gpus} queued={quota.queued_tasks}")


async def _lose_worker(db: Database) -> tuple[TaskAssignment, uuid.UUID]:
    sid = await _register(db, "A", 1)
    task_id = await _submit(db, 1)
    assert (await _scheduler(db).run_once()).placed
    job = await _start(db, "A", sid)
    assert job.task_id == task_id
    reaper = Reaper(
        db,
        Settings(
            database_url=str(db.engine.url),
            control_plane_enabled=False,
            worker_offline_timeout=15,
            max_recovery_attempts=1,
            recovery_cleanup_grace_seconds=0,
        ),
    )
    # Advance only the test records. The system clock and production limits stay intact.
    async with db.session() as session, session.begin():
        worker = await session.get(Worker, "A")
        assert worker is not None
        worker.last_heartbeat_at = await database_utcnow(session) - timedelta(seconds=60)
    heartbeat_only = await reaper.run_once()
    assert heartbeat_only == (1, 0, 0)
    async with db.session() as session, session.begin():
        worker = await session.get(Worker, "A")
        task = await session.get(Task, task_id)
        assert worker and worker.status == WorkerStatus.OFFLINE and worker.reserved_gpus == 1
        assert task and task.status == TaskStatus.RUNNING and task.execution_id == job.execution_id
        task.lease_expires_at = await database_utcnow(session) - timedelta(seconds=1)
    expired = await reaper.run_once()
    assert expired == (0, 1, 1)
    async with db.session() as session:
        task = await session.get(Task, task_id)
        worker = await session.get(Worker, "A")
        reservation = (await session.scalars(select(ResourceReservation))).one()
        assert task and task.status == TaskStatus.QUEUED and task.recovery_count == 1
        assert task.worker_id is task.execution_id is task.lease_expires_at is None
        assert worker and worker.reserved_gpus == worker.running_tasks == 0
        assert reservation.state == "released" and reservation.released_at is not None
        execution = await session.get(TaskExecution, job.execution_id)
        assert execution and execution.status == "failed" and execution.error_code == "WORKER_LOST"
    states = await _timeline(db, task_id)
    assert states.endswith("running > failed > retrying > queued")
    print(f"E heartbeat={heartbeat_only} expired={expired} reserved={worker.reserved_gpus}")
    print(f"E {states}")
    print(f"E task_id={task_id} E1={job.execution_id} error={execution.error_code}")
    return job, sid


async def test_e_recovery(database: Database) -> None:
    await _lose_worker(database)


async def test_f_fencing(database: Database) -> None:
    old, sid = await _lose_worker(database)
    new_sid = await _register(database, "B", 1)
    placed = await _scheduler(database).run_once()
    assert placed.placed and placed.worker_id == "B"
    current = await _start(database, "B", new_sid)
    assert old.task_id == current.task_id and old.execution_id != current.execution_id
    old_accepted = await _finish(database, old, sid)
    assert not old_accepted
    async with database.session() as session:
        task = await session.get(Task, old.task_id)
        assert task and task.worker_id == "B" and task.execution_id == current.execution_id
        assert task.status == TaskStatus.RUNNING
        active = (
            await session.scalars(
                select(ResourceReservation).where(ResourceReservation.released_at.is_(None))
            )
        ).one()
        assert active.execution_id == current.execution_id
    accepted = await _finish(database, current, new_sid)
    assert accepted
    states = await _timeline(database, current.task_id)
    assert states.endswith("running > succeeded") and states.count("succeeded") == 1
    async with database.session() as session:
        assert await session.scalar(select(func.count(UsageLedger.id))) == 2
        # A count alone cannot tell which attempts were settled. Match by identity, not row order.
        charges = {row.execution_id: row for row in await session.scalars(select(UsageLedger))}
        assert set(charges) == {old.execution_id, current.execution_id}
        assert all(row.task_id == current.task_id for row in charges.values())
        quota = await session.get(ProjectQuotaState, LEGACY_PROJECT_ID)
        assert quota and quota.reserved_gpus == 0
    print(f"F task_id={current.task_id}")
    for attempt, job in (("E1", old), ("E2", current)):
        charge = charges[job.execution_id]
        print(f"F {attempt}={job.execution_id} worker={job.worker_id} ledger_id={charge.id}")
    print(f"F A.accepted={old_accepted} owner={task.worker_id} B.accepted={accepted} ledger=2")


async def test_g_idempotency(database: Database, api_client: AsyncClient) -> None:
    headers = {"Idempotency-Key": "lesson-7"}
    endpoint = "/api/v1/tasks"
    new = await api_client.post(endpoint, headers=headers, json=CPU_JOB)
    same = await api_client.post(endpoint, headers=headers, json=CPU_JOB)
    other = await api_client.post(endpoint, headers=headers, json=CPU_JOB | {"cpu_limit": 2.0})
    codes = [new.status_code, same.status_code, other.status_code]
    assert codes == [201, 201, 409]
    assert new.json() == same.json()
    reason = other.json()["error"]["code"]
    assert reason == "IDEMPOTENCY_KEY_REUSED"
    async with database.session() as session:
        task = (await session.scalars(select(Task))).one()
        ready = (await session.scalars(select(OutboxEvent))).one()
        assert str(task.id) == new.json()["id"] and task.cpu_limit == 1.0
        assert ready.aggregate_id == task.id and ready.event_type == "task.ready"
    print(f"G HTTP={codes} error={reason} tasks=1 ready=1")


async def test_h_outbox(database: Database, redis_queue: RedisQueue) -> None:
    key = await _submit(database, 0)
    dispatcher = OutboxDispatcher(database, redis_queue)
    with patch.object(redis_queue, "publish_outbox", side_effect=ConnectionError("test outage")):
        assert await dispatcher.dispatch_once() == 0
    async with database.session() as session, session.begin():
        entry = (await session.scalars(select(OutboxEvent))).one()
        assert entry.event_type == "task.ready" and entry.aggregate_id == key
        assert entry.attempts == 1 and entry.last_error == "test outage"
        assert entry.processed_at is None and entry.locked_by is None
        assert await redis_queue.client.xlen(READY_STREAM) == 0
        entry.available_at = await database_utcnow(session) - timedelta(seconds=1)
        print(f"H outage attempts={entry.attempts} messages=0 processed=False")

    # Redis accepted the event. Lose the DB acknowledgement before marking it processed.
    with (
        patch.object(OutboxRepository, "mark_processed", side_effect=RuntimeError("lost ack")),
        pytest.raises(RuntimeError, match="lost ack"),
    ):
        await dispatcher.dispatch_once()
    async with database.session() as session, session.begin():
        locked = await session.get(OutboxEvent, entry.id)
        assert locked and locked.processed_at is None and locked.locked_by == dispatcher.owner
        assert await redis_queue.client.xlen(READY_STREAM) == 1
        locked.locked_until = await database_utcnow(session) - timedelta(seconds=1)
        print("H lost ack messages=1 processed=False")

    restarted = OutboxDispatcher(database, redis_queue)
    assert await restarted.dispatch_once() == 1
    assert await restarted.dispatch_once() == 0
    records = await redis_queue.client.xrange(READY_STREAM)
    assert [fields["event_id"] for _, fields in records] == [str(entry.id)] * 2
    async with database.session() as session:
        done = (await session.scalars(select(OutboxEvent))).one()
        assert done.id == entry.id and done.processed_at is not None and done.last_error is None
    print(f"H recovered messages={len(records)} event_ids=1 processed=True")
