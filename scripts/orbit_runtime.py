"""Controlled, repeatable batches for the private ORBIT demo database."""

from __future__ import annotations

import asyncio
import hashlib
import json
import sqlite3
import statistics
import time
import uuid
from collections.abc import Awaitable, Callable
from typing import Any

from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from core.database import Database
from core.enums import ACTIVE_TASK_STATUSES, FINAL_TASK_STATUSES, TaskStatus, WorkerStatus
from models.scheduling import PlacementAttempt, ResourceReservation
from models.task import Task
from models.worker import Worker
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scheduler.global_scheduler import GlobalScheduler
from worker.fake_runtime import FakeComputeRuntime
from worker.runtime import ExecutionSpec

# Small arrivals compete with full-node gangs. All are already queued at capture.
BATCH = (
    (1, 1.20),
    (1, 1.10),
    (1, 0.95),
    (4, 0.38),
    (4, 0.32),
    (4, 0.42),
    (2, 0.24),
    (1, 0.18),
    (2, 0.26),
    (1, 0.20),
    (3, 0.28),
    (2, 0.25),
)
NODES = {"worker-0001": (4, 24576), "worker-0002": (4, 16384), "worker-0003": (2, 32768)}
LEASE = 120.0
CLOCK_GRACE_SECONDS = 5.0
type Row = dict[str, Any]


class DemoClockError(RuntimeError):
    """The private database clock has not caught up with an execution's start."""


class Batch:
    """Drive the normal Mini placement and execution fences, without a cluster listener."""

    def __init__(self, db: Database, project: uuid.UUID, default_policy: str) -> None:
        self.db = db
        self.project = project
        self.default_policy = default_policy
        self.sessions: dict[str, uuid.UUID] = {}
        self.durations: dict[str, float] = {}
        self.clock_retries = 0

    async def prepare(self) -> None:
        async with self.db.session() as session, session.begin():
            workers = {w.id: w for w in await session.scalars(select(Worker))}
            if workers and workers.keys() != NODES.keys():
                raise RuntimeError("Not an ORBIT demo inventory")
            for name, (cards, capacity) in NODES.items():
                if workers:
                    self.sessions[name] = workers[name].worker_session_id
                    await WorkerRepository.set_status(session, name, WorkerStatus.ONLINE)
                    continue
                worker = await WorkerRepository.register(
                    session,
                    worker_id=name,
                    hostname=name,
                    concurrency=6,
                    cpu_count=12,
                    memory_total_mb=65536,
                    docker_version=None,
                    labels={"region": "demo"},
                    runtime_types=["fake"],
                    gpu_count=cards,
                    gpu_memory_mb=capacity * cards,
                    gpu_model=None,
                )
                await session.flush()
                self.sessions[name] = worker.worker_session_id
                await WorkerRepository.replace_gpu_inventory(
                    session,
                    worker_id=name,
                    worker_session_id=worker.worker_session_id,
                    devices=[
                        {
                            "uuid": f"fake-{name}-{index}",
                            "index": index,
                            "model": f"ORBIT-Fake-{capacity // 1024}G",
                            "memory_total_mb": capacity,
                            "memory_free_mb": capacity,
                            "health": "healthy",
                            "fake": True,
                            "vendor": "nvidia",
                            "accelerator_kind": "gpu",
                        }
                        for index in range(cards)
                    ],
                )
        await self.reset_queue()

    async def _settle(self, write: Callable[[AsyncSession], Awaitable[None]]) -> None:
        """A VM clock step can put SQLite's CURRENT_TIMESTAMP before a task's start."""
        deadline = time.monotonic() + CLOCK_GRACE_SECONDS
        while True:
            try:
                async with self.db.session() as session, session.begin():
                    await write(session)
                return
            except IntegrityError as exc:
                # The transaction has rolled back. Wait outside the single connection
                # and repeat only settlement, never the runtime or a policy command.
                if (
                    not isinstance(exc.orig, sqlite3.IntegrityError)
                    or str(exc.orig) != "CHECK constraint failed: ck_usage_ledger_period"
                ):
                    raise
                if time.monotonic() >= deadline:
                    raise DemoClockError from exc
                self.clock_retries += 1
                await asyncio.sleep(0.25)

    async def reset_queue(self) -> None:
        """Recover an interrupted private run through normal cancellation and settlement."""

        async def replace(session: AsyncSession) -> None:
            unfinished = list(
                await session.scalars(
                    select(Task).where(
                        Task.project_id == self.project, Task.status.not_in(FINAL_TASK_STATUSES)
                    )
                )
            )
            for old in unfinished:
                await TaskRepository.cancel(session, old.id)
                if old.status in ACTIVE_TASK_STATUSES and old.execution_id and old.worker_id:
                    result = await TaskRepository.finish_execution(
                        session,
                        task_id=old.id,
                        execution_id=old.execution_id,
                        worker_id=old.worker_id,
                        worker_session_id=self.sessions[old.worker_id],
                        target=TaskStatus.CANCELLED,
                        exit_code=143,
                        error_message="demo interrupted",
                        retry_max_backoff_seconds=0,
                        cpu_price_per_hour=0,
                        gpu_price_per_hour=0,
                    )
                    if not result.accepted:
                        raise RuntimeError("Interrupted reservation lost ownership")
            self.durations.clear()
            for index, (cards, delay) in enumerate(BATCH):
                task = await TaskRepository.create_queued(
                    session,
                    image="orbit-fake",
                    command=["orbit", str(index + 1)],
                    environment={},
                    runtime_type="fake",
                    timeout_seconds=120,
                    max_retries=0,
                    cpu_limit=1,
                    memory_limit_mb=1024,
                    labels={},
                    network_enabled=False,
                    gpu_count=cards,
                    gpu_memory_mb=8192,
                    idempotency_key=None,
                    request_hash=None,
                    project_id=self.project,
                    priority=90 - index,
                )
                task.queue_order = index + 1
                self.durations[str(task.id)] = delay

        await self._settle(replace)

    async def set_available(self, name: str, available: bool) -> None:
        async with self.db.session() as session, session.begin():
            worker = await WorkerRepository.set_status(
                session,
                name,
                WorkerStatus.ONLINE if available else WorkerStatus.OFFLINE,
                worker_session_id=self.sessions[name],
            )
            if worker is None:
                raise RuntimeError("Worker session changed")

    async def _execute(self, task: Task, started: float) -> Row:
        wid, execution = task.worker_id, task.execution_id
        if not wid or not execution:
            raise RuntimeError("Missing assignment")
        session_id = self.sessions[wid]
        runtime = FakeComputeRuntime(delay_seconds=self.durations[str(task.id)])
        spec = ExecutionSpec(
            task_id=task.id,
            execution_id=execution,
            worker_id=wid,
            worker_session_id=session_id,
            image=task.image,
            command=tuple(task.command),
            environment={},
            timeout_seconds=task.timeout_seconds,
            cpu_limit=task.cpu_limit,
            memory_limit_mb=task.memory_limit_mb,
            gpu_count=task.gpu_count,
            network_enabled=False,
            labels={},
            runtime_type="fake",
            project_id=self.project,
        )
        async with self.db.session() as session, session.begin():
            for step in (TaskRepository.mark_pulling, TaskRepository.mark_starting):
                await step(
                    session,
                    task_id=task.id,
                    worker_id=wid,
                    execution_id=execution,
                    worker_session_id=session_id,
                    lease_seconds=LEASE,
                )
        handle = await runtime.prepare(spec)
        try:
            await runtime.start(handle)
            async with self.db.session() as session, session.begin():
                await TaskRepository.mark_running(
                    session,
                    task_id=task.id,
                    worker_id=wid,
                    execution_id=execution,
                    worker_session_id=session_id,
                    lease_seconds=LEASE,
                )
            wait = time.perf_counter() - started
            code = await runtime.wait(handle)

            async def finish(session: AsyncSession) -> None:
                outcome = await TaskRepository.finish_execution(
                    session,
                    task_id=task.id,
                    worker_id=wid,
                    execution_id=execution,
                    worker_session_id=session_id,
                    target=TaskStatus.SUCCEEDED if code == 0 else TaskStatus.FAILED,
                    exit_code=code,
                    error_message=None,
                    retry_max_backoff_seconds=0,
                    cpu_price_per_hour=0,
                    gpu_price_per_hour=0,
                )
                if not outcome.accepted or code:
                    raise RuntimeError("Execution failed or stale")

            await self._settle(finish)
            return {
                "id": task.queue_order,
                "worker": wid,
                "gpu_count": task.gpu_count,
                "wait": wait,
                "jct": time.perf_counter() - started,
            }
        finally:
            await runtime.cleanup(handle)
            await runtime.close()

    async def _take(self, worker: str) -> Task | None:
        async with self.db.session() as session, session.begin():
            return await TaskRepository.take_global_assignment(
                session,
                worker_id=worker,
                worker_session_id=self.sessions[worker],
                lease_seconds=LEASE,
            )

    async def replay(self, policy: str, version: int) -> Row:
        run_id = uuid.uuid4().hex
        self.clock_retries = 0
        scheduler = GlobalScheduler(
            self.db.session_factory,
            scheduler_id=f"orbit-{run_id}",
            lease_seconds=LEASE,
            policy=self.default_policy,
            aging_interval_seconds=60,
            cpu_price_per_hour=0,
            memory_price_per_gb_hour=0,
            gpu_price_per_hour=0,
            batch_size=len(BATCH),
        )
        async with self.db.session() as session:
            queue = list(
                await session.scalars(
                    select(Task)
                    .where(Task.project_id == self.project, Task.status == TaskStatus.QUEUED)
                    .order_by(Task.queue_order)
                )
            )
            inventory = list(
                await session.scalars(select(Worker).where(Worker.status == WorkerStatus.ONLINE))
            )
        jobs = [(t.gpu_count, self.durations[str(t.id)]) for t in queue]
        if tuple(jobs) != BATCH or not inventory:
            raise RuntimeError("Batch or inventory is unavailable")
        signature = [
            [
                t.queue_order,
                t.priority,
                t.cpu_millicores,
                t.memory_limit_mb,
                t.gpu_count,
                t.gpu_memory_mb,
                self.durations[str(t.id)],
            ]
            for t in queue
        ]
        workload = hashlib.sha256(json.dumps(signature, separators=(",", ":")).encode()).hexdigest()
        completed: list[Row] = []
        pending: set[asyncio.Task[Row]] = set()
        started = time.perf_counter()
        try:
            async with asyncio.timeout(60), asyncio.TaskGroup() as group:
                while len(completed) < len(BATCH):
                    await scheduler.run_once()
                    for name in self.sessions:
                        while task := await self._take(name):
                            pending.add(group.create_task(self._execute(task, started)))
                    if not pending:
                        raise RuntimeError("No feasible assignment for the remaining tasks")
                    done, pending = await asyncio.wait(pending, return_when=asyncio.FIRST_COMPLETED)
                    completed.extend(t.result() for t in done)
            elapsed = time.perf_counter() - started
            async with self.db.session() as session:
                attempts = list(
                    await session.scalars(
                        select(PlacementAttempt).where(
                            PlacementAttempt.scheduler_id == f"orbit-{run_id}"
                        )
                    )
                )
                active = await session.scalar(
                    select(func.count())
                    .select_from(ResourceReservation)
                    .where(ResourceReservation.released_at.is_(None))
                )
            if active or not attempts or any(a.policy != policy for a in attempts):
                raise RuntimeError("Policy or reservation discrepancy")
            if len({row["id"] for row in completed}) != len(BATCH):
                raise RuntimeError("Batch completion mismatch")
            waits = sorted(row["wait"] for row in completed)
            busy = sum((row["jct"] - row["wait"]) * row["gpu_count"] for row in completed)
            return {
                "evidence_kind": "FAKE_RUNTIME",
                "run_id": run_id,
                "policy": policy,
                "version": version,
                "workload_digest": workload,
                "workers": sorted(w.id for w in inventory),
                "elapsed_seconds": elapsed,
                "submitted": len(queue),
                "completed": len(completed),
                "attempts": len(attempts),
                "clock_retries": self.clock_retries,
                "active_reservations": active,
                "placements": sorted(completed, key=lambda r: r["id"]),
                "metrics": {
                    "mean_wait": statistics.mean(waits),
                    "p95_wait": statistics.quantiles(waits, n=100, method="inclusive")[94],
                    "mean_jct": statistics.mean(row["jct"] for row in completed),
                    "makespan": elapsed,
                    "throughput": len(completed) / elapsed,
                    "utilization": busy / (elapsed * sum(w.gpu_count for w in inventory)),
                },
                "comparison": None,
            }
        finally:
            await self.reset_queue()
