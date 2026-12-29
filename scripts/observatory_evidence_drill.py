"""Disposable Docker test driver. Run via scripts/observatory_drill.sh only."""

import asyncio
import gc
import os
import statistics
import sys
import time
import uuid
from pathlib import Path

from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from redis import Redis
from sqlalchemy import select

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.observatory_evidence import install_evidence
from core.database import Database
from core.enums import ProjectRole
from core.rbac import Principal, PrincipalKind
from models import Base
from models.identity import Project
from models.scheduling import PlacementAttempt
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scheduler.evidence import DecisionRecorder
from scheduler.evidence_redis import RedisEvidence
from scheduler.global_scheduler import GlobalScheduler
from scripts.observatory_metrics import report

DATABASE = "postgresql+asyncpg://postgres@drill-db/drill"
REDIS = "redis://drill-cache:6379/0"
PROJECT = uuid.UUID(int=1)
OTHER = uuid.UUID(int=2)


def isolated() -> None:
    if not __debug__ or os.getenv("MINI_ISOLATED_DRILL") != "1" or not Path("/.dockerenv").exists():
        raise RuntimeError("Run inside the isolated drill containers")


async def initialize(db: Database) -> None:
    async with db.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all, checkfirst=False)
    async with db.session() as session, session.begin():
        for i, project in enumerate((PROJECT, OTHER)):
            session.add(Project(id=project, name=f"Project {i}", slug=f"project-{i}"))


def client(
    db: Database,
    recorder: DecisionRecorder | None,
    *,
    project: uuid.UUID = PROJECT,
    role: ProjectRole = ProjectRole.ADMIN,
) -> AsyncClient:
    app = FastAPI()
    register_exception_handlers(app)
    install_evidence(app)
    app.state.database = db
    app.state.observatory_recorder = recorder
    principal = Principal(
        kind=PrincipalKind.API_KEY,
        project_id=project,
        user_id=uuid.uuid4(),
        api_key_id=uuid.uuid4(),
        key_prefix="test",
        role=role,
    )
    app.dependency_overrides[get_principal] = lambda: principal
    return AsyncClient(transport=ASGITransport(app=app), base_url="http://drill")


def scheduler(
    db: Database, name: str, recorder: DecisionRecorder | None, lease: float = 120
) -> GlobalScheduler:
    return GlobalScheduler(
        db.session_factory,
        scheduler_id=name,
        lease_seconds=lease,
        policy="binpack",
        aging_interval_seconds=60,
        cpu_price_per_hour=0.1,
        memory_price_per_gb_hour=0.01,
        gpu_price_per_hour=1,
        batch_size=1,
        decision_recorder=recorder,
    )


async def submit(db: Database, *, fake: bool = False) -> uuid.UUID:
    async with db.session() as session, session.begin():
        task = await TaskRepository.create_queued(
            session,
            image="python:3.12-slim",
            command=["echo", "drill"],
            environment={},
            timeout_seconds=90,
            max_retries=0,
            cpu_limit=1 if fake else 2,
            memory_limit_mb=256,
            labels={},
            network_enabled=False,
            gpu_count=int(fake),
            runtime_type="fake" if fake else "docker",
            idempotency_key=None,
            request_hash=None,
            project_id=PROJECT,
        )
        return task.id


async def _schedule(db: Database, name: str) -> None:
    rec = DecisionRecorder(redis_url=REDIS)
    try:
        instance = scheduler(db, name, rec)
        with Redis.from_url(REDIS) as redis:
            if redis.incr("drill:started") == 2:
                redis.rpush("drill:gate", "go", "go")
            assert redis.blpop("drill:gate", timeout=20)
        async with asyncio.timeout(20):
            count = 0
            samples = []
            while count < 3:
                start = time.perf_counter()
                count += int((await instance.run_once()).placed)
                samples.append(1000 * (time.perf_counter() - start))
                await asyncio.sleep(0.01)
            report(name, samples)
    finally:
        rec.close()


async def _read(db: Database) -> None:
    rec = DecisionRecorder(redis_url=REDIS)
    async with db.session() as session:
        attempts = (
            await session.scalars(
                select(PlacementAttempt).where(
                    PlacementAttempt.scheduler_id.in_(["sched-a", "sched-b"])
                )
            )
        ).all()
    placed = [row for row in attempts if row.outcome == "placed"]
    assert len(placed) == 6 and len({row.task_id for row in placed}) == 6
    assert {row.scheduler_id for row in placed} == {"sched-a", "sched-b"}
    async with client(db, rec) as api:
        for row in attempts:
            path = f"/api/v1/observatory/tasks/{row.task_id}/decisions"
            response = await api.get(path)
            response.raise_for_status()
            data = response.json()
            assert data["storage"] == "redis"
            item = next(i for i in data["items"] if i["id"] == str(row.id))
            assert item["worker_id"] == row.worker_id and item["outcome"] == row.outcome
            snap = item["snapshot"]
            assert snap["policy_version"] and snap["worker_count"] == 3
            if row.outcome == "placed":
                assert snap["candidates"][0]["worker_id"] == row.worker_id
            assert snap["candidates"][0]["score"] and snap["candidates"][-1]["reason"]
    async with (
        client(db, rec, project=OTHER) as other,
        client(db, rec, role=ProjectRole.MEMBER) as member,
    ):
        assert (await other.get(path)).status_code == 404
        assert (await member.get(path)).status_code == 403
    rec.close()
    print(
        f"API pid={os.getpid()} 6 placements, {len(attempts)} snapshots, isolation 404/403",
        flush=True,
    )


async def _run_roles(*roles: str) -> None:
    jobs = [
        await asyncio.create_subprocess_exec(
            sys.executable, "-m", "scripts.observatory_evidence_drill", role
        )
        for role in roles
    ]
    exits = await asyncio.gather(*(p.wait() for p in jobs))
    assert exits == [0] * len(roles), exits


async def _publish(db: Database) -> None:
    await initialize(db)
    async with db.session() as session, session.begin():
        for name in ("tiny", "alpha", "beta"):
            await WorkerRepository.register(
                session,
                worker_id=name,
                hostname=name,
                concurrency=256,
                cpu_count=1 if name == "tiny" else 512,
                memory_total_mb=131072,
                docker_version="test",
                labels={},
                gpu_count=0,
                gpu_model=None,
                gpu_memory_mb=0,
            )
    for _ in range(6):
        await submit(db)
    await _run_roles("sched-a", "sched-b")
    await _run_roles("api", "api")


async def _bench(db: Database, mode: str) -> None:
    # Each arm owns a fresh interpreter. An alternating loop in one process
    # repeatedly charged collections triggered by both arms to the same arm.
    rec = DecisionRecorder(redis_url=REDIS) if mode == "redis" else None
    instance = scheduler(db, mode, rec)
    samples: list[float] = []
    full_gc = 0
    peer = "baseline" if rec else "redis"
    starts = mode == ("redis" if os.getenv("MINI_BENCH_REVERSE") == "1" else "baseline")
    gate = Redis.from_url(REDIS)
    try:
        # AB, BA, AB ... in separate processes sharing the same growing queue.
        # Hand off between the two turns of each pair, outside the timed interval.
        for i in range(105):
            first = starts == (i % 2 == 0)
            if not first:
                assert gate.blpop([f"bench:{mode}"], timeout=30)
            await submit(db)
            count = gc.get_stats()[2]["collections"]
            before = time.perf_counter()
            result = await instance.run_once()
            elapsed = 1000 * (time.perf_counter() - before)
            assert result.placed
            if i >= 5:
                samples.append(elapsed)
                full_gc += gc.get_stats()[2]["collections"] - count
            if first:
                gate.rpush(f"bench:{peer}", "go")
    finally:
        gate.close()
        if rec:
            rec.close()
    report(mode, samples)
    if rec:
        async with db.session() as session:
            rows = (
                await session.scalars(
                    select(PlacementAttempt).where(PlacementAttempt.scheduler_id == mode)
                )
            ).all()
        reader = DecisionRecorder(redis_url=REDIS)
        try:
            assert len(rows) == 105
            assert all(reader.get(PROJECT, row.task_id, row.id) for row in rows)
        finally:
            reader.close()
    print(
        f"{mode} n={len(samples)} median={statistics.median(samples):.2f}ms "
        f"p95={sorted(samples)[94]:.2f}ms max={max(samples):.2f}ms full_gc={full_gc}",
        flush=True,
    )


async def _outage(db: Database) -> None:
    rec = DecisionRecorder(redis_url=REDIS)
    instance = scheduler(db, "outage", rec)
    with Redis.from_url(REDIS) as redis:
        lost = await submit(db)
        redis.execute_command("CLIENT", "PAUSE", 1800, "ALL")
        before = time.perf_counter()
        assert (await instance.run_once()).placed
        elapsed = time.perf_counter() - before
        assert elapsed < 1.8
        await asyncio.sleep(2)
        restored = await submit(db)
        assert (await instance.run_once()).placed
    rec.close()
    reader = DecisionRecorder(redis_url=REDIS)
    async with client(db, reader) as api:
        for task in (lost, restored):
            item = (await api.get(f"/api/v1/observatory/tasks/{task}/decisions")).json()["items"][0]
            # CLIENT PAUSE queues received commands. A timed-out EVAL may still execute
            # after resume. Compare against storage rather than inferring a lost write.
            ident = uuid.UUID(item["id"])
            stored = reader.lookup(PROJECT, task, [ident])
            assert stored is not None
            available = ident in stored
            assert (item["snapshot"] is not None) == available
            assert bool(item["snapshot_gap"]) != available
            if task == restored:
                assert available
            else:
                print(f"paused snapshot persisted={available}")
    reader.close()
    print(f"Redis pause 1800ms; schedule {elapsed * 1000:.2f}ms, restored")


def _retention() -> None:
    store = RedisEvidence("redis://drill-cache:6379/1", capacity=2, ttl_seconds=2)
    now = int(time.time() * 1000)
    # Out-of-order insert, immutable duplicate, then eviction. Separate database for TTL.
    for key, offset, payload in [
        ("aa", 100, b"a"),
        ("bb", 200, b"b"),
        ("aa", 0, b"changed"),
        ("cc", 300, b"c"),
    ]:
        store.put(key, now - offset, payload)
        time.sleep(0.05)
    store.close()
    reader = RedisEvidence("redis://drill-cache:6379/1", capacity=2, ttl_seconds=2)
    assert reader.read({"aa", "bb", "cc"}) == {"aa": b"a", "bb": b"b"}
    time.sleep(2.1)
    assert reader.read({"aa", "bb", "cc"}) == {}
    reader.close()
    print("Duplicate, out-of-order, capacity and expiry passed")
    # Isolated DB 2: global capacity, two tenants, clock drift, corrupt payloads.
    url = "redis://drill-cache:6379/2"
    from scheduler.evidence import _file_key
    from scheduler.evidence_redis import _PREFIX

    keys = [(p, uuid.uuid4(), uuid.uuid4()) for p in (PROJECT, OTHER, OTHER)]
    store = RedisEvidence(url, capacity=2, ttl_seconds=30)
    now = int(time.time() * 1000)
    for tenant_key, offset in zip(keys, (-3000, -1000, 60000), strict=True):
        store.put(_file_key(tenant_key), now + offset, b"bad-json")
        # Separate storage eviction from writer-queue overflow tested below.
        store.close()
        store = RedisEvidence(url, capacity=2, ttl_seconds=30)
    store.put("dd", now - 60000, b"expired")
    store.close()
    with Redis.from_url(url) as redis:
        assert not redis.exists(_PREFIX + _file_key(keys[0]), _PREFIX + "dd")
        assert 0 < redis.pttl(_PREFIX + _file_key(keys[2])) <= 30000
        assert redis.exists(_PREFIX + _file_key(keys[1]))
    rec = DecisionRecorder(redis_url=url)
    assert rec.get(*keys[1]) is None
    rec.close()
    print("Cross-project eviction, future clock clamp, stale and damaged entries verified")
    # Fill a two-slot writer while Redis deliberately holds the first batch.
    small = RedisEvidence(url, capacity=2, ttl_seconds=30)
    with Redis.from_url(url) as redis:
        redis.execute_command("CLIENT", "PAUSE", 250, "ALL")
    small.put("ab", int(time.time() * 1000), b"slow")
    time.sleep(0.05)
    start = time.perf_counter()
    for i in range(12):
        small.put(f"{100 + i:x}", int(time.time() * 1000), b"queued")
    enqueue = time.perf_counter() - start
    small.close()
    assert enqueue < 0.25
    with Redis.from_url(url) as redis:
        retained = sum(redis.exists(_PREFIX + f"{100 + i:x}") for i in range(12))
    assert 0 < retained <= 2
    print(f"Backpressure enqueue_ms={enqueue * 1000:.2f} retained={retained}/12")


async def main(role: str) -> None:
    isolated()
    db = Database(DATABASE)
    try:
        if role == "publish":
            await _publish(db)
        elif role == "verify":
            await _run_roles("api", "api")
            await _run_roles("baseline", "redis")
            await _outage(db)
            _retention()
        elif role in {"baseline", "redis"}:
            await _bench(db, role)
        elif role == "api":
            await _read(db)
        elif role in {"sched-a", "sched-b"}:
            await _schedule(db, role)
        else:
            raise ValueError(role)
    finally:
        await db.dispose()


if __name__ == "__main__":
    asyncio.run(main(sys.argv[1]))
