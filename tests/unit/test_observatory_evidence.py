"""Real SQLite transactions, scheduler and API. Only authentication is injected."""

import asyncio
import multiprocessing
import uuid
from collections.abc import AsyncIterator
from dataclasses import replace
from datetime import UTC, datetime
from pathlib import Path
from threading import Barrier, Event, get_ident
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import select, update

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.observatory_evidence import install_evidence
from core.database import Database
from core.enums import ProjectRole, TaskStatus
from core.rbac import Principal, PrincipalKind
from models import Base
from models.identity import Project
from models.scheduling import GPUDevice, PlacementAttempt, ResourceReservation
from models.task import Task
from models.worker import Worker
from repositories.reservations import ReservationRepository
from repositories.scheduling import task_snapshot
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scheduler import evidence, evidence_store
from scheduler.evidence import DecisionRecorder, DecisionSnapshot, RequestEvidence
from scheduler.evidence_redis import RedisEvidence
from scheduler.global_scheduler import GlobalScheduler

PROJECT = uuid.UUID(int=1)
OTHER = uuid.UUID(int=2)
ROOT = "/api/v1/observatory"


@pytest.fixture
async def db() -> AsyncIterator[Database]:
    database = Database("sqlite+aiosqlite:///:memory:")
    async with database.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    async with database.session() as session, session.begin():
        for n, project in enumerate([PROJECT, OTHER]):
            session.add(Project(id=project, name=f"Project {n}", slug=f"project-{n}"))
    try:
        yield database
    finally:
        await database.dispose()


def _client(
    db: Database,
    recorder: DecisionRecorder | None,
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
    return AsyncClient(transport=ASGITransport(app=app), base_url="https://testserver")


async def _node(db: Database, name: str, cards: int = 1) -> None:
    async with db.session() as session, session.begin():
        worker = await WorkerRepository.register(
            session,
            worker_id=name,
            hostname=name,
            concurrency=4,
            cpu_count=4,
            memory_total_mb=4096,
            docker_version="test",
            labels={"local": "sensitive-label"},
            gpu_count=cards,
            gpu_model=None,
            gpu_memory_mb=cards * 8192,
        )
        await session.flush()
        await WorkerRepository.replace_gpu_inventory(
            session,
            worker_id=name,
            worker_session_id=worker.worker_session_id,
            devices=[
                {
                    "uuid": f"private-device-{name}-{n}",
                    "index": n,
                    "model": "test-model",
                    "memory_total_mb": 8192,
                    "memory_free_mb": 4096,
                    "health": "healthy",
                    "fake": True,
                }
                for n in range(cards)
            ],
        )


async def _task(db: Database) -> uuid.UUID:
    async with db.session() as session, session.begin():
        task = await TaskRepository.create_queued(
            session,
            image="python:3.12-slim",
            command=["echo", "job"],
            environment={"A": "private-env"},
            timeout_seconds=30,
            max_retries=0,
            cpu_limit=1.0,
            memory_limit_mb=256,
            labels={},
            network_enabled=False,
            gpu_count=1,
            gpu_memory_mb=1024,
            idempotency_key=None,
            request_hash=None,
            project_id=PROJECT,
        )
        return task.id


def _scheduler(db: Database, recorder: DecisionRecorder | None) -> GlobalScheduler:
    return GlobalScheduler(
        db.session_factory,
        scheduler_id="local-test",
        lease_seconds=30,
        policy="binpack",
        aging_interval_seconds=60,
        cpu_price_per_hour=0,
        memory_price_per_gb_hour=0,
        gpu_price_per_hour=0,
        decision_recorder=recorder,
    )


@pytest.mark.parametrize("role", [ProjectRole.VIEWER, ProjectRole.MEMBER])
async def test_dual_permission_required(db: Database, role: ProjectRole) -> None:
    async with _client(db, None, role=role) as client:
        for path in ["workers/a/devices", f"tasks/{uuid.uuid4()}/decisions"]:
            result = await client.get(f"{ROOT}/{path}")
            assert result.status_code == 403
            assert result.json()["error"]["code"] == "PERMISSION_DENIED"


@pytest.mark.parametrize("shared", [False, True])
async def test_actual_policy_ranking_and_evidence_isolation(
    db: Database, shared: bool, tmp_path: Path
) -> None:
    recorder = DecisionRecorder(directory=tmp_path if shared else None)
    task_id = await _task(db)
    scheduler = _scheduler(db, recorder)
    await _node(db, "cpu-only", cards=0)
    assert not (await scheduler.run_once()).placed
    await _node(db, "beta")
    await _node(db, "alpha")
    placed = await scheduler.run_once()
    assert placed.placed and placed.worker_id == "alpha"
    async with db.session() as session, session.begin():
        await session.execute(update(PlacementAttempt).values(detail="private-detail"))
        # The online inventory may change between scheduling and inspection.
        await session.execute(
            update(Worker).where(Worker.id == "beta").values(cpu_allocatable_millicores=9999)
        )
    history = f"{ROOT}/tasks/{task_id}/decisions"
    inventory = f"{ROOT}/workers/alpha/devices"
    async with _client(db, recorder) as client:
        result = await client.get(history)
        assert result.status_code == 200
        assert result.headers["cache-control"] == "private, no-store"
        assert not any(v in result.text for v in ["sensitive-label", "private-", "local-test"])
        body = result.json()
        assert body["task_id"] == str(task_id)
        decision, rejected = body["items"]
        assert rejected["outcome"] == "rejected"
        assert rejected["snapshot"]["worker_count"] == 1
        assert decision["outcome"] == "placed" and decision["snapshot_gap"] is None
        snapshot = decision["snapshot"]
        assert decision["timestamp_source"] == "assumed_host_local"
        elapsed = datetime.fromisoformat(decision["created_at"]) - datetime.fromisoformat(
            snapshot["captured_at"]
        )
        assert 0 <= elapsed.total_seconds() < 60
        assert snapshot["request"]["gpu_count"] == 1
        assert snapshot["request"]["cpu_millicores"] == 1000
        first, second, third = snapshot["candidates"]
        assert [first["rank"], second["rank"], third["rank"]] == [1, 2, None]
        assert first["worker_id"] == decision["worker_id"] == "alpha"
        assert first["score"] == second["score"] == [0, -1, -0.25, -0.0625]
        assert second["worker_id"] == "beta" and second["cpu_available_millicores"] == 4000
        assert third["reason"] == "insufficient_gpu_memory" and third["score"] is None
        reservation = body["reservations"][0]
        assert reservation["worker_id"] == "alpha" and reservation["released_at"] is None
        assert reservation["allocation_authority"] == "control_plane_exact_device"
        assert reservation["plugin_device_count"] is None
        assert reservation["plugin_observed_at"] is None
        page = (await client.get(history, params={"limit": 1})).json()
        assert page["truncated"] and page["items"] == [decision]
        assert (await client.get(history, params={"limit": 101})).status_code == 422
        inventory_result = await client.get(inventory)
        assert "private-device" not in inventory_result.text
        device = inventory_result.json()["items"][0]
        assert device["fake"] and device["reserved"] and device["task_id"] == str(task_id)
        empty = (await client.get(f"{ROOT}/workers/cpu-only/devices")).json()
        assert empty["items"] == [] and not empty["truncated"]
        assert empty["inventory_generation"] == 1
        assert datetime.fromisoformat(empty["inventory_updated_at"])
    async with _client(db, recorder, project=OTHER) as client:
        assert (await client.get(history)).status_code == 404
        foreign = await client.get(inventory)
        assert str(task_id) not in foreign.text
        redacted = foreign.json()["items"][0]
        assert redacted["reserved"] and redacted["task_id"] is None
    async with db.session() as session, session.begin():
        task = await session.get(Task, task_id)
        assert task is not None and task.execution_id is not None
        assert await ReservationRepository.release_and_settle(
            session,
            task=task,
            execution_id=task.execution_id,
            final_status=TaskStatus.SUCCEEDED,
            now=datetime.now(UTC),
            release_reason=TaskStatus.SUCCEEDED.value,
        )
    async with _client(db, recorder) as client:
        released = (await client.get(history)).json()
        assert released["reservations"][0]["release_reason"] == "succeeded"
        assert released["items"] == body["items"]
        free = (await client.get(inventory)).json()["items"][0]
        assert not free["reserved"] and free["task_id"] is None
        # A historical binding must not duplicate the row or leak its former owner.
        next_id = await _task(db)
        assert (await scheduler.run_once()).worker_id == "alpha"
        rebound = (await client.get(inventory)).json()["items"]
        assert len(rebound) == 1 and rebound[0]["task_id"] == str(next_id)


async def test_inventory_generation_missing_and_bounds(db: Database) -> None:
    await _node(db, "a", cards=4)
    async with db.session() as session, session.begin():
        await session.execute(
            update(GPUDevice).where(GPUDevice.device_index == 1).values(inventory_generation=0)
        )
        await session.execute(
            update(GPUDevice).where(GPUDevice.device_index == 2).values(health="missing")
        )
    async with _client(db, None) as client:
        path = f"{ROOT}/workers/a/devices"
        page = (await client.get(path)).json()
        assert [d["device_index"] for d in page["items"]] == [0, 3]
        assert (await client.get(path, params={"limit": 1})).json()["truncated"]
        assert (await client.get(path, params={"limit": 0})).status_code == 422
        assert (await client.get(f"{ROOT}/workers/unknown/devices")).status_code == 404


async def test_observation_is_optional_and_can_expire(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    clock = 0
    monkeypatch.setattr(evidence, "time", SimpleNamespace(monotonic=lambda: clock))
    recorder = DecisionRecorder(capacity=1, ttl_seconds=5)
    task_id = await _task(db)
    history = f"{ROOT}/tasks/{task_id}/decisions"
    await _scheduler(db, None).run_once()
    async with _client(db, None) as client:
        item = (await client.get(history)).json()["items"][0]
        assert item["snapshot"] is None and item["snapshot_gap"] == "observer_unavailable"
    scheduler = _scheduler(db, recorder)
    await scheduler.run_once()
    await scheduler.run_once()
    async with _client(db, DecisionRecorder()) as other_instance:
        missing = (await other_instance.get(history)).json()["items"]
        assert len(missing) == 3 and all(item["snapshot"] is None for item in missing)
        assert all(item["snapshot_gap"] == "not_captured_or_expired" for item in missing)
    async with _client(db, recorder) as client:
        latest, evicted, absent = (await client.get(history)).json()["items"]
        assert latest["snapshot"]["worker_count"] == 0
        assert evicted["snapshot"] is absent["snapshot"] is None
        clock = 5
        expired = (await client.get(history)).json()["items"][0]
        assert expired["snapshot"] is None
        assert expired["snapshot_gap"] == "not_captured_or_expired"


@pytest.mark.parametrize("shared", [False, True])
async def test_rollback_does_not_publish_snapshot(
    db: Database, shared: bool, tmp_path: Path
) -> None:
    recorder = DecisionRecorder(directory=tmp_path if shared else None)
    task_id = await _task(db)
    async with db.session() as session:
        task = await session.get(Task, task_id)
        assert task is not None
        recorder.observe(session, task_snapshot(task), [], [], {})
        row = PlacementAttempt(
            task_id=task_id,
            scheduler_id="test",
            policy="spread",
            outcome="rejected",
            reason="no_online_workers",
            effective_priority=50,
        )
        session.add(row)
        await session.flush()
        row_id = row.id
        assert recorder.get(PROJECT, task_id, row_id) is None
        await session.rollback()
        assert recorder.get(PROJECT, task_id, row_id) is None
        assert await session.scalar(select(PlacementAttempt.id)) is None


async def test_reused_session_releases_observations_after_commit_and_rollback(db: Database) -> None:
    recorder = DecisionRecorder()
    task_id = await _task(db)
    async with db.session() as session:
        dispatch = session.sync_session.dispatch
        for i in range(12):
            task = await session.get(Task, task_id)
            assert task is not None
            recorder.observe(session, task_snapshot(task), [], [], {})
            row = PlacementAttempt(
                task_id=task_id,
                scheduler_id="reuse",
                policy="spread",
                outcome="rejected",
                effective_priority=50,
            )
            session.add(row)
            await session.flush()
            key = row.id
            if i % 2:
                await session.commit()
            else:
                await session.rollback()
            assert (recorder.get(PROJECT, task_id, key) is not None) == bool(i % 2)
            assert "mini.observatory.pending" not in session.info
            counts = (
                len(dispatch.after_flush),
                len(dispatch.after_commit),
                len(dispatch.after_transaction_end),
            )
            if not i:
                original = counts
            assert counts == original


async def test_observer_failure_does_not_change_placement(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    recorder = DecisionRecorder()
    await _node(db, "ready")
    task_id = await _task(db)

    def fail(*args: object) -> None:
        raise RuntimeError("disabled sink")

    monkeypatch.setattr(recorder, "_store", fail)
    result = await _scheduler(db, recorder).run_once()
    assert result.placed and result.task_id == task_id
    async with _client(db, recorder) as client:
        body = (await client.get(f"{ROOT}/tasks/{task_id}/decisions")).json()
        assert body["items"][0]["snapshot"] is None
        assert body["items"][0]["outcome"] == "placed"


async def test_unknown_historical_reason_text_is_not_scattered_to_clients(db: Database) -> None:
    await _node(db, "a")
    task_id = await _task(db)
    assert (await _scheduler(db, None).run_once()).placed
    async with db.session() as session, session.begin():
        await session.execute(update(PlacementAttempt).values(reason="unknown private field"))
        await session.execute(update(ResourceReservation).values(release_reason="private text"))
    async with _client(db, None) as client:
        response = await client.get(f"{ROOT}/tasks/{task_id}/decisions")
        assert response.status_code == 200 and "private" not in response.text
        assert response.json()["items"][0]["reason"] == "redacted"
        assert response.json()["reservations"][0]["release_reason"] == "redacted"


async def test_candidate_budget_keeps_actual_winner(db: Database) -> None:
    recorder = DecisionRecorder()
    for n in range(evidence.MAX_WORKERS):
        await _node(db, f"cpu-{n}", cards=0)
    await _node(db, "winner")
    task_id = await _task(db)
    assert (await _scheduler(db, recorder).run_once()).worker_id == "winner"
    async with _client(db, recorder) as client:
        history = (await client.get(f"{ROOT}/tasks/{task_id}/decisions")).json()
        snap = history["items"][0]["snapshot"]
        assert snap["worker_count"] == evidence.MAX_WORKERS + 1 and snap["truncated"]
        assert len(snap["candidates"]) == evidence.MAX_WORKERS
        assert snap["candidates"][0]["worker_id"] == "winner"
        assert snap["candidates"][0]["rank"] == 1


def _publish_in_subprocess(directory: Path, barrier: Barrier, number: int) -> None:
    # Each scheduler owns a disposable DB so neither test writer serializes
    # behind the other's SQLite transactions. Only the evidence directory is shared.
    async def publish() -> None:
        db = Database(f"sqlite+aiosqlite:///{directory / f'{number}.db'}")
        try:
            async with db.engine.begin() as conn:
                await conn.run_sync(Base.metadata.create_all)
            async with db.session() as session, session.begin():
                session.add(Project(id=PROJECT, name="Project", slug="project"))
            await _node(db, f"node-{number}")
            await _task(db)
            recorder = DecisionRecorder(directory=directory)
            assert (await _scheduler(db, recorder).run_once()).placed
            async with db.session() as session:
                attempt = (await session.scalars(select(PlacementAttempt))).one()
                snapshot = recorder.get(PROJECT, attempt.task_id, attempt.id)
                assert snapshot is not None
                barrier.wait(timeout=30)
                for i in range(12):
                    recorder._store((PROJECT, OTHER, uuid.UUID(int=number * 100 + i)), snapshot)
        finally:
            await db.dispose()

    asyncio.run(publish())


async def test_two_process_writers_then_api_restart(tmp_path: Path) -> None:
    context = multiprocessing.get_context("spawn")
    barrier = context.Barrier(2)
    writers = [
        context.Process(target=_publish_in_subprocess, args=(tmp_path, barrier, i)) for i in (1, 2)
    ]
    for writer in writers:
        writer.start()
    for writer in writers:
        await asyncio.to_thread(writer.join, 90)
        assert writer.exitcode == 0
    reader = DecisionRecorder(directory=tmp_path)
    for i in (1, 2):
        db = Database(f"sqlite+aiosqlite:///{tmp_path / f'{i}.db'}")
        try:
            async with db.session() as session:
                attempt = (await session.scalars(select(PlacementAttempt))).one()
                task_id = attempt.task_id
            async with _client(db, reader) as client:
                history = await client.get(f"{ROOT}/tasks/{task_id}/decisions")
                row = history.json()["items"][0]
                assert row["outcome"] == "placed" and row["snapshot_gap"] is None
                assert row["snapshot"]["candidates"][0]["worker_id"] == f"node-{i}"
            assert reader.get(OTHER, task_id, attempt.id) is None
            assert reader.get(PROJECT, OTHER, attempt.id) is None
            ids = [uuid.UUID(int=i * 100 + k) for k in range(12)]
            copies = reader.get_many(PROJECT, OTHER, ids)
            assert set(copies) == set(ids)
            assert all(s.candidates[0].worker_id == f"node-{i}" for s in copies.values())
        finally:
            await db.dispose()


def test_shared_cache_retention_and_corrupt_record(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    now = 1_800_000_000_000_000_000
    monkeypatch.setattr(evidence_store, "time_ns", lambda: now)
    recorder = DecisionRecorder(directory=tmp_path, capacity=2, ttl_seconds=10)
    snapshot = DecisionSnapshot(
        datetime.now(UTC),
        "mini.choose_placement/v1",
        0,
        False,
        RequestEvidence("docker", 0, 0, 0, 0, None),
        (),
    )
    attempts = [uuid.uuid4() for _ in range(3)]
    for i, attempt in enumerate(attempts):
        record = replace(snapshot, request=replace(snapshot.request, cpu_millicores=i))
        recorder._store((PROJECT, OTHER, attempt), record)
        now += 1_000_000_000
    assert set(recorder.get_many(PROJECT, OTHER, attempts)) == set(attempts[1:])
    first, second = sorted(tmp_path.rglob("*.json"))
    first.write_bytes(b"{")
    unrelated = first.with_name("unrelated.json")
    unrelated.write_text("unrelated")
    reader = DecisionRecorder(directory=tmp_path)
    assert reader.get_many(PROJECT, OTHER, attempts) == {attempts[2]: record}
    first.write_bytes(second.read_bytes())
    assert reader.get(PROJECT, OTHER, attempts[1]) is None
    now += 9_000_000_000
    assert not reader.get_many(PROJECT, OTHER, attempts)
    assert list(tmp_path.rglob("*.json")) == [unrelated]


def test_shared_store_rechecks_existing_directory(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = evidence_store.EvidenceStore(tmp_path, 2, 60)
    key = "a" * 32
    store.put(key, b"first")
    assert store.read({key}) == {key: b"first"}

    def reject(path: Path) -> None:
        assert path == store.root
        raise PermissionError("unsafe evidence owner")

    with monkeypatch.context() as patch:
        patch.setattr(evidence_store, "_check_private", reject)
        with pytest.raises(PermissionError, match="unsafe evidence owner"):
            store.put(key, b"second")
    assert store.read({key}) == {key: b"first"}


def test_shared_store_rejects_non_directory(tmp_path: Path) -> None:
    root = tmp_path / "observatory-decisions-v1"
    root.write_text("unrelated")
    recorder = DecisionRecorder(directory=tmp_path)
    assert recorder.get(PROJECT, OTHER, uuid.uuid4()) is None
    assert root.read_text() == "unrelated"


async def test_shared_cache_lock_timeout_preserves_outcome(db: Database, tmp_path: Path) -> None:
    recorder = DecisionRecorder(directory=tmp_path)
    await _node(db, "ready")
    task_id = await _task(db)
    with evidence_store._locked(tmp_path / "observatory-decisions-v1"):
        assert (await _scheduler(db, recorder).run_once()).placed
    async with _client(db, recorder) as client:
        history = await client.get(f"{ROOT}/tasks/{task_id}/decisions")
        row = history.json()["items"][0]
        assert row["outcome"] == "placed" and row["snapshot"] is None


def test_shared_recorder_requires_opt_in_and_absolute_directory(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from api.main import create_app

    monkeypatch.setenv("MINI_OBSERVATORY_EVIDENCE_DIR", str(tmp_path))
    monkeypatch.delenv("MINI_OBSERVATORY_ENABLED", raising=False)
    assert create_app().state.observatory_recorder is None
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "1")
    assert create_app().state.observatory_recorder.shared
    local = DecisionRecorder()
    assert create_app(decision_recorder=local).state.observatory_recorder is local
    monkeypatch.setenv("MINI_OBSERVATORY_EVIDENCE_DIR", "relative")
    assert create_app().state.observatory_recorder is None


async def test_redis_failure_does_not_block_placement_or_api(
    db: Database,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    from redis import Redis

    release = Event()
    entered = Event()
    io_threads: set[int] = set()

    def unavailable(*args: object, **kwargs: object) -> None:
        io_threads.add(get_ident())
        entered.set()
        release.wait(3)
        raise ConnectionError("private-backend-error")

    monkeypatch.setattr(Redis, "execute_command", unavailable)
    rec = DecisionRecorder(redis_url="redis://unused.invalid/0", capacity=1)
    try:
        await _node(db, "ready")
        task_id = await _task(db)
        assert (await _scheduler(db, rec).run_once()).placed
        assert await asyncio.to_thread(entered.wait, 1)
        assert get_ident() not in io_threads
        release.set()
        async with _client(db, rec) as client:
            result = await client.get(f"{ROOT}/tasks/{task_id}/decisions")
            assert result.status_code == 200
            assert result.json()["storage"] == "redis"
            item = result.json()["items"][0]
            assert item["outcome"] == "placed" and item["snapshot_gap"] == "observer_unavailable"
            assert "private-backend-error" not in result.text
    finally:
        release.set()
        await asyncio.to_thread(rec.close)
    assert get_ident() not in io_threads
    assert "private-backend-error" not in caplog.text


async def test_redis_rollback_never_enqueues(db: Database, monkeypatch: pytest.MonkeyPatch) -> None:
    keys = []
    monkeypatch.setattr(RedisEvidence, "put", lambda *args: keys.append(args))
    rec = DecisionRecorder(redis_url="redis://unused.invalid/0")
    task_id = await _task(db)
    async with db.session() as session:
        task = await session.get(Task, task_id)
        assert task is not None
        rec.observe(session, task_snapshot(task), [], [], {})
        session.add(
            PlacementAttempt(
                task_id=task_id,
                scheduler_id="test",
                policy="spread",
                outcome="rejected",
                effective_priority=50,
            )
        )
        await session.flush()
        assert not keys
        await session.rollback()
        assert not keys
    await _scheduler(db, rec).run_once()
    rec.close()
    assert len(keys) == 1


async def test_device_metrics_identity_expiry_and_fake_boundary(
    db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from datetime import timedelta

    from worker import device_metrics as dm

    monkeypatch.setenv("MINI_DEVICE_METRICS_DIR", str(tmp_path))
    await _node(db, "alpha")
    store = dm._store()
    assert store is not None
    key = dm.key("alpha", "nvidia", "private-device-alpha-0")
    now = datetime.now(UTC)
    valid = dm.Sample(sampled_at=now, source="nvml", utilization_pct=0)
    store.put(key, valid.model_dump_json().encode())
    async with _client(db, None) as client:

        async def read() -> dict[str, object]:
            response = await client.get(f"{ROOT}/workers/alpha/devices")
            assert response.status_code == 200 and "private-device" not in response.text
            return dict(response.json()["items"][0])

        assert (await read())["telemetry"] is None
        async with db.session() as s, s.begin():
            await s.execute(update(GPUDevice).values(fake=False))
        item = await read()
        assert item["device_key"] and item["telemetry"] == valid.model_dump(mode="json")
        changes: list[dict[str, object]] = [
            {"source": "dcmi"},
            {"sampled_at": now - timedelta(minutes=1)},
            {"sampled_at": now + timedelta(minutes=1)},
        ]
        for change in changes:
            store.put(key, valid.model_copy(update=change).model_dump_json().encode())
            assert (await read())["telemetry"] is None
        store.put(key, b"corrupt")
        assert (await read())["telemetry"] is None


def test_native_vendor_metrics() -> None:
    from typing import Any
    from unittest.mock import Mock

    from worker.native_metrics import sample_ascend, sample_nvidia

    nv = Mock()
    nv.nvmlDeviceIsMigDeviceHandle.return_value = False
    nv.nvmlDeviceGetUUID.return_value = b"GPU-a"
    nv.nvmlDeviceGetUtilizationRates.return_value = SimpleNamespace(gpu=24)
    nv.nvmlDeviceGetTemperature.return_value = 999
    nv.nvmlDeviceGetPowerUsage.return_value = 70000
    nv.nvmlSystemGetDriverVersion.return_value = b"123.4"
    assert sample_nvidia("GPU-b", nv) == {}
    result = sample_nvidia("GPU-a", nv)
    assert (
        result["power_w"] == 70
        and result["utilization_pct"] == 24
        and "temperature_c" not in result
    )
    assert nv.nvmlShutdown.call_count == 2
    nv.nvmlDeviceIsMigDeviceHandle.return_value = True
    assert sample_nvidia("GPU-a", nv) == {}
    dcmi = Mock()
    dcmi.dcmi_init.return_value = 0

    def read(card: int, chip: int, field: int, out: Any) -> int:
        assert (card, chip, field) == (1, 2, 2)
        out._obj.value = 44
        return 0

    dcmi.dcmi_get_device_utilization_rate.side_effect = read
    assert sample_ascend(1, 2, dcmi) == {"source": "dcmi", "utilization_pct": 44}
    dcmi.dcmi_init.return_value = 1
    assert sample_ascend(1, 2, dcmi) == {}


def test_sampler_isolates_bad_card_and_initializes_dcmi_once(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from unittest.mock import Mock

    from worker import device_metrics as dm
    from worker import gpu_inventory as gi
    from worker import native_metrics as nm

    monkeypatch.setenv("MINI_DEVICE_METRICS_DIR", str(tmp_path))
    vendor = "huawei-ascend"
    cards = [
        SimpleNamespace(
            fake=False, vendor=vendor, kubernetes_resource_name=None, device_id=identity
        )
        for identity in ("bad", "ASCEND-1-0", "ASCEND-2-0")
    ]
    monkeypatch.setattr(
        gi.AscendNpuSMIInventoryProvider, "discover", lambda self: SimpleNamespace(devices=cards)
    )
    library = Mock()
    library.dcmi_init.return_value = 0
    library.dcmi_get_device_utilization_rate.return_value = 0
    monkeypatch.setattr(nm, "_resolve_trusted_dcmi_path", lambda: "stub")
    monkeypatch.setattr(nm.ctypes, "CDLL", lambda path: library)
    nm._load_dcmi_library.cache_clear()
    try:
        assert dm.collect("node", vendor) == 2
        library.dcmi_init.assert_called_once()
        identities = {dm.key("node", vendor, item.device_id): "dcmi" for item in cards}
        assert len(dm.snapshot(identities)) == 2
    finally:
        nm._load_dcmi_library.cache_clear()
