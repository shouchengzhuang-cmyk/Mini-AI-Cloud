"""Exercise real project keys, transactional placement and isolated control-plane state."""

import asyncio
import hashlib
import json
import secrets
import uuid
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import dataclass
from datetime import datetime
from typing import Any

import pytest
import pytest_asyncio
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import event, func, select, text, update
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.ext.asyncio import AsyncSession

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.routes import orbit
from api.schemas.accelerators import AcceleratorRequest
from api.services import orbit_snapshot
from api.services.orbit_snapshot import begin_read_view
from core.config import Settings
from core.database import Database
from core.enums import ProjectRole, TaskStatus, WorkerStatus
from core.rbac import Principal
from core.redis import RedisQueue
from core.security import hash_password_async
from models.identity import ProjectMembership
from models.scheduling import (
    GPUDevice,
    PlacementAttempt,
    ResourceReservation,
    SchedulerPolicyRevision,
)
from models.task import Task
from models.usage import AuditEvent
from models.worker import Worker
from repositories.audit import AuditRepository
from repositories.identity import ApiKeyRepository, ProjectRepository, UserRepository
from repositories.scheduler_policy import latest_revision
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scheduler.evidence import DecisionRecorder
from scheduler.global_scheduler import GlobalScheduler

pytestmark = pytest.mark.integration
ROOT = "/api/v1/orbit"
OTHER = uuid.UUID("00000000-0000-0000-0000-000000000001")


@dataclass
class Portal:
    app: FastAPI
    client: AsyncClient
    project: uuid.UUID
    owner: Principal


@asynccontextmanager
async def _portal(database: Database, redis_queue: RedisQueue) -> AsyncIterator[Portal]:
    name = f"orbit-{uuid.uuid4().hex[:20]}"
    settings = Settings(
        app_env="test",
        database_url=str(database.engine.url),
        redis_url="redis://unused.invalid/0",
        api_key_pepper=secrets.token_urlsafe(48),
        scheduler_mode="global",
        scheduling_policy="spread",
        legacy_anonymous_enabled=False,
    )
    pepper = settings.api_key_pepper.encode()
    async with database.session() as session, session.begin():
        user = await UserRepository.create(
            session,
            username=name,
            email=f"{name}@example.invalid",
            password_hash=await hash_password_async(secrets.token_urlsafe(32)),
        )
        project, _ = await ProjectRepository.create_with_owner(
            session,
            name=name,
            slug=name,
            owner_user_id=user.id,
        )
        issued = await ApiKeyRepository.issue(
            session,
            project_id=project.id,
            user_id=user.id,
            name=name,
            hmac_key=pepper,
            hash_key_id="v1",
            created_by_user_id=user.id,
        )
        owner = await ApiKeyRepository.authenticate(
            session,
            issued.token,
            resolve_hmac_key=lambda _: pepper,
        )
        assert owner is not None
    app = FastAPI()
    app.state.database = database
    app.state.settings = settings
    app.state.queue = redis_queue
    app.state.orbit_demo = True
    register_exception_handlers(app)
    app.include_router(orbit.router)
    async with AsyncClient(
        transport=ASGITransport(app=app),
        base_url="http://testserver",
        headers={"Authorization": f"Bearer {issued.token}"},
    ) as client:
        yield Portal(app, client, project.id, owner)


@pytest_asyncio.fixture
async def portal(database: Database, redis_queue: RedisQueue) -> AsyncIterator[Portal]:
    async with _portal(database, redis_queue) as value:
        yield value


def _change(version: int = 0, *, rollback: bool = False) -> dict[str, object]:
    data: dict[str, object] = {
        "request_id": str(uuid.uuid4()),
        "expected_version": version,
        "experiment_id": "run-42",
        "snapshot_digest": "a" * 64,
        "confirm": True,
    }
    if not rollback:
        data["policy"] = "binpack"
    return data


async def _node(database: Database, name: str, *, cards: int = 2, fake: bool = True) -> None:
    async with database.session() as session, session.begin():
        worker = await WorkerRepository.register(
            session,
            worker_id=name,
            hostname=f"{name}.private.invalid",
            concurrency=8,
            cpu_count=8,
            memory_total_mb=8192,
            docker_version=None,
            labels={"rack": "secret-rack", "sensitive-key": "private-value"},
            taints=[{"key": "hidden", "value": "internal"}],
            gpu_count=cards,
            gpu_model=None,
            gpu_memory_mb=cards * 8192,
            runtime_types=["fake" if fake else "docker"],
        )
        await session.flush()
        await WorkerRepository.replace_gpu_inventory(
            session,
            worker_id=name,
            worker_session_id=worker.worker_session_id,
            devices=[
                {
                    "uuid": f"private-device-{name}-{index}",
                    "index": index,
                    "model": "example",
                    "memory_total_mb": 8192,
                    "memory_free_mb": 4096 if index == 0 else 2048,
                    "health": "healthy",
                    "fake": fake,
                }
                for index in range(cards)
            ],
        )


async def _task(
    database: Database,
    project: uuid.UUID,
    *,
    fake: bool = True,
    typed: bool = True,
    gpu_memory_mb: int = 1024,
    order: int = 0,
    depends_on: list[uuid.UUID] | None = None,
) -> uuid.UUID:
    request = AcceleratorRequest.from_legacy_gpu(
        gpu_count=1, gpu_memory_mb=gpu_memory_mb, gpu_model=None
    )
    async with database.session() as session, session.begin():
        task = await TaskRepository.create_queued(
            session,
            project_id=project,
            runtime_type="fake" if fake else "docker",
            image="private-image",
            command=["private-command"],
            environment={"internal": "hidden"},
            gpu_count=1,
            gpu_memory_mb=gpu_memory_mb,
            cpu_limit=1,
            memory_limit_mb=256,
            accelerator_request_json=request.model_dump(mode="json") if typed else None,
            timeout_seconds=121,
            max_retries=0,
            labels={"sensitive-key": "private-value"},
            tolerations=[{"key": "hidden"}],
            network_enabled=False,
            idempotency_key=None,
            request_hash=None,
            depends_on=depends_on,
        )
        task.queue_order = order
        return task.id


def _controller(database: Database, recorder: DecisionRecorder) -> GlobalScheduler:
    return GlobalScheduler(
        database.session_factory,
        scheduler_id=f"orbit-{uuid.uuid4()}",
        lease_seconds=120,
        policy="spread",
        aging_interval_seconds=60,
        cpu_price_per_hour=0,
        memory_price_per_gb_hour=0,
        gpu_price_per_hour=0,
        batch_size=1,
        decision_recorder=recorder,
    )


async def test_export_and_shadow_match_live_placement_without_disclosing_ids(
    database: Database,
    portal: Portal,
) -> None:
    await _node(database, "private-a")
    await _node(database, "private-b", cards=4)
    await _node(database, "private-c")
    async with database.session() as session, session.begin():
        await session.execute(
            update(Worker).where(Worker.id == "private-c").values(status=WorkerStatus.OFFLINE)
        )
    first = await _task(database, portal.project, order=1, typed=False)
    second = await _task(database, portal.project, order=2)
    blocked = await _task(database, portal.project, order=3, depends_on=[first])
    other = await _task(database, OTHER, order=4)
    portal.app.state.orbit_durations = {str(first): 2.5}
    client = portal.client
    assert (await client.get(f"{ROOT}/snapshot")).status_code == 409
    result = await client.get(f"{ROOT}/snapshot/fake")
    assert result.status_code == 200
    assert result.headers["cache-control"] == "private, no-store"
    for raw in (
        first,
        second,
        blocked,
        other,
        portal.project,
        OTHER,
        "private-",
        "secret-rack",
        "sensitive-key",
        "hidden",
        "internal",
    ):
        assert str(raw) not in result.text
    body = result.json()
    digest = body.pop("digest")
    canonical = json.dumps(body, sort_keys=True, ensure_ascii=False, separators=(",", ":"))
    assert hashlib.sha256(canonical.encode()).hexdigest() == digest
    assert body["contract_version"] == "mini-ai-cloud.gpu-scheduler-lab/v3"
    assert datetime.fromisoformat(body["captured_at"]).tzinfo
    assert body["source"] == "FAKE_RUNTIME"
    assert body["policy"] == {
        "policy": "spread",
        "version": 0,
        "mode": "global",
        "aging_interval_seconds": 60,
    }
    assert [w["id"] for w in body["workers"]] == ["worker-0001", "worker-0002", "worker-0003"]
    w = body["workers"][0]
    a, b = body["tasks"]
    assert a["queue_order"] < b["queue_order"]
    assert a["project_id"] == "project-0001"
    assert a["labels"].items() <= w["labels"].items()
    assert a["tolerations"][0]["key"] == w["taints"][0]["key"]
    assert "value" not in a["tolerations"][0]
    assert a["arrival_time"] == b["arrival_time"] == 0
    assert a["queued_at"] is b["queued_at"] is None
    assert a["duration_source"] == "demo" and a["duration_seconds"] == 2.5
    assert b["duration_source"] == "estimate" and b["duration_seconds"] == 60
    assert b["timeout_seconds"] == 121
    assert body["quality"]["filtered"] == ["pending: 1"]
    proposal = _change() | {"confirm": False, "snapshot_digest": digest}
    preview = await client.post(f"{ROOT}/policy/preview", json=proposal)
    assert preview.json()["current"] == "spread" and preview.json()["candidate"] == "binpack"
    shadow = await client.post(f"{ROOT}/policy/shadow", json=proposal)
    assert shadow.json()["evidence_kind"] == "SHADOW"
    decisions = shadow.json()["decisions"]
    assert [item["task_id"] for item in decisions] == [a["id"], b["id"]]
    for item in decisions:
        assert item["current_worker"] == "worker-0002"
        assert item["candidate_worker"] == "worker-0001"
        assert item["current_gpu_device_ids"] == ["device-000004"]
        assert item["candidate_gpu_device_ids"] == ["device-000002"]
        assert item["rejected"] == {"worker-0003": "worker_not_online"}
    async with database.session() as session:
        assert not await session.scalar(select(func.count()).select_from(ResourceReservation))
        assert not await session.scalar(select(func.count()).select_from(PlacementAttempt))
        assert not await latest_revision(session, portal.project)


async def test_physical_export_filters_untyped_tasks_and_never_relabels_fake_inventory(
    database: Database,
    portal: Portal,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Synthetic database rows exercise the physical adapter without claiming hardware evidence.
    await _node(database, "physical-fixture", fake=False)
    await _task(database, portal.project, fake=False, typed=False)
    await _task(database, portal.project, fake=False, gpu_memory_mb=0)
    client = portal.client
    result = await client.get(f"{ROOT}/snapshot")
    assert result.status_code == 200
    assert result.json()["source"] == "MINI"
    assert len(result.json()["tasks"]) == 1
    assert result.json()["tasks"][0]["gpu_memory_mb"] == 0
    assert result.json()["tasks"][0]["arrival_time"] == 0
    assert datetime.fromisoformat(result.json()["tasks"][0]["queued_at"]).utcoffset() is not None
    assert any("no memory floor" in s for s in result.json()["quality"]["approximations"])
    assert result.json()["quality"]["filtered"] == ["missing_typed_accelerator: 1"]
    assert (await client.get(f"{ROOT}/snapshot/fake")).status_code == 409
    portal.app.state.orbit_demo = False
    assert (await client.get(f"{ROOT}/snapshot/fake")).status_code == 403
    with monkeypatch.context() as limited:
        limited.setattr(orbit_snapshot, "MAX_TASKS", 1)
        assert (await client.get(f"{ROOT}/snapshot")).status_code == 413
    async with database.session() as session, session.begin():
        await session.execute(
            update(GPUDevice).where(GPUDevice.device_index == 1).values(fake=True)
        )
    assert (await client.get(f"{ROOT}/snapshot")).status_code == 409


async def test_apply_and_rollback_reach_two_controllers_and_preserve_active_lease(
    database: Database,
    portal: Portal,
) -> None:
    await _node(database, "private-a")
    # A second card on B would occupy 2/6, while the first card on A occupies 1/2.
    await _node(database, "private-b", cards=6)
    recorder = DecisionRecorder()
    first = _controller(database, recorder)
    second = _controller(database, recorder)
    client = portal.client
    before = await _task(database, portal.project)
    assert (await first.run_once()).worker_id == "private-b"
    async with database.session() as session, session.begin():
        worker = await session.get(Worker, "private-b")
        assert worker is not None
        owned = await TaskRepository.take_global_assignment(
            session,
            worker_id=worker.id,
            worker_session_id=worker.worker_session_id,
            lease_seconds=120,
        )
        assert owned and owned.id == before and owned.execution_id
        for transition in (
            TaskRepository.mark_pulling,
            TaskRepository.mark_starting,
            TaskRepository.mark_running,
        ):
            await transition(
                session,
                task_id=before,
                worker_id=worker.id,
                execution_id=owned.execution_id,
                worker_session_id=worker.worker_session_id,
                lease_seconds=120,
            )
    async with database.session() as session:
        row = await session.get(Task, before)
        assert row and row.execution_id
        lease = (row.worker_id, row.execution_id, row.lease_expires_at)
    apply = _change()
    result = await client.post(f"{ROOT}/policy/apply", json=apply)
    assert result.status_code == 200 and result.json()["version"] == 1
    submitted = await _task(database, portal.project)
    assert (await second.run_once()).worker_id == "private-a"
    snapshot = (await client.get(f"{ROOT}/snapshot/fake")).json()
    assert snapshot["policy"]["version"] == 1
    assert sorted(task["status"] for task in snapshot["tasks"]) == ["assigned", "running"]
    assert sum(d["allocated"] for w in snapshot["workers"] for d in w["gpu_devices"]) == 2
    rollback = _change(1, rollback=True)
    for unrelated in ({"experiment_id": "another-run"}, {"snapshot_digest": "b" * 64}):
        refused = await client.post(f"{ROOT}/policy/rollback", json=rollback | unrelated)
        assert refused.status_code == 409
    restored = await client.post(f"{ROOT}/policy/rollback", json=rollback)
    assert restored.status_code == 200 and restored.json()["policy"] == "spread"
    assert restored.json()["version"] == 2
    replay = await client.post(f"{ROOT}/policy/apply", json=apply)
    assert replay.json() == result.json()
    assert (await client.post(f"{ROOT}/policy/rollback", json=rollback)).json() == restored.json()
    after = await _task(database, portal.project)
    assert (await first.run_once()).worker_id == "private-b"
    async with database.session() as session:
        row = await session.get(Task, before)
        assert row and (row.worker_id, row.execution_id, row.lease_expires_at) == lease
        assert row.status == TaskStatus.RUNNING
        assert await latest_revision(session, OTHER) is None
        for index, task_id in enumerate([before, submitted, after]):
            attempt = await session.scalar(
                select(PlacementAttempt).where(PlacementAttempt.task_id == task_id)
            )
            assert attempt and attempt.policy == ["spread", "binpack", "spread"][index]
            evidence = recorder.get(portal.project, task_id, attempt.id)
            assert evidence and evidence.policy_revision == index
    await database.dispose()
    state = (await client.get(f"{ROOT}/policy")).json()
    assert [item["version"] for item in state["history"]] == [2, 1]
    assert state["policy"] == "spread" and state["version"] == 2
    assert all(datetime.fromisoformat(item["created_at"]).tzinfo for item in state["history"])


async def test_competing_policy_changes_are_serialized_and_retry_safe(
    database: Database,
    portal: Portal,
) -> None:
    client = portal.client
    requests = [_change() for _ in range(8)]
    results = await asyncio.gather(
        *(client.post(f"{ROOT}/policy/apply", json=data) for data in requests)
    )
    assert sorted(r.status_code for r in results) == [200] + [409] * 7
    winner = next(i for i, r in enumerate(results) if r.status_code == 200)
    change = requests[winner]
    replayed = await asyncio.gather(
        *(client.post(f"{ROOT}/policy/apply", json=change) for _ in range(4))
    )
    assert all(r.json() == results[winner].json() for r in replayed)
    collision = change | {"snapshot_digest": "b" * 64}
    assert (await client.post(f"{ROOT}/policy/apply", json=collision)).status_code == 409
    assert (await client.post(f"{ROOT}/policy/apply", json=_change(1))).status_code == 409
    stale = change | {"confirm": False}
    for path in ("preview", "shadow"):
        assert (await client.post(f"{ROOT}/policy/{path}", json=stale)).status_code == 409
    async with database.session() as session:
        assert await session.scalar(select(func.count()).select_from(SchedulerPolicyRevision)) == 1
        audit = (await session.scalars(select(AuditEvent))).one()
        assert audit.action == "scheduler.policy.apply"
        assert (
            audit.request_id == change["request_id"] and audit.actor_user_id == portal.owner.user_id
        )


async def test_rollback_failure_is_atomic_and_the_same_request_can_retry(
    portal: Portal,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    client = portal.client
    path = f"{ROOT}/policy/rollback"
    assert (await client.post(path, json=_change(rollback=True))).status_code == 409
    assert (await client.post(f"{ROOT}/policy/apply", json=_change())).status_code == 200
    rollback = _change(1, rollback=True)
    record = AuditRepository.record

    async def fail_after_flush(session: AsyncSession, **kwargs: Any) -> None:
        await record(session, **kwargs)
        raise SQLAlchemyError("injected transaction failure")

    with monkeypatch.context() as failure:
        failure.setattr(AuditRepository, "record", fail_after_flush)
        result = await client.post(path, json=rollback)
        assert result.status_code == 503
        assert "injected" not in result.text
    state = (await client.get(f"{ROOT}/policy")).json()
    assert state["version"] == 1 and len(state["history"]) == 1
    assert (await client.post(path, json=rollback)).json()["version"] == 2


async def test_permission_mode_and_owner_recheck_at_write(
    portal: Portal,
    database: Database,
) -> None:
    client, app = portal.client, portal.app
    endpoint = f"{ROOT}/policy/apply"
    settings = app.state.settings
    for update_fields in ({"scheduler_mode": "pull"}, {"app_env": "production"}):
        app.state.settings = settings.model_copy(update=update_fields)
        assert not (await client.get(f"{ROOT}/policy")).json()["writable"]
        assert (await client.post(endpoint, json=_change())).status_code == 403
    app.state.settings = settings
    assert (await client.post(endpoint, json=_change() | {"confirm": 1})).status_code == 422
    assert (await client.post(endpoint, json=_change() | {"policy": "fit"})).status_code == 422
    async with database.session() as session, session.begin():
        await session.execute(
            update(ProjectMembership)
            .where(ProjectMembership.project_id == portal.project)
            .values(role=ProjectRole.ADMIN)
        )
    assert (await client.get(f"{ROOT}/policy")).json()["writable"] is False
    assert (await client.post(endpoint, json=_change())).status_code == 403
    # Even when authentication just preceded a demotion, the database guard must reject the write.
    app.dependency_overrides[get_principal] = lambda: portal.owner
    assert (await client.post(endpoint, json=_change())).status_code == 403
    async with database.session() as session, session.begin():
        await session.execute(
            update(ProjectMembership)
            .where(ProjectMembership.project_id == portal.project)
            .values(role=ProjectRole.OWNER)
        )
        assert portal.owner.api_key_id
        await ApiKeyRepository.revoke(session, portal.owner.api_key_id)
    assert (await client.post(endpoint, json=_change())).status_code == 403
    app.dependency_overrides.clear()
    assert (await client.get(f"{ROOT}/policy")).status_code == 401
    client.headers.clear()
    app.state.settings = settings.model_copy(update={"legacy_anonymous_enabled": True})
    assert (await client.get(f"{ROOT}/snapshot")).status_code == 403
    async with database.session() as session:
        assert await latest_revision(session, portal.project) is None


async def test_sqlite_view_does_not_mix_placements_even_when_a_writer_commits(
    database: Database,
    portal: Portal,
) -> None:
    # WAL permits the writer to commit while the reader holds its old snapshot.
    async with database.engine.connect() as connection:
        mode = await connection.exec_driver_sql("PRAGMA journal_mode=WAL")
        assert mode.scalar_one() == "wal"
    await _node(database, "single")
    await _task(database, portal.project)
    async with database.session() as reader, reader.begin():
        await begin_read_view(reader)
        worker = await reader.scalar(select(Worker.reserved_gpus))
        assert worker == 0
        assert (await _controller(database, DecisionRecorder()).run_once()).placed
        view = await orbit_snapshot.read_project_view(reader, portal.project, fake=True)
        assert view.tasks[0].status == TaskStatus.QUEUED
        assert not any(card.allocated for card in view.devices["single"])
        assert view.workers[0].reserved_gpus == 0
    latest = (await portal.client.get(f"{ROOT}/snapshot/fake")).json()
    assert latest["tasks"][0]["status"] == "assigned"
    assert sum(card["allocated"] for card in latest["workers"][0]["gpu_devices"]) == 1
    assert latest["workers"][0]["reserved_cpu_millicores"] == 1000


async def test_project_policy_does_not_override_another_projects_default(
    database: Database,
    portal: Portal,
    redis_queue: RedisQueue,
) -> None:
    await _node(database, "private-a")
    await _node(database, "private-b", cards=4)
    change = _change()
    client = portal.client
    assert (await client.post(f"{ROOT}/policy/apply", json=change)).status_code == 200
    async with _portal(database, redis_queue) as other:
        state = (await other.client.get(f"{ROOT}/policy")).json()
        assert state["version"] == 0 and state["policy"] == "spread"
        assert state["history"] == []
        await _task(database, other.project)
        assert (await _controller(database, DecisionRecorder()).run_once()).worker_id == "private-b"
        ours = (await client.get(f"{ROOT}/snapshot/fake")).json()
        assert ours["tasks"] == [] and ours["quality"]["filtered"] == []
        assert sum(d["allocated"] for w in ours["workers"] for d in w["gpu_devices"]) == 1
        assert (await other.client.post(f"{ROOT}/policy/apply", json=change)).status_code == 200


async def test_unreadable_revision_never_silently_uses_the_default(
    database: Database,
    portal: Portal,
) -> None:
    await _node(database, "private-a")
    await _node(database, "private-b", cards=4)
    assert (await portal.client.post(f"{ROOT}/policy/apply", json=_change())).status_code == 200
    task_id = await _task(database, portal.project)
    controller = _controller(database, DecisionRecorder())

    def unavailable(conn: object, cursor: object, statement: str, *args: object) -> None:
        if "scheduler_policy_revisions" in statement:
            raise SQLAlchemyError("unavailable revision store")

    event.listen(database.engine.sync_engine, "before_cursor_execute", unavailable)
    try:
        assert (await portal.client.get(f"{ROOT}/policy")).status_code == 503
        with pytest.raises(SQLAlchemyError, match="unavailable revision store"):
            await controller.run_once()
    finally:
        event.remove(database.engine.sync_engine, "before_cursor_execute", unavailable)
    async with database.session() as session:
        task = await session.get(Task, task_id)
        assert task and task.status == TaskStatus.QUEUED and task.execution_id is None
        assert not await session.scalar(select(func.count()).select_from(ResourceReservation))
    assert (await controller.run_once()).worker_id == "private-a"


@pytest.mark.live
async def test_postgres_repeatable_read_and_two_distinct_writers(
    live_database: Database,
    redis_queue: RedisQueue,
) -> None:
    # The live fixture requires the repository's disposable PostgreSQL/Redis harness.
    async with _portal(live_database, redis_queue) as portal:
        async with live_database.session() as session, session.begin():
            await begin_read_view(session)
            assert await session.scalar(text("SHOW transaction_read_only")) == "on"
            assert await session.scalar(text("SHOW transaction_isolation")) == "repeatable read"
            assert await latest_revision(session, portal.project) is None
            results = await asyncio.gather(
                *(portal.client.post(f"{ROOT}/policy/apply", json=_change()) for _ in range(2))
            )
            assert sorted(item.status_code for item in results) == [200, 409]
            assert await latest_revision(session, portal.project) is None
        async with live_database.session() as session:
            latest = await latest_revision(session, portal.project)
            assert latest and latest.version == 1 and latest.policy == "binpack"
