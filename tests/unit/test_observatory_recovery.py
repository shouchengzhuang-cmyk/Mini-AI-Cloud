"""Independent, in-memory lease and orphan recovery drills through Mini's real repositories."""

import asyncio
import uuid
from collections.abc import AsyncIterator
from datetime import timedelta

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient
from sqlalchemy import update

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.observatory_recovery import install_recovery
from api.services.reaper import Reaper
from core.database import Database
from core.enums import ProjectRole, TaskStatus
from core.rbac import Principal, PrincipalKind
from models import Base
from models.identity import Project
from models.outbox import OutboxEvent
from models.task import Task
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scheduler.global_scheduler import GlobalScheduler
from scripts.observatory_demo import DemoSettings, demo
from scripts.observatory_lease import expire_demo_lease

PROJECT = uuid.UUID(int=1)
OTHER = uuid.UUID(int=2)


@pytest.fixture
async def db() -> AsyncIterator[Database]:
    database = Database("sqlite+aiosqlite:///:memory:")
    try:
        async with database.engine.begin() as conn:
            await conn.run_sync(Base.metadata.create_all)
        async with database.session() as session, session.begin():
            for i, project in enumerate((PROJECT, OTHER)):
                session.add(Project(id=project, name=f"Project {i}", slug=f"project-{i}"))
            await session.flush()
            for name in ("alpha", "beta"):
                await WorkerRepository.register(
                    session,
                    worker_id=name,
                    hostname=name,
                    concurrency=4,
                    cpu_count=4,
                    memory_total_mb=4096,
                    docker_version="test",
                    labels={},
                    gpu_count=0,
                    gpu_model=None,
                    gpu_memory_mb=0,
                )
        yield database
    finally:
        await database.dispose()


def _client(
    db: Database, *, project: uuid.UUID = PROJECT, role: ProjectRole = ProjectRole.ADMIN
) -> AsyncClient:
    app = FastAPI()
    register_exception_handlers(app)
    install_recovery(app)
    app.state.database = db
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


async def _submit(db: Database) -> uuid.UUID:
    async with db.session() as session, session.begin():
        task = await TaskRepository.create_queued(
            session,
            image="python:3.12-slim",
            command=["echo", "private-arg"],
            environment={"A": "private-env"},
            timeout_seconds=30,
            max_retries=0,
            cpu_limit=1.0,
            memory_limit_mb=256,
            labels={},
            network_enabled=False,
            gpu_count=0,
            idempotency_key=None,
            request_hash=None,
            project_id=PROJECT,
        )
        return task.id


async def _run(db: Database, task_id: uuid.UUID) -> tuple[str, uuid.UUID]:
    scheduler = GlobalScheduler(
        db.session_factory,
        scheduler_id="recovery-test",
        lease_seconds=30,
        policy="binpack",
        aging_interval_seconds=60,
        cpu_price_per_hour=0,
        memory_price_per_gb_hour=0,
        gpu_price_per_hour=0,
    )
    await scheduler.run_once()
    async with db.session() as session, session.begin():
        task = await session.get(Task, task_id)
        assert task and task.execution_id and task.worker_id
        worker = await session.get(Worker, task.worker_id)
        assert worker is not None
        assert (
            await TaskRepository.take_global_assignment(
                session,
                worker_id=worker.id,
                worker_session_id=worker.worker_session_id,
                lease_seconds=30,
            )
            is task
        )
        for step in (
            TaskRepository.mark_pulling,
            TaskRepository.mark_starting,
            TaskRepository.mark_running,
        ):
            await step(
                session,
                task_id=task_id,
                worker_id=worker.id,
                execution_id=task.execution_id,
                lease_seconds=30,
            )
        return worker.id, task.execution_id


async def _finish(db: Database, task_id: uuid.UUID, worker: str, execution: uuid.UUID) -> bool:
    async with db.session() as session, session.begin():
        result = await TaskRepository.finish_execution(
            session,
            task_id=task_id,
            worker_id=worker,
            execution_id=execution,
            target=TaskStatus.SUCCEEDED,
            exit_code=0,
            error_message=None,
            retry_max_backoff_seconds=60,
            cpu_price_per_hour=0,
            gpu_price_per_hour=0,
        )
        return result.accepted


@pytest.mark.parametrize("orphan", [False, True])
async def test_real_reaper_and_stale_writer_fencing(db: Database, orphan: bool) -> None:
    task_id = await _submit(db)
    path = f"/api/v1/observatory/tasks/{task_id}/recovery"
    first, old = await _run(db, task_id)
    async with _client(db) as client:
        assert (await client.get(path)).json()["lease_state"] == "active"
        async with db.session() as session, session.begin():
            now = await database_utcnow(session)
            await session.execute(
                update(Task)
                .where(Task.id == task_id)
                .values(lease_expires_at=now - timedelta(seconds=1))
            )
            if orphan:
                await session.execute(
                    update(Worker)
                    .where(Worker.id == first)
                    .values(last_heartbeat_at=now - timedelta(minutes=5))
                )
        expired = (await client.get(path)).json()
        assert expired["lease_state"] == "expired"
        assert expired["attempts"][0]["fence"] == "current"
        reaper = Reaper(db, DemoSettings(recovery_cleanup_grace_seconds=0))
        assert await reaper.run_once() == (int(orphan), 1, 1)
        second, new = await _run(db, task_id)
        assert (second != first) == orphan
        assert new != old
        async with db.session() as session, session.begin():
            assert not await TaskRepository.renew_lease(
                session, task_id=task_id, worker_id=first, execution_id=old, lease_seconds=30
            )
        assert not await _finish(db, task_id, first, old)
        assert (await client.get(path)).json()["current_execution_id"] == str(new)
        assert await _finish(db, task_id, second, new)
        result = await client.get(path)
        assert result.headers["cache-control"] == "private, no-store"
        data = result.json()
        assert data["lease_state"] == "none" and data["current_execution_id"] is None
        assert data["recovery_count"] == 1 and data["retry_count"] == 0
        assert [a["attempt"] for a in data["attempts"]] == [1, 2]
        lost, ok = data["attempts"]
        assert lost["lease_expired"] and lost["fence"] == "lease_revoked"
        assert lost["error_code"] == ("WORKER_LOST" if orphan else "LEASE_EXPIRED")
        assert lost["release_reason"] == "execution_lease_expired"
        assert ok["status"] == "succeeded" and ok["released_at"] and lost["released_at"]
        assert [
            e["status"]
            for e in data["events"]
            if e["status"] in {"running", "failed", "retrying", "succeeded"}
        ] == ["running", "failed", "retrying", "running", "succeeded"]
        assert {e["event_type"] for e in data["outbox"]} >= {
            "task.ready",
            "task.assigned",
            "task.terminal",
        }
        assert not data["truncated"] and data["gaps"]
        limited = (await client.get(path + "?limit=1")).json()
        assert limited["truncated"] and limited["attempts"] == [ok]
        assert limited["events"] == data["events"][-1:]


async def test_scope_redaction_and_drill_guard(db: Database) -> None:
    task_id = await _submit(db)
    path = f"/api/v1/observatory/tasks/{task_id}/recovery"
    async with db.session() as session, session.begin():
        await session.execute(
            update(OutboxEvent)
            .where(OutboxEvent.aggregate_id == task_id)
            .values(last_error="private-error", payload={"body": "private-body"})
        )
    async with _client(db) as client:
        result = await client.get(path)
        assert result.status_code == 200
        assert "private-" not in result.text and result.json()["outbox"]
        assert result.json()["attempts"] == []
        for limit in [0, 513]:
            assert (await client.get(f"{path}?limit={limit}")).status_code == 422
    async with _client(db, project=OTHER) as client:
        assert (await client.get(path)).status_code == 404
    for role in [ProjectRole.MEMBER, ProjectRole.VIEWER]:
        async with _client(db, role=role) as client:
            assert (await client.get(path)).status_code == 403
    with pytest.raises(RuntimeError, match="isolated"):
        await expire_demo_lease(
            db, DemoSettings(), project_id=PROJECT, task_id=task_id, execution_id=uuid.uuid4()
        )


async def test_demo_lease_once_with_concurrent_neighbor(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "0")
    origin = "http://127.0.0.1:8898"
    async with (
        demo(8898, delay=1) as gate,
        AsyncClient(
            base_url=origin,
            transport=ASGITransport(app=gate),
            headers={"Origin": origin},
        ) as client,
    ):
        # Mount only the API under test. The portal normally also requires a built web manifest.
        assert isinstance(gate.app, FastAPI)
        install_recovery(gate.app)
        session = await client.post("/observatory-demo/session")
        client.headers["X-API-Key"] = session.json()["api_key"]
        paths = []
        for scenario in ["lease", "single"]:
            response = await client.post("/observatory-demo/submit", json={"scenario": scenario})
            assert response.status_code == 200
            task_id = response.json()["task_ids"][0]
            paths.append(f"/api/v1/observatory/tasks/{task_id}/recovery")
        async with asyncio.timeout(24):
            while True:
                responses = [await client.get(path) for path in paths]
                assert all(r.status_code == 200 for r in responses)
                lease, neighbor = [r.json() for r in responses]
                if lease["status"] == neighbor["status"] == "succeeded":
                    break
                await asyncio.sleep(0.2)
        assert lease["recovery_count"] == 1 and lease["retry_count"] == 0
        assert neighbor["recovery_count"] == 0 and len(neighbor["attempts"]) == 1
        first, last = lease["attempts"]
        assert first["fence"] == "lease_revoked" and first["error_code"] == "LEASE_EXPIRED"
        assert first["execution_id"] != last["execution_id"]
        assert neighbor["demo_check"] is None
        check = lease["demo_check"]
        assert check["execution_id"] == first["execution_id"]
        assert check["renewal_accepted"] is False and check["completion_accepted"] is False
        assert all(
            a["gpu_count"] == 1 and a["released_at"] for a in [first, last, *neighbor["attempts"]]
        )
        assert any(e["processed_at"] for e in lease["outbox"])
