"""Run isolated Mini scheduling, Fake Runtime and optional real local CPU inference."""

import argparse
import asyncio
import os
import re
import secrets
import tempfile
import uuid
from collections import deque
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from dataclasses import replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Annotated, Literal, cast

import aiosqlite
import httpx
import uvicorn
from fakeredis import FakeServer
from fakeredis.aioredis import FakeRedis
from fastapi import Depends, FastAPI, HTTPException, Response
from pydantic import BaseModel, ConfigDict
from pydantic_settings import BaseSettings, PydanticBaseSettingsSource
from redis.asyncio import Redis
from sqlalchemy.ext.asyncio import async_sessionmaker, create_async_engine
from sqlalchemy.pool import AsyncAdaptedQueuePool
from starlette.datastructures import Headers
from starlette.types import ASGIApp, Receive, Scope, Send

from api.dependencies import get_principal, require_api_permission
from api.main import create_app
from api.observatory_recovery import LeaseCheck
from api.schemas.tasks import TaskCreate
from api.services.tasks import TaskService
from core.config import Settings
from core.database import Database
from core.enums import RuntimeType
from core.rbac import Permission, Principal
from core.redis import RedisQueue
from models import Base
from repositories.identity import ApiKeyRepository
from scheduler.evidence import DecisionRecorder
from scripts.observatory_cpu import CHAT, CpuRuntime, cpu_metadata, cpu_runtime, project_identity
from scripts.observatory_cpu_setup import DEFAULT_DIR
from scripts.observatory_lease import expire_demo_lease
from scripts.observatory_probe import probe_runtime
from worker.fake_runtime import FakeComputeRuntime
from worker.main import WorkerService
from worker.runtime import ExecutionSpec, RuntimeHandle
from worker.runtime_registry import RuntimeRegistry

HOST = "127.0.0.1"
DEFAULT_DIST = Path(__file__).resolve().parents[2] / "Convergence/web/observatory/dist"
DIGEST = "sha256:" + "a" * 64
SESSION_LIFETIME = timedelta(minutes=20)


class DemoSettings(Settings):
    @classmethod
    def settings_customise_sources(
        cls,
        settings_cls: type[BaseSettings],
        init_settings: PydanticBaseSettingsSource,
        env_settings: PydanticBaseSettingsSource,
        dotenv_settings: PydanticBaseSettingsSource,
        file_secret_settings: PydanticBaseSettingsSource,
    ) -> tuple[PydanticBaseSettingsSource, ...]:
        # Do not inherit control-plane endpoints or runtime providers from this machine.
        return (init_settings,)


class MemoryDatabase(Database):
    def __init__(self, url: str) -> None:
        # SQLite's default StaticPool interleaves independent sessions on one connection.
        # Queueing all borrowers preserves transaction boundaries and a private memory DB.
        self.engine = create_async_engine(
            url,
            poolclass=AsyncAdaptedQueuePool,
            pool_size=1,
            max_overflow=0,
            hide_parameters=True,
        )
        self.session_factory = async_sessionmaker(self.engine, expire_on_commit=False)


class DemoRuntime(FakeComputeRuntime):
    def __init__(self, delay: float, db: Database, settings: Settings, project: uuid.UUID) -> None:
        self.db, self.settings, self.project = db, settings, project
        super().__init__(delay_seconds=delay)
        self.checks: dict[tuple[uuid.UUID, uuid.UUID], LeaseCheck] = {}
        self.failed_once: set[uuid.UUID] = set()

    async def prepare(self, spec: ExecutionSpec) -> RuntimeHandle:
        handle = await super().prepare(spec)
        return replace(handle, native=(spec.command[-1], spec.task_id, spec.execution_id))

    async def wait(self, handle: RuntimeHandle) -> int:
        kind, task_id, execution_id = cast(tuple[str, uuid.UUID, uuid.UUID], handle.native)
        if kind == "lease":
            await asyncio.sleep(min(2, self.delay_seconds))
            await expire_demo_lease(
                self.db,
                self.settings,
                project_id=self.project,
                task_id=task_id,
                execution_id=execution_id,
                checks=self.checks,
            )
        if kind == "long":
            await asyncio.sleep(self.delay_seconds * 3)
        status = await super().wait(handle)
        if kind == "retry" and not status and task_id not in self.failed_once:
            self.failed_once.add(task_id)
            return 1
        self.failed_once.discard(task_id)
        return status


class Submission(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scenario: Literal["single", "batch", "retry", "lease"]


class DemoGate:
    """Allow only portal reads and the controlled demo mutations on this exact origin."""

    reads = re.compile(
        r"/(?:observatory-demo/cpu|livez|readyz|health|observatory(?:/.*)?|api/v1/(?:"
        r"auth/whoami|projects/current|projects/[0-9a-f-]+/quota|"
        r"tasks(?:/[0-9a-f-]+(?:/timeline|/scheduling|/logs)?)?|workers|"
        r"services(?:/[0-9a-f-]+/replicas)?|observatory/(?:workers/[\w.-]+/devices|"
        r"tasks/[0-9a-f-]+/(?:decisions|recovery)|gateway/traces)))"
    )
    writes = re.compile(
        r"/(?:observatory-demo/(?:session|submit|logout|probe|cpu)|api/v1/tasks/[0-9a-f-]+/cancel)"
    )

    def __init__(self, app: ASGIApp, port: int, cpu: CpuRuntime | None = None) -> None:
        self.cpu = cpu
        self.app = app
        self.host = f"{HOST}:{port}"

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] == "websocket":
            await send({"type": "websocket.close", "code": 4403})
            return
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return
        headers = Headers(scope=scope)
        origin = headers.getlist("origin")
        path = scope["path"]
        valid_origin = origin == [f"http://{self.host}"]
        if (
            headers.getlist("host") != [self.host]
            or not scope.get("client")
            or scope["client"][0] != HOST
            or (origin and not valid_origin)
            or not (
                (scope["method"] == "GET" and self.reads.fullmatch(path))
                or (
                    scope["method"] == "POST"
                    and valid_origin
                    and (
                        self.writes.fullmatch(path)
                        or (
                            path == CHAT and self.cpu is not None and self.cpu.directory is not None
                        )
                    )
                )
            )
        ):
            await Response(status_code=403)(scope, receive, send)
            return
        if path == CHAT and self.cpu is not None:
            await self.cpu.chat(self.app, scope, receive, send)
            return
        await self.app(scope, receive, send)


async def connect_queue(queue: RedisQueue, server: FakeServer) -> None:
    await queue.client.aclose()
    queue.client = cast(Redis, FakeRedis(server=server, decode_responses=True))


async def bootstrap(app: FastAPI, settings: Settings) -> tuple[uuid.UUID, uuid.UUID]:
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        response = await client.post(
            "/api/v1/bootstrap",
            headers={"X-Bootstrap-Token": settings.bootstrap_token},
            json={
                "user": {
                    "username": "lab-owner",
                    "email": "lab@example.invalid",
                    "password": secrets.token_urlsafe(32),
                },
                "project": {"name": "Observatory · Fake Runtime", "slug": "observatory-demo"},
            },
        )
        response.raise_for_status()
        project = response.json()
        pid = project["project"]["id"]
        client.headers["X-API-Key"] = project["api_key"]["api_key"]
        rule = {
            "action": "allow",
            "registry": "docker.io",
            "repository_glob": "library/python",
            "digest": DIGEST,
        }
        response = await client.put(f"/api/v1/projects/{pid}/image-policy", json={"rules": [rule]})
        response.raise_for_status()
        response = await client.delete(
            f"/api/v1/projects/{pid}/api-keys/{project['api_key']['id']}"
        )
        response.raise_for_status()
        settings.bootstrap_enabled = False
        settings.bootstrap_token = ""
        return uuid.UUID(pid), uuid.UUID(project["user"]["id"])


def install_routes(
    app: FastAPI, settings: Settings, db: Database, project: uuid.UUID, user: uuid.UUID
) -> None:
    if (
        not isinstance(settings, DemoSettings)
        or not isinstance(db, MemoryDatabase)
        or app.state.database is not db
        or settings.app_env != "test"
    ):
        raise RuntimeError("Demo routes require an isolated in-memory test application")
    recent: deque[uuid.UUID] = deque()

    @app.post("/observatory-demo/session")
    async def issue(response: Response) -> dict[str, str]:
        expiry = datetime.now(UTC) + SESSION_LIFETIME
        async with db.session() as session, session.begin():
            issued = await ApiKeyRepository.issue(
                session,
                project_id=project,
                user_id=user,
                name="isolated-demo",
                hmac_key=settings.api_key_pepper.encode(),
                hash_key_id="v1",
                created_by_user_id=user,
                expires_at=expiry,
            )
            if len(recent) >= 8:
                await ApiKeyRepository.revoke(session, recent.popleft())
            recent.append(issued.api_key.id)
        response.headers["Cache-Control"] = "no-store"
        return {"api_key": issued.token, "expires_at": expiry.isoformat(), "execution_mode": "fake"}

    @app.post("/observatory-demo/logout")
    async def logout(principal: Annotated[Principal, Depends(get_principal)]) -> Response:
        if principal.api_key_id is None:
            raise HTTPException(403)
        async with db.session() as session, session.begin():
            await ApiKeyRepository.revoke(session, principal.api_key_id)
            if principal.api_key_id in recent:
                recent.remove(principal.api_key_id)
        return Response(status_code=204)

    @app.post("/observatory-demo/submit")
    async def submit(
        payload: Submission,
        principal: Annotated[Principal, Depends(require_api_permission(Permission.TASK_CREATE))],
    ) -> dict[str, list[str]]:
        tasks = []
        jobs = ["long", "long", "short"] if payload.scenario == "batch" else [payload.scenario]
        for name in jobs:
            task = await TaskService(db, settings).create(
                TaskCreate(
                    runtime_type=RuntimeType.FAKE,
                    image=f"python@{DIGEST}",
                    command=["observatory", name],
                    gpu_count=4 if name in {"short", "long"} else 1,
                    # SQLite timestamps are second-granularity. Break the batch tie explicitly.
                    priority=60 if name == "long" else 50,
                    max_retries=int(name == "retry"),
                ),
                idempotency_key=None,
                principal=principal,
            )
            tasks.append(str(task.task.id))
        return {"task_ids": tasks}


@asynccontextmanager
async def demo(
    port: int, *, delay: float = 5, cpu_dir: Path | None = None
) -> AsyncIterator[DemoGate]:
    # A cancelled SQL query can invalidate the pooled connection. Keep the database alive.
    uri = f"file:obs-{uuid.uuid4().hex}?mode=memory&cache=shared"
    async with aiosqlite.connect(uri, uri=True):
        async with running_demo(port, delay, uri, cpu_dir) as gate:
            yield gate


@asynccontextmanager
async def running_demo(
    port: int, delay: float, uri: str, cpu_dir: Path | None = None
) -> AsyncIterator[DemoGate]:
    with tempfile.TemporaryDirectory(prefix="mini-observatory-") as directory:
        settings = DemoSettings(
            app_env="test",
            database_url=f"sqlite+aiosqlite:///{uri}&uri=true",
            redis_url="redis://unused.invalid/0",
            bootstrap_token=secrets.token_urlsafe(32),
            worker_auth_token=secrets.token_urlsafe(32),
            api_key_pepper=secrets.token_urlsafe(32),
            legacy_anonymous_enabled=False,
            log_level="ERROR",
            scheduler_mode="global",
            worker_runtime_types="fake",
            worker_concurrency=4,
            worker_labels={"runtime": "fake", "region": "demo"},
            fake_gpu_count=4,
            accelerator_inventory_providers="fake",
            scheduler_poll_interval=0.15,
            reaper_interval=0.5,
            service_reconcile_interval=0.4,
            service_health_interval=1,
            service_proxy_timeout=float(os.getenv("MINI_DEMO_INFERENCE_TIMEOUT", "120")),
            heartbeat_interval=1,
            lease_renew_interval=1,
            worker_shutdown_timeout=0.5,
            docker_stop_timeout=1,
            artifact_local_root=str(Path(directory) / "artifacts"),
            artifact_workspace_root=str(Path(directory) / "workspaces"),
        )
        db = MemoryDatabase(settings.database_url)
        async with db.engine.begin() as conn:
            metadata = cpu_metadata() if cpu_dir is not None else Base.metadata
            await conn.run_sync(metadata.create_all)
        redis = FakeServer()
        queue = RedisQueue(settings.redis_url, log_stream_maxlen=1000)
        await connect_queue(queue, redis)
        app = create_app(
            settings=settings,
            database=db,
            queue=queue,
            start_control_plane=True,
            decision_recorder=DecisionRecorder(directory=Path(directory)),
            enable_fake_serving=False,
        )
        async with app.router.lifespan_context(app):
            with project_identity(db, cpu_dir):
                project, user = await bootstrap(app, settings)
            install_routes(app, settings, db, project, user)
            simulator = DemoRuntime(delay, db, settings, project)
            app.state.demo_lease_checks = simulator.checks
            runtime = RuntimeRegistry({"fake": simulator})
            workers = []
            for i in range(2):
                name = f"demo-node-{i + 1}"
                worker = WorkerService(settings.model_copy(update={"worker_id": name}))
                worker.capabilities = replace(
                    worker.capabilities, hostname=name, cpu_count=16, memory_total_mb=65536
                )
                worker.database.session_factory = db.session_factory
                await connect_queue(worker.queue, redis)
                worker.runtime = worker.executor.runtime = runtime
                workers.append(worker)
            async with (
                probe_runtime(app, db),
                cpu_runtime(app, db, project, cpu_dir) as cpu,
                asyncio.TaskGroup() as group,
            ):
                for worker in workers:
                    group.create_task(worker.run())
                try:
                    yield DemoGate(app, port, cpu)
                finally:
                    for worker in workers:
                        worker.request_stop()


async def initial_batch(application: DemoGate) -> None:
    origin = f"http://{application.host}"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=application), base_url=origin, headers={"Origin": origin}
    ) as client:
        session = await client.post("/observatory-demo/session")
        session.raise_for_status()
        client.headers["X-API-Key"] = session.json()["api_key"]
        try:
            async with asyncio.timeout(15):
                while True:
                    response = await client.get("/api/v1/workers")
                    response.raise_for_status()
                    if sum(w["id"].startswith("demo-node-") for w in response.json()["items"]) >= 2:
                        break
                    await asyncio.sleep(0.05)
            response = await client.post("/observatory-demo/submit", json={"scenario": "batch"})
            response.raise_for_status()
        finally:
            response = await client.post("/observatory-demo/logout")
            response.raise_for_status()


async def serve(port: int, stop_file: Path | None, cpu_dir: Path | None = None) -> None:
    if stop_file is not None and await asyncio.to_thread(stop_file.exists):
        raise SystemExit("Choose an unused stop marker path")
    os.environ["MINI_OBSERVATORY_ENABLED"] = "1"
    os.environ["MINI_OBSERVATORY_DEMO"] = "1"

    os.environ.setdefault("MINI_OBSERVATORY_DIST", str(DEFAULT_DIST))
    # A demo must never inherit an external trace database from the shell.
    os.environ.pop("MINI_OBSERVATORY_TRACE_URL", None)
    if cpu_dir is not None:
        cpu_dir = await asyncio.to_thread(cpu_dir.resolve)
        await asyncio.to_thread(cpu_dir.mkdir, parents=True, exist_ok=True)
        os.environ["MINI_OBSERVATORY_TRACE_URL"] = (
            "sqlite+aiosqlite:///" + (cpu_dir / "traces.db").as_posix()
        )
    async with demo(port, cpu_dir=cpu_dir) as application:
        await initial_batch(application)
        server = uvicorn.Server(
            uvicorn.Config(
                application,
                host=HOST,
                port=port,
                proxy_headers=False,
                access_log=False,
                # Bound incomplete HTTP bodies before worker and control-plane teardown.
                timeout_graceful_shutdown=5,
                log_level="warning",
                lifespan="off",
                ws="none",
            )
        )

        async def monitor() -> None:
            while not server.should_exit:
                if stop_file is not None and await asyncio.to_thread(stop_file.exists):
                    server.should_exit = True
                await asyncio.sleep(0.25)

        watcher = asyncio.create_task(monitor())
        try:
            print(f"Observatory demo: http://{HOST}:{port}/observatory/", flush=True)
            await server.serve()
        finally:
            server.should_exit = True
            await watcher


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--port", type=int, default=8891)
    parser.add_argument("--stop-file", type=Path)
    parser.add_argument("--cpu", action="store_true")
    parser.add_argument("--cpu-dir", type=Path, default=DEFAULT_DIR)
    args = parser.parse_args()
    if args.cpu:
        from scripts.observatory_job import protect_demo_children

        protect_demo_children()
    asyncio.run(serve(args.port, args.stop_file, args.cpu_dir if args.cpu else None))
