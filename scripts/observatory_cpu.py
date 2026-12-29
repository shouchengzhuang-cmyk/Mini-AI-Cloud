"""Opt-in CPU inference for the isolated, loopback-only Observatory demo."""

import asyncio
import json
import os
import secrets
import socket
import uuid
from collections.abc import AsyncIterator, Iterator
from contextlib import asynccontextmanager, contextmanager
from dataclasses import dataclass
from datetime import timedelta
from pathlib import Path
from typing import Annotated, Literal

import httpx
from fastapi import Depends, FastAPI, HTTPException, Response
from pydantic import BaseModel, ConfigDict, Field, StrictBool, StrictInt, ValidationError
from sqlalchemy import CheckConstraint, Connection, MetaData, event, text
from starlette.types import ASGIApp, Message, Receive, Scope, Send

from api.dependencies import require_api_permission
from core.database import Database
from core.enums import RuntimeType, WorkerStatus
from core.rbac import Permission, Principal
from models import Base
from models.identity import Project
from models.service import ReplicaHealth, ReplicaStatus, ServingRuntime
from repositories.clock import database_utcnow
from repositories.services import ServiceRepository
from repositories.workers import WorkerRepository
from scripts.observatory_cpu_setup import MODEL, REVISION, validate_install

WORKER = "demo-llama-cpu"
PUBLIC_MODEL = "observatory-cpu"
LABEL = "Qwen2.5-0.5B-Instruct Q4_K_M"
CHAT = "/v1/chat/completions"
THREADS = 4
TOKENS = 128


def cpu_metadata() -> MetaData:
    """Only the private SQLite sandbox admits llama.cpp, never a deployed database."""
    metadata = MetaData()
    for table in Base.metadata.tables.values():
        copy = table.to_metadata(metadata)
        for constraint in copy.constraints:
            if (
                isinstance(constraint, CheckConstraint)
                and str(constraint.sqltext) == "runtime IN ('vllm','fake')"
                and table.name in {"model_services", "service_replicas"}
            ):
                constraint.sqltext = text("runtime IN ('vllm','fake','llama.cpp')")
    return metadata


@contextmanager
def project_identity(db: Database, directory: Path | None) -> Iterator[None]:
    """Reuse the demo project ID without persisting API keys, users or tasks."""
    if directory is None:
        yield
        return
    path = directory / "project-id"
    try:
        with path.open("x", encoding="ascii") as f:
            f.write(str(uuid.uuid4()))
    except FileExistsError:
        pass
    ident = uuid.UUID(path.read_text(encoding="ascii").strip())

    def assign(_mapper: object, connection: Connection, project: Project) -> None:
        if connection.engine is db.engine.sync_engine and project.slug == "observatory-demo":
            project.id = ident
            project.name = "Observatory · Fake Runtime + Real CPU"

    event.listen(Project, "before_insert", assign)
    try:
        yield
    finally:
        event.remove(Project, "before_insert", assign)


class UserMessage(BaseModel):
    model_config = ConfigDict(extra="forbid", str_strip_whitespace=True)
    role: Literal["user"]
    content: str = Field(min_length=1, max_length=300)


class Chat(BaseModel):
    model_config = ConfigDict(extra="forbid")
    model: Literal["observatory-cpu"]
    messages: list[UserMessage] = Field(min_length=1, max_length=1)
    stream: StrictBool = False
    max_tokens: StrictInt = Field(default=64, ge=1, le=TOKENS)


class Action(BaseModel):
    model_config = ConfigDict(extra="forbid")
    action: Literal["start", "stop", "restart"]


@dataclass(frozen=True)
class Claim:
    replica_id: uuid.UUID
    generation: int
    execution_id: uuid.UUID
    worker_id: str
    worker_session_id: uuid.UUID


class CpuRuntime:
    def __init__(
        self, db: Database, project: uuid.UUID, directory: Path | None, client: httpx.AsyncClient
    ):
        self.db = db
        self.project = project
        self.directory = directory
        self.client = client
        self.service_id: uuid.UUID | None = None
        self.claim: Claim | None = None
        self.process: asyncio.subprocess.Process | None = None
        self.endpoint = ""
        self._key = ""
        self.state = "disabled" if directory is None else "stopped"
        self.lock = asyncio.Lock()
        self.busy = False

    def status(self) -> dict[str, object]:
        return {
            "enabled": self.directory is not None,
            "state": self.state,
            "model": PUBLIC_MODEL,
            "engine": "llama.cpp b13792",
            "label": LABEL,
            "max_tokens": TOKENS,
        }

    async def authorize_upstream(self, request: httpx.Request) -> None:
        if self._key and str(request.url) == self.endpoint + CHAT:
            if self.process is None or self.process.returncode is not None:
                raise httpx.ConnectError("CPU server stopped")
            request.headers["authorization"] = "Bearer " + self._key

    async def chat(self, app: ASGIApp, scope: Scope, receive: Receive, send: Send) -> None:
        """Expose only one bounded request shape to the real Mini gateway."""
        body = bytearray()
        while True:
            part = await receive()
            if part["type"] == "http.disconnect":
                return
            body.extend(part.get("body", b""))
            if len(body) > 8192:
                await Response(status_code=413)(scope, receive, send)
                return
            if not part.get("more_body"):
                break
        try:
            chat = Chat.model_validate_json(body)
        except ValidationError:
            await Response(status_code=422)(scope, receive, send)
            return
        if self.busy or self.state != "ready":
            await Response(status_code=429 if self.busy else 503, headers={"Retry-After": "2"})(
                scope, receive, send
            )
            return
        self.busy = True
        try:
            payload = chat.model_dump()
            payload.update(temperature=0, cache_prompt=False)
            if chat.stream:
                payload["stream_options"] = {"include_usage": True}

            content = json.dumps(payload, ensure_ascii=False).encode()
            first = True

            async def replay() -> Message:
                nonlocal first
                if first:
                    first = False
                    return {"type": "http.request", "body": content, "more_body": False}
                return await receive()

            headers = [
                (k, v)
                for k, v in scope["headers"]
                if k.lower() not in {b"content-length", b"content-type", b"transfer-encoding"}
            ]
            headers.extend(
                [
                    (b"content-type", b"application/json"),
                    (b"content-length", str(len(content)).encode()),
                ]
            )
            await app({**scope, "headers": headers}, replay, send)
        finally:
            self.busy = False

    async def _claim(self) -> Claim:
        session_id = uuid.uuid4()
        async with self.db.session() as session, session.begin():
            await WorkerRepository.register(
                session,
                worker_id=WORKER,
                worker_session_id=session_id,
                hostname="localhost",
                node_name="localhost",
                concurrency=1,
                cpu_count=THREADS,
                memory_total_mb=1024,
                docker_version=None,
                labels={"runtime": "llama.cpp", "scope": "local-cpu"},
                runtime_types=["llama.cpp"],
                gpu_count=0,
                gpu_model=None,
                gpu_memory_mb=0,
            )
            if self.service_id is None:
                service = await ServiceRepository.create(
                    session,
                    project_id=self.project,
                    name=PUBLIC_MODEL,
                    model=MODEL,
                    model_revision=REVISION,
                    runtime=ServingRuntime.LLAMA_CPP,
                    runtime_type=RuntimeType.FAKE,
                    image=None,
                    cpu_millicores=THREADS * 1000,
                    memory_mb=1024,
                    gpu_count=0,
                    gpu_memory_mb=0,
                    desired_replicas=1,
                    max_model_len=1024,
                )
            else:
                existing = await ServiceRepository.set_desired_replicas(
                    session, service_id=self.service_id, project_id=self.project, desired_replicas=1
                )
                if existing is None:
                    raise RuntimeError("Missing CPU model service")
                service = existing
            await ServiceRepository.reconcile_locked(session, service)
            replicas = await ServiceRepository.list_replicas(
                session, service.id, generation=service.generation
            )
            replica = next(item for item in replicas if item.status == ReplicaStatus.PENDING)
            claim = Claim(replica.id, service.generation, uuid.uuid4(), WORKER, session_id)
            expires = await database_utcnow(session) + timedelta(seconds=90)
            if not await ServiceRepository.bind_replica_execution(
                session, **vars(claim), lease_expires_at=expires
            ):
                raise RuntimeError("CPU replica ownership rejected")
            if not await ServiceRepository.mark_replica_loading(
                session, **vars(claim), endpoint_url=self.endpoint
            ):
                raise RuntimeError("CPU replica load rejected")
        self.service_id = service.id
        return claim

    async def _start(self) -> None:
        assert self.directory is not None
        self.state = "starting"
        await asyncio.to_thread(validate_install, self.directory)
        with socket.socket() as probe:
            probe.bind(("127.0.0.1", 0))
            port = probe.getsockname()[1]
        self.endpoint = f"http://127.0.0.1:{port}"
        self.claim = await self._claim()
        self._key = secrets.token_urlsafe(32)
        environment = {
            k: v
            for k, v in os.environ.items()
            if k.upper() in {"SYSTEMROOT", "TEMP", "TMP", "WINDIR"}
        }
        environment["LLAMA_API_KEY"] = self._key
        root = self.directory / "llama"
        self.process = await asyncio.create_subprocess_exec(
            str(root / "llama-server.exe"),
            "-m",
            str(self.directory / MODEL),
            "--alias",
            MODEL,
            "--host",
            "127.0.0.1",
            "--port",
            str(port),
            "-ngl",
            "0",
            "-t",
            str(THREADS),
            "-tb",
            str(THREADS),
            "-c",
            "1024",
            "-np",
            "1",
            "-n",
            str(TOKENS),
            "-b",
            "128",
            "-ub",
            "128",
            "--cache-ram",
            "0",
            "--no-webui",
            "--no-slots",
            "--offline",
            "--log-disable",
            "--timeout",
            "60",
            cwd=root,
            env=environment,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
        )
        async with asyncio.timeout(55):
            while True:
                if self.process.returncode is not None:
                    raise RuntimeError("CPU model exited on startup")
                try:
                    status = await self.client.get(self.endpoint + "/health", timeout=1)
                    if status.is_success:
                        # Verify the server enforces authentication before publishing it.
                        private = await self.client.get(self.endpoint + "/v1/models", timeout=2)
                        if private.status_code != 401:
                            raise RuntimeError("CPU model authorization unavailable")
                        models = await self.client.get(
                            self.endpoint + "/v1/models",
                            headers={"Authorization": "Bearer " + self._key},
                            timeout=2,
                        )
                        if models.is_success and any(
                            m["id"] == MODEL for m in models.json()["data"]
                        ):
                            break
                except httpx.HTTPError:
                    pass
                await asyncio.sleep(0.2)
        async with self.db.session() as session, session.begin():
            if not await ServiceRepository.mark_replica_running(
                session, **vars(self.claim), endpoint_url=self.endpoint
            ):
                raise RuntimeError("CPU replica ownership lost")
            if not await ServiceRepository.record_replica_health(
                session, **vars(self.claim), health=ReplicaHealth.HEALTHY
            ):
                raise RuntimeError("CPU health ownership lost")
        self.state = "ready"

    async def _stop(self, failed: bool = False) -> None:
        self.state = "failed" if failed else "stopped"
        if self.process is not None:
            if self.process.returncode is None:
                try:
                    self.process.terminate()
                except ProcessLookupError:
                    pass
                try:
                    await asyncio.wait_for(self.process.wait(), timeout=4)
                except TimeoutError:
                    self.process.kill()
            await self.process.wait()
            self.process = None
        self._key = ""
        if self.claim and self.service_id:
            async with self.db.session() as session, session.begin():
                await ServiceRepository.mark_replica_terminal(
                    session,
                    **vars(self.claim),
                    status=ReplicaStatus.FAILED if failed else ReplicaStatus.STOPPED,
                    error_code="LOCAL_RUNTIME_FAILED" if failed else None,
                )
                await ServiceRepository.set_desired_replicas(
                    session, service_id=self.service_id, project_id=self.project, desired_replicas=0
                )
                await WorkerRepository.set_status(
                    session,
                    WORKER,
                    WorkerStatus.OFFLINE,
                    worker_session_id=self.claim.worker_session_id,
                )
            self.claim = None

    async def change(self, action: str) -> None:
        if self.directory is None:
            raise HTTPException(409, "CPU mode disabled")
        if self.state == "starting" or self.busy:
            raise HTTPException(409, "CPU server busy")
        async with self.lock:
            if self.busy:
                raise HTTPException(409, "CPU server busy")
            if action in {"stop", "restart"}:
                await self._stop()
            if action != "stop" and self.state != "ready":
                try:
                    await self._start()
                except Exception as exc:
                    print(f"CPU start failed ({type(exc).__name__})", flush=True)
                    await self._stop(failed=True)

    async def monitor(self) -> None:
        while True:
            await asyncio.sleep(1)
            async with self.lock:
                if self.claim is None or self.process is None:
                    continue
                if self.process.returncode is not None:
                    await self._stop(failed=True)
                    continue
                async with self.db.session() as session, session.begin():
                    worker = await WorkerRepository.heartbeat(
                        session, WORKER, 1, worker_session_id=self.claim.worker_session_id
                    )
                    expires = await database_utcnow(session) + timedelta(seconds=90)
                    renewed = await ServiceRepository.renew_replica_lease(
                        session, **vars(self.claim), lease_expires_at=expires
                    )
                if worker is None or not renewed:
                    await self._stop(failed=True)


@asynccontextmanager
async def cpu_runtime(
    app: FastAPI, db: Database, project: uuid.UUID, directory: Path | None
) -> AsyncIterator[CpuRuntime]:
    if app.state.settings.app_env != "test" or app.state.database is not db:
        raise RuntimeError("isolated application required")
    runtime = CpuRuntime(db, project, directory, app.state.gateway_service.http_client)
    app.state.cpu_runtime = runtime

    @app.get("/observatory-demo/cpu")
    async def status(
        response: Response,
        _principal: Annotated[Principal, Depends(require_api_permission(Permission.MODEL_READ))],
    ) -> dict[str, object]:
        response.headers["Cache-Control"] = "no-store"
        return runtime.status()

    @app.post("/observatory-demo/cpu")
    async def manage(
        payload: Action,
        _principal: Annotated[Principal, Depends(require_api_permission(Permission.MODEL_MANAGE))],
    ) -> dict[str, object]:
        await runtime.change(payload.action)
        return runtime.status()

    if directory is None:
        yield runtime
        return
    app.state.observatory_cpu_model = PUBLIC_MODEL
    hooks = runtime.client.event_hooks["request"]
    hooks.append(runtime.authorize_upstream)
    try:
        await runtime.change("start")
        async with asyncio.TaskGroup() as group:
            monitor = group.create_task(runtime.monitor())
            try:
                yield runtime
            finally:
                monitor.cancel()
    finally:
        hooks.remove(runtime.authorize_upstream)
        await runtime._stop()
