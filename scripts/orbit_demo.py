"""Private Mini process for ORBIT. The only transport exposed is the parent's pipe."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import json
import secrets
import sqlite3
import sys
import uuid
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import httpx
from fakeredis import FakeServer
from sqlalchemy import select

from api.main import create_app
from core.redis import RedisQueue
from models import Base
from models.identity import Project
from repositories.identity import ApiKeyRepository
from scripts.observatory_demo import DemoSettings, MemoryDatabase, bootstrap, connect_queue
from scripts.orbit_runtime import Batch, DemoClockError
from storm.atlas import SOURCE, load_jobs

type Row = dict[str, Any]
APP_ID = 0x4F524254
CONTROL = {"preview", "shadow", "apply", "rollback"}


def _database(root: Path) -> Path:
    """Only open the private demo file. Never use a user's configured database."""
    root = root.resolve()
    root.mkdir(parents=True, exist_ok=True)
    file = root / "orbit-demo.sqlite3"
    if file.is_symlink():
        raise ValueError("Refusing a linked database")
    if file.exists():
        with contextlib.closing(sqlite3.connect(file.as_uri() + "?mode=ro", uri=True)) as conn:
            if conn.execute("PRAGMA application_id").fetchone()[0] != APP_ID:
                raise ValueError("Refusing an unrelated SQLite file")
    else:
        with file.open("xb"):
            pass
        with contextlib.closing(sqlite3.connect(file)) as conn:
            conn.execute(f"PRAGMA application_id={APP_ID}")
    return file


def trace() -> Row:
    jobs = load_jobs()
    start = jobs[0]["submit_time"]
    return {
        "source": SOURCE,
        "license": "Alibaba PAI v2020, Weng et al., NSDI 2022, CC BY 4.0",
        "trace": [
            {
                "id": str(job["job_id"]),
                "gpu_count": job["gpus"],
                "duration_seconds": job["duration"],
                "arrival_time": job["submit_time"] - start,
            }
            for job in jobs
        ],
    }


class Demo:
    def __init__(self, client: httpx.AsyncClient, batch: Batch) -> None:
        self.client = client
        self.batch = batch

    async def read(self, endpoint: str) -> Row:
        response = await self.client.get("/api/v1/orbit/" + endpoint)
        response.raise_for_status()
        return dict(response.json())

    async def command(self, command: str, data: Row) -> Row:
        if command == "policy":
            return await self.read("policy")
        if command == "snapshot":
            return await self.read("snapshot/fake")
        if command == "trace":
            return trace()
        if command in CONTROL:
            response = await self.client.post("/api/v1/orbit/policy/" + command, json=data)
            response.raise_for_status()
            return dict(response.json())
        if command == "replay":
            policy = await self.read("policy")
            if policy["version"] != data["expected_version"]:
                raise ValueError("Stale version")
            return await self.batch.replay(policy["policy"], policy["version"])
        if command == "fault":
            policy = await self.read("policy")
            node = "worker-0002"
            events = []
            await self.batch.set_available(node, False)
            try:
                events.append(
                    {"event": "offline", "worker": node, "time": datetime.now(UTC).isoformat()}
                )
                snapshot = await self.read("snapshot/fake")
                impaired = await self.batch.replay(policy["policy"], policy["version"])
            finally:
                await self.batch.set_available(node, True)
            events.append(
                {"event": "online", "worker": node, "time": datetime.now(UTC).isoformat()}
            )
            recovered = await self.batch.replay(policy["policy"], policy["version"])
            return {
                "snapshot": snapshot,
                "events": events,
                "impaired": impaired,
                "recovered": recovered,
            }
        raise ValueError("Unknown demo operation")


@contextlib.asynccontextmanager
async def controller(root: Path) -> AsyncIterator[Demo]:
    path = await asyncio.to_thread(_database, root)
    settings = DemoSettings(
        app_env="test",
        database_url=f"sqlite+aiosqlite:///{path.as_posix()}",
        redis_url="redis://unused.invalid/0",
        bootstrap_token=secrets.token_urlsafe(32),
        worker_auth_token=secrets.token_urlsafe(32),
        api_key_pepper=secrets.token_urlsafe(32),
        legacy_anonymous_enabled=False,
        log_level="ERROR",
        scheduler_mode="global",
        scheduling_policy="spread",
        worker_runtime_types="fake",
        accelerator_inventory_providers="fake",
        artifact_local_root=str(root / "artifacts"),
        artifact_workspace_root=str(root / "workspaces"),
    )
    # This demo borrows one SQLite connection at a time, like the existing CPU demo.
    db = MemoryDatabase(settings.database_url)
    async with db.engine.begin() as conn:
        await conn.run_sync(Base.metadata.create_all)
    queue = RedisQueue(settings.redis_url, log_stream_maxlen=1000)
    await connect_queue(queue, FakeServer())
    app = create_app(
        settings=settings,
        database=db,
        queue=queue,
        start_control_plane=False,
        enable_fake_serving=False,
    )
    async with app.router.lifespan_context(app):
        async with db.session() as session:
            previous = await session.scalar(
                select(Project).where(Project.slug == "observatory-demo")
            )
        if previous is None:
            project, user = await bootstrap(app, settings)
        else:
            if previous.created_by_user_id is None:
                raise RuntimeError("Missing demo owner")
            project, user = previous.id, previous.created_by_user_id
        settings.bootstrap_enabled = False
        settings.bootstrap_token = ""
        async with db.session() as session, session.begin():
            issued = await ApiKeyRepository.issue(
                session,
                project_id=project,
                user_id=user,
                name=f"orbit-{uuid.uuid4().hex[:12]}",
                hmac_key=settings.api_key_pepper.encode(),
                hash_key_id="v1",
                created_by_user_id=user,
                expires_at=datetime.now(UTC) + timedelta(hours=24),
            )
        app.state.orbit_demo = True
        batch = Batch(db, project, settings.scheduling_policy)
        app.state.orbit_durations = batch.durations
        await batch.prepare()
        try:
            async with httpx.AsyncClient(
                transport=httpx.ASGITransport(app=app),
                base_url="http://localhost",
                headers={"X-API-Key": issued.token},
                trust_env=False,
            ) as client:
                yield Demo(client, batch)
        finally:
            async with db.session() as session, session.begin():
                await ApiKeyRepository.revoke(session, issued.api_key.id)


def _failure(exc: Exception) -> Row:
    # A clock step must not hide a concurrent execution or ownership failure.
    if isinstance(exc, DemoClockError) or (
        isinstance(exc, ExceptionGroup) and exc.split(DemoClockError)[1] is None
    ):
        return {"status": 503, "error": "MINI_CLOCK"}
    # Never serialize a request, database statement or secret on failure.
    return {"status": 500, "error": "MINI_" + type(exc).__name__}


async def serve(root: Path) -> None:
    protocol = sys.stdout.buffer

    def emit(message: Row) -> None:
        protocol.write(json.dumps(message, allow_nan=False).encode("utf-8") + b"\n")
        protocol.flush()

    with contextlib.redirect_stdout(sys.stderr):
        async with controller(root) as demo:
            emit({"status": 200, "data": {"ready": True}})
            while line := await asyncio.to_thread(sys.stdin.buffer.readline, 16384):
                try:
                    message = json.loads(line)
                    result = await demo.command(message["op"], message["data"])
                    emit({"status": 200, "data": result})
                except httpx.HTTPStatusError as exc:
                    emit({"status": exc.response.status_code, "error": "MINI_REJECTED"})
                except (ValueError, KeyError, TypeError):
                    emit({"status": 400, "error": "INVALID_OPERATION"})
                except Exception as exc:
                    emit(_failure(exc))


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    action = parser.add_mutually_exclusive_group(required=True)
    action.add_argument("--state", type=Path)
    action.add_argument("--trace", action="store_true")
    args = parser.parse_args()
    if args.trace:
        print(json.dumps(trace(), allow_nan=False))
    else:
        asyncio.run(serve(args.state))
