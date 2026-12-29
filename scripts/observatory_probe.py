"""Fixed loopback traffic for the isolated Observatory app only."""

import asyncio
from collections.abc import AsyncIterator
from contextlib import asynccontextmanager
from typing import Annotated, Literal

import httpx
from fastapi import Depends, FastAPI, HTTPException, Request
from pydantic import BaseModel, ConfigDict

from api.dependencies import require_api_permission
from api.observatory_gateway import TRACE_HEADER
from api.services.fake_replica_runtime import FakeReplicaRuntimeController
from core.database import Database
from core.rbac import Permission, Principal


class Probe(BaseModel):
    model_config = ConfigDict(extra="forbid")
    scenario: Literal["stream", "normal", "missing"]


@asynccontextmanager
async def probe_runtime(app: FastAPI, db: Database) -> AsyncIterator[None]:
    """Start a CPU-only serving worker on first demand. No external model downloads."""
    if app.state.settings.app_env != "test" or app.state.database is not db:
        raise RuntimeError("isolated application required")
    lock = asyncio.Lock()
    enabled = asyncio.Event()
    stopping = asyncio.Event()
    service = "observatory-chat"
    created = False
    async with httpx.AsyncClient(trust_env=False) as local:
        controller = FakeReplicaRuntimeController(
            db,
            app_env="test",
            worker_id="demo-inference-cpu",
            http_client=local,
            inference_delay_seconds=0.25,
            batch_size=1,
        )

        async def run() -> None:
            await enabled.wait()
            while not stopping.is_set():
                await controller.run_once()
                try:
                    await asyncio.wait_for(stopping.wait(), timeout=1)
                except TimeoutError:
                    pass

        @app.post("/observatory-demo/probe")
        async def probe(
            payload: Probe,
            request: Request,
            principal: Annotated[
                Principal, Depends(require_api_permission(Permission.MODEL_MANAGE))
            ],
        ) -> dict[str, int | str | None]:
            nonlocal created
            if lock.locked():
                raise HTTPException(409, "Probe already running")
            async with (
                lock,
                httpx.AsyncClient(
                    transport=httpx.ASGITransport(app=app),
                    base_url="http://localhost",
                    headers={"X-API-Key": request.headers.get("x-api-key", "")},
                    trust_env=False,
                ) as client,
            ):
                if payload.scenario != "missing":
                    if not created:
                        response = await client.post(
                            "/api/v1/services",
                            json={
                                "name": service,
                                "model": "demo-local",
                                "runtime": "fake",
                                "runtime_type": "fake",
                                "replicas": 1,
                            },
                        )
                        if not response.is_success:
                            raise HTTPException(503, "Local serving setup failed")
                        created = True
                        enabled.set()
                    for _ in range(50):
                        status = await client.get("/api/v1/services")
                        if status.is_success and any(
                            item["name"] == service and item["healthy_replicas"] > 0
                            for item in status.json()["items"]
                        ):
                            break
                        await asyncio.sleep(0.2)
                    else:
                        raise HTTPException(503, "Local replica not ready")
                # Go through the normal authenticated ASGI router and real HTTP upstream.
                reply = await client.post(
                    "/v1/chat/completions",
                    json={
                        "model": service if payload.scenario != "missing" else "observatory-absent",
                        "messages": [{"role": "user", "content": "Observatory local probe"}],
                        "stream": payload.scenario == "stream",
                    },
                )
                return {
                    "status_code": reply.status_code,
                    "request_id": reply.headers.get(TRACE_HEADER),
                }

        task = asyncio.create_task(run())
        try:
            yield
        finally:
            # Let any in-flight child creation register with the controller before close.
            stopping.set()
            enabled.set()
            try:
                await task
            finally:
                await controller.close()
