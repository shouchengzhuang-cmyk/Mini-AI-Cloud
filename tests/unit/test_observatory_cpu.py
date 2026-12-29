"""Tests that do not require model weights, subprocesses or a network."""

import uuid
from pathlib import Path

import httpx
import pytest
from pydantic import ValidationError
from sqlalchemy import CheckConstraint
from starlette.types import Message, Receive, Scope, Send

from api.schemas.registry import RegisteredModelCreate
from api.schemas.services import ServiceCreate
from models import Base
from scripts.observatory_cpu import CHAT, CpuRuntime, cpu_metadata
from scripts.observatory_demo import DemoGate, MemoryDatabase, demo
from tests.unit.test_observatory_demo import client_for, login

CONTROL = "/observatory-demo/cpu"
REQUEST = {
    "model": "observatory-cpu",
    "messages": [{"role": "user", "content": "测试"}],
    "stream": True,
}


def test_runtime_values_are_private_to_the_sandbox() -> None:
    metadata = cpu_metadata()
    for table in ("model_services", "service_replicas"):
        for source, local in ((Base.metadata, False), (metadata, True)):
            assert (
                any(
                    "llama.cpp" in str(c.sqltext)
                    for c in source.tables[table].constraints
                    if isinstance(c, CheckConstraint)
                )
                is local
            )
    for schema in (ServiceCreate, RegisteredModelCreate):
        runtime = schema.model_json_schema()["properties"]["runtime"]
        assert runtime["default"] == "vllm"
        assert set(runtime["enum"]) == {"vllm", "fake"}
        with pytest.raises(ValidationError) as failure:
            schema.model_validate(
                {
                    "name": "demo",
                    "model": "qwen",
                    "provider": "local",
                    "source": "local",
                    "revision": "test",
                    "runtime": "llama.cpp",
                }
            )
        assert any(item["loc"] == ("runtime",) for item in failure.value.errors())


async def test_cpu_requires_flag_and_authentication(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "0")
    async with demo(8894) as gate, client_for(gate) as client:
        assert (await client.get(CONTROL)).status_code == 401
        await login(client)
        assert (await client.get(CONTROL)).json()["state"] == "disabled"
        assert (await client.post(CONTROL, json={"action": "start"})).status_code == 409
        assert (await client.post(CHAT, json=REQUEST)).status_code == 403


async def test_missing_files_do_not_disable_fake_or_regenerate_project(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "0")
    projects = set()
    for _ in range(2):
        async with demo(8894, cpu_dir=tmp_path) as gate, client_for(gate) as client:
            assert (await client.post(CONTROL, json={"action": "restart"})).status_code == 401
            await login(client)
            projects.add((await client.get("/api/v1/auth/whoami")).json()["project_id"])
            assert (await client.get(CONTROL)).json()["state"] == "failed"
            assert (await client.post(CHAT, json=REQUEST)).status_code == 503
            assert (await client.post(CONTROL, json={"action": "stop"})).json()[
                "state"
            ] == "stopped"
            assert (await client.get("/readyz")).status_code == 200
    assert projects == {(tmp_path / "project-id").read_text(encoding="ascii")}


async def test_bounded_cpu_payload_and_origin(tmp_path: Path) -> None:
    db = MemoryDatabase("sqlite+aiosqlite:///:memory:")

    async with httpx.AsyncClient() as upstream:
        runtime = CpuRuntime(db, uuid.uuid4(), tmp_path, upstream)
        runtime.state = "ready"

        async def echo(scope: Scope, receive: Receive, send: Send) -> None:
            message: Message = await receive()
            await send({"type": "http.response.start", "status": 200, "headers": []})
            await send({"type": "http.response.body", "body": message["body"]})

        async with client_for(DemoGate(echo, 8894, runtime)) as client:
            cases: list[dict[str, object]] = [
                {"max_tokens": 129},
                {"max_tokens": True},
                {"max_tokens": 0},
                {"tools": []},
                {"model": "other"},
                {"messages": []},
                {"messages": [{"role": "system", "content": "test"}]},
            ]
            for values in cases:
                assert (await client.post(CHAT, json={**REQUEST, **values})).status_code == 422
            assert (await client.post(CHAT, content=b"x" * 8193)).status_code == 413
            runtime.busy = True
            assert (await client.post(CHAT, json=REQUEST)).status_code == 429
            runtime.busy = False
            result = await client.post(CHAT, json=REQUEST)
            assert result.json()["stream_options"] == {"include_usage": True}
            assert not runtime.busy
            del client.headers["Origin"]
            assert (await client.post(CHAT, json=REQUEST)).status_code == 403
    await db.dispose()
