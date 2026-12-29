"""In-process Mini, including its real worker loops and global placement authority."""

import asyncio
from datetime import UTC, datetime, timedelta

import httpx
import pytest

from scripts.observatory_demo import DemoGate, demo, initial_batch

ORIGIN = "http://127.0.0.1:8894"
SESSION = "/observatory-demo/session"
SUBMIT = "/observatory-demo/submit"


def client_for(gate: DemoGate) -> httpx.AsyncClient:
    return httpx.AsyncClient(
        base_url=ORIGIN, transport=httpx.ASGITransport(app=gate), headers={"Origin": ORIGIN}
    )


async def login(client: httpx.AsyncClient) -> None:
    result = await client.post(SESSION)
    assert result.status_code == 200
    assert result.headers["cache-control"] == "no-store"
    body = result.json()
    assert body["execution_mode"] == "fake"
    remaining = datetime.fromisoformat(body["expires_at"]) - datetime.now(UTC)
    assert timedelta(minutes=19) < remaining <= timedelta(minutes=20)
    client.headers["X-API-Key"] = body["api_key"]


async def test_origin_session_rotation_and_control_boundary() -> None:
    async with demo(8894) as gate, client_for(gate) as client:
        assert (await client.post(SESSION, headers={"Origin": "null"})).status_code == 403
        assert (await client.post(SESSION, headers={"Host": "localhost:8894"})).status_code == 403
        assert (
            await client.post(SESSION, headers={"Origin": "http://127.0.0.1:8895"})
        ).status_code == 403
        del client.headers["Origin"]
        assert (await client.post(SESSION)).status_code == 403
        client.headers["Origin"] = ORIGIN
        assert (await client.post(SUBMIT, json={"scenario": "single"})).status_code == 401
        await login(client)
        assert (await client.get("/api/v1/workers")).status_code == 200
        for path in ("/api/v1/bootstrap", "/api/v1/tasks", "/api/v1/services"):
            assert (await client.post(path, json={})).status_code == 403
        assert (
            await client.post(SUBMIT, json={"scenario": "single", "command": ["unsafe"]})
        ).status_code == 422
        # Bound active sessions even if a tab closes without requesting logout.
        async with client_for(gate) as newer:
            for _ in range(8):
                await login(newer)
            assert (await client.get("/api/v1/workers")).status_code == 401
            assert (await newer.post("/observatory-demo/logout")).status_code == 204
            assert (await newer.get("/api/v1/tasks")).status_code == 401


async def test_queue_cancel_release_retry_and_logs(monkeypatch: pytest.MonkeyPatch) -> None:
    # No frontend build, real GPU, external sockets, or deployment credentials are needed.
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "0")
    monkeypatch.setenv("WORKER_RUNTIME_TYPES", "docker")
    async with demo(8894, delay=1) as gate, client_for(gate) as client:
        await initial_batch(gate)
        await login(client)
        assert (await client.get("/readyz")).status_code == 200
        async with asyncio.timeout(12):
            while True:
                tasks = (await client.get("/api/v1/tasks")).json()["items"]
                if sum(task["status"] == "running" for task in tasks) == 2:
                    break
                await asyncio.sleep(0.1)
        assert len(tasks) == 3
        queued = next(t for t in tasks if t["status"] == "queued")
        assert queued["command"][-1] == "short"
        workers = (await client.get("/api/v1/workers")).json()["items"]
        assert {w["id"] for w in workers} == {"demo-node-1", "demo-node-2"}
        assert all(w["gpu_count"] == w["reserved_gpus"] == 4 for w in workers)
        async with asyncio.timeout(8):
            while True:
                explanation = await client.get(f"/api/v1/tasks/{queued['id']}/scheduling")
                if explanation.json()["rejections"].get("insufficient_gpu", 0):
                    break
                await asyncio.sleep(0.1)
        long_tasks = [task["id"] for task in tasks if task["status"] == "running"]
        for task_id in long_tasks:
            cancelled = await client.post(f"/api/v1/tasks/{task_id}/cancel")
            assert cancelled.status_code == 200
        retry = (await client.post(SUBMIT, json={"scenario": "retry"})).json()["task_ids"][0]
        async with asyncio.timeout(20):
            while True:
                tasks = (await client.get("/api/v1/tasks")).json()["items"]
                final = {task["id"]: task["status"] for task in tasks}
                if final[retry] == final[queued["id"]] == "succeeded":
                    break
                await asyncio.sleep(0.1)
        assert all(final[task_id] == "cancelled" for task_id in long_tasks)
        workers = (await client.get("/api/v1/workers")).json()["items"]
        assert all(w["reserved_gpus"] == w["running_tasks"] == 0 for w in workers)
        timeline = (await client.get(f"/api/v1/tasks/{retry}/timeline")).json()["events"]
        observed = [
            e["status"]
            for e in timeline
            if e["status"] in {"running", "failed", "retrying", "succeeded"}
        ]
        assert observed == ["running", "failed", "retrying", "running", "succeeded"]
        executions = {e["execution_id"] for e in timeline if e["status"] == "running"}
        assert len(executions) == 2
        logs = (await client.get(f"/api/v1/tasks/{retry}/logs")).json()["logs"]
        assert any("fake runtime execution" in row["content"] for row in logs)
