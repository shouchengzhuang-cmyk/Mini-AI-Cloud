"""Exercise only the private ASGI surface, without touching a host listener."""

import asyncio
import hashlib
import json
from collections.abc import AsyncIterator
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import pytest
import pytest_asyncio

from storm.api import MAX_BODY, PREFIX, Controller, app_for
from storm.config import Config
from storm.experiment import Experiment

ORIGIN = "http://127.0.0.1:18777"
RUNS = PREFIX + "/runs"


@pytest.fixture
def controller(tmp_path: Path) -> Controller:
    return Controller(tmp_path / "runs")


@pytest_asyncio.fixture
async def api(tmp_path: Path, controller: Controller) -> AsyncIterator[httpx.AsyncClient]:
    web = tmp_path / "dist"
    (web / "assets").mkdir(parents=True)
    (web / "index.html").write_text("private app", encoding="utf-8")
    (web / "mark.svg").write_text("<svg/>", encoding="utf-8")
    (web / "observatory.json").write_bytes(b"{}")
    app = app_for(controller, web, ORIGIN)
    async with (
        app.router.lifespan_context(app),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url=ORIGIN, trust_env=False
        ) as client,
    ):
        yield client


async def _headers(client: httpx.AsyncClient) -> dict[str, str]:
    token = (await client.get(PREFIX + "/catalog")).raise_for_status().json()["token"]
    return {"Origin": ORIGIN, "X-Storm-Token": token, "X-Action-Id": str(uuid4())}


async def test_browser_origin_and_service_boundary(api: httpx.AsyncClient) -> None:
    response = await api.get("/storm")
    assert response.text == "private app"
    assert (await api.get("/mark.svg")).text == "<svg/>"
    assert response.headers["cache-control"] == "no-store"
    assert "connect-src 'self'" in response.headers["content-security-policy"]
    assert (await api.get("/openapi.json")).status_code == 404
    assert (await api.get("/api/v1/tasks")).status_code == 404
    for headers in [
        {"Host": "invalid.local"},
        {"Origin": "https://invalid.local"},
        {"Sec-Fetch-Site": "cross-site"},
    ]:
        refusal = await api.get(PREFIX + "/catalog", headers=headers)
        assert refusal.status_code == 403 and "token" not in refusal.json()
    valid = await _headers(api)
    for omitted, code in (("Origin", 403), ("X-Storm-Token", 403), ("X-Action-Id", 400)):
        missing = {k: v for k, v in valid.items() if k != omitted}
        assert (await api.post(RUNS, json={}, headers=missing)).status_code == code
    for replacement, code in [
        ({"X-Action-Id": "invalid"}, 400),
        ({"X-Storm-Token": "invalid"}, 403),
        ({"Content-Type": "text/plain"}, 413),
    ]:
        assert (await api.post(RUNS, json={}, headers=valid | replacement)).status_code == code
    assert (
        await api.post(RUNS, headers=valid, json={"atlas_csv": "x" * MAX_BODY})
    ).status_code == 413
    assert (await api.get(RUNS)).json()["runs"] == []


async def test_bounded_plan_validation_never_echoes_user_rows(api: httpx.AsyncClient) -> None:
    cases: list[dict[str, Any]] = [
        dict(count=200, rate=0.5),
        dict(pattern="atlas", atlas_csv="private-row"),
        dict(pattern="constant", atlas_csv="private-row"),
        dict(seed=True),
        dict(nodes=6, replicas=3),
        dict(url="private-row"),
        dict(faults=[dict(kind="disconnect", replica_id="r3", duration_ms=500)]),
    ]
    for spec in cases:
        response = await api.post(RUNS, headers=await _headers(api), json=spec)
        assert response.status_code == 422 and "private-row" not in response.text
    assert (await api.get(RUNS + "/missing")).status_code == 404
    assert (await api.get(RUNS)).json()["runs"] == []


async def test_launch_deduplication_backpressure_and_clean_projection(
    api: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    starts = []

    async def hold(run: Experiment) -> None:
        starts.append(run.run_id)
        await run.stop.wait()

    monkeypatch.setattr(Experiment, "execute", hold)
    spec = dict(
        pattern="atlas",
        atlas_csv=(
            "job_id,num_inst,submit_time,num_cpu,num_gpu,gpu_type,duration,user\n"
            "job1,1,100,4,1,T4,5,private-row\n"
        ),
    )
    headers = await _headers(api)
    first, again = await asyncio.gather(
        *(api.post(RUNS, json=spec, headers=headers) for _ in range(2))
    )
    assert first.status_code == again.status_code == 200
    rid = first.json()["run_id"]
    env = first.json()["environment"]
    assert env["web_manifest_sha256"] == hashlib.sha256(b"{}").hexdigest()
    assert len(env["storm_sources_sha256"]) == 64
    assert env["clock"] == "perf_counter" and env["clock_resolution_ns"] > 0
    assert rid == again.json()["run_id"] and starts == [rid]
    assert "private-row" not in first.text and "user" not in first.json()["config"]["atlas_csv"]
    path = f"{RUNS}/{rid}"
    assert (await api.post(RUNS, json=spec | dict(seed=12), headers=headers)).status_code == 409
    assert (await api.post(RUNS, json=spec, headers=await _headers(api))).status_code == 409
    assert (await api.get(path + "/export")).status_code == 409
    assert (await api.get(path + "/events?limit=1001")).status_code == 422
    assert (await api.get(path + "/events?after=-1")).status_code == 422
    stop = await _headers(api)
    for _ in range(2):
        res = await api.post(path + "/actions", json={"action": "stop"}, headers=stop)
        assert res.status_code == 200
    assert (
        await api.post(path + "/actions", json={"action": "resume"}, headers=stop)
    ).status_code == 409
    events = (await api.get(path + "/events")).json()["events"]
    assert [e["detail"]["action"] for e in events if e["kind"] == "action"] == ["stop"]
    assert "private-row" not in json.dumps(events)


async def test_persisted_comparison_and_filtered_event_cursor(
    api: httpx.AsyncClient, controller: Controller
) -> None:
    # Only the journal and API participate in this fixture; no simulator is launched.
    ids = []
    for policy, latency in [("pack", 10), ("spread", 16)]:
        spec = Config.model_validate(dict(policy=policy, count=2, stream=False))
        run = Experiment(spec, controller.archive)
        controller.archive.create(run.state(), run.items)
        ids.append(run.run_id)
        run.end = 1000
        run.status = "completed"
        for item in run.items:
            row = dict(
                request_id=item["request_id"], status=200, e2e_ms=latency, ttft_ms=None, tokens=3
            )
            run.rows.append(row)
            run.emit("arrival", item)
            run.emit("request", row)
        await run.flush()
    legacy = controller.archive.load(ids[0])
    legacy["metrics"]["engine_queue_ms"] = None
    controller.archive.flush(legacy, [])
    response = await api.get(PREFIX + "/compare", params=dict(left=ids[0], right=ids[1]))
    result = response.raise_for_status().json()
    assert result["same_load"] is True
    assert result["delta"]["e2e_ms.p95"] == 6
    assert "ttft_ms.p50" not in result["delta"]
    assert "engine_queue_ms.p50" not in result["delta"]
    cursor = 0
    for seq in (3, 4):
        page = await api.get(
            f"{RUNS}/{ids[0]}/events", params=dict(request_id="req-2", after=cursor, limit=1)
        )
        data = page.raise_for_status().json()
        assert [e["seq"] for e in data["events"]] == [seq]
        assert data["more"] is (seq == 3)
        cursor = seq
    export = await api.get(f"{RUNS}/{ids[0]}/export?format=json")
    assert export.raise_for_status().json()["run"]["metrics"] == result["left"]["metrics"]


async def test_terminal_readers_wait_for_checkpoint_commit(
    api: httpx.AsyncClient, controller: Controller, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Freeze publishing between the terminal state change and disk commit. All
    # readers must observe the same sealed snapshot or wait, never a stale 409.
    pending = asyncio.Event()
    release = asyncio.Event()
    readers = asyncio.Event()
    lookups = 0
    original = controller.state

    async def seal_late(run: Experiment) -> None:
        run.end = 500
        run.status = "completed"
        run.emit("run", {"status": "completed"})
        pending.set()
        await release.wait()
        await run.flush()

    async def observe_read(rid: str) -> dict[str, Any]:
        nonlocal lookups
        lookups += 1
        if lookups == 3:
            readers.set()
        return await original(rid)

    monkeypatch.setattr(Experiment, "execute", seal_late)
    monkeypatch.setattr(controller, "state", observe_read)
    try:
        started = await api.post(RUNS, json={"count": 1}, headers=await _headers(api))
        rid = started.raise_for_status().json()["run_id"]
        await asyncio.wait_for(pending.wait(), 3)
        path = f"{RUNS}/{rid}"
        requests = [
            asyncio.create_task(api.get(url))
            for url in [path, path + "/export?format=json", path + "/export?format=zip"]
        ]
        await asyncio.wait_for(readers.wait(), 3)
        assert not any(task.done() for task in requests)
    finally:
        release.set()
    state, export, bundle = await asyncio.gather(*requests)
    snapshot = state.raise_for_status().json()
    assert snapshot["status"] == "completed" and snapshot["watermark"] == 1
    assert export.raise_for_status().json()["run"] == snapshot
    assert bundle.raise_for_status().headers["content-type"] == "application/zip"


async def test_terminal_read_stays_with_requested_run(controller: Controller) -> None:
    old = Experiment(Config(), controller.archive)
    new = Experiment(Config(), controller.archive)
    old.status = "completed"

    async def finish() -> None:
        controller.current = new

    controller.current = old
    controller.runner = asyncio.create_task(finish())
    state = await controller.state(old.run_id)
    assert state["run_id"] == old.run_id and state["status"] == "completed"


async def test_terminal_disk_error_is_local_to_failed_run(
    controller: Controller, api: httpx.AsyncClient, monkeypatch: pytest.MonkeyPatch
) -> None:
    from storm import archive

    older = Experiment(Config(), controller.archive)
    older.status = "stopped"
    controller.archive.create(older.state(), older.items)
    run = Experiment(Config(count=1), controller.archive)
    controller.current = run
    controller.archive.create(run.state(), run.items)
    original = archive._replace

    def full(path: Path, data: bytes) -> None:
        if path.name == "state.json" and json.loads(data)["status"] not in archive.ACTIVE:
            raise OSError("disk full at private path")
        original(path, data)

    with monkeypatch.context() as patch:
        patch.setattr(archive, "_replace", full)
        controller.runner = asyncio.create_task(run.execute())
        await controller.runner
        response = await api.get(RUNS)
        assert response.status_code == 200
        assert {s["run_id"] for s in response.json()["runs"]} == {older.run_id, run.run_id}
        failure = (await api.get(f"{RUNS}/{run.run_id}")).json()
        assert failure["status"] == "failed" and "归档" in failure["error"]
        assert "private path" not in failure["error"]
        assert (await api.get(f"{RUNS}/{run.run_id}/export")).status_code == 409
        assert (await api.get(f"{RUNS}/{older.run_id}")).status_code == 200
        await controller.shutdown()
    assert run.run_id not in controller.archive.index
    restored = archive.Archive(controller.archive.root)
    assert restored.load(run.run_id)["status"] == "interrupted"


def test_pause_does_not_inflate_measured_throughput(
    controller: Controller, monkeypatch: pytest.MonkeyPatch
) -> None:
    from types import SimpleNamespace

    from storm import experiment

    run = Experiment(Config(), controller.archive)
    run.started = 10.0
    run.paused_at = 10.1
    run.rows.append(dict(status=200, tokens=4, e2e_ms=300))
    clock = SimpleNamespace(perf_counter=lambda: 12.0)
    monkeypatch.setattr(experiment, "time", clock)
    state = run.state()
    assert state["elapsed_ms"] == 100
    assert state["observation_ms"] == state["sample"]["observation_ms"] == 2000
    assert state["metrics"]["rps"] == 0.5
    assert state["metrics"]["tokens_s"] == 2
    run.paused_duration = 1.9
    run.paused_at = 0
    assert run.state()["metrics"] == state["metrics"]
