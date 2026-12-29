"""Exercise the STORM engine through ASGI and a short-lived local replica."""

import asyncio
import json
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from storm import sim
from storm.replica import Replica
from storm.sim import MODEL, Simulator

PATH = "/v1/chat/completions"


def _body(count: int = 3, stream: bool = False) -> dict[str, Any]:
    return dict(
        model=MODEL,
        messages=[dict(role="user", content="three prompt words")],
        max_tokens=count,
        stream=stream,
    )


async def test_simulated_chat_protocol_and_bounds() -> None:
    app = Simulator(1, "fast", 42)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1", trust_env=False
    ) as client:
        invalid_cases: tuple[dict[str, Any], ...] = (
            dict(stream="yes"),
            dict(max_tokens=True),
            dict(max_tokens=257),
            dict(messages=[]),
            dict(messages=[dict(content="x " * 2049)]),
            dict(model="other"),
        )
        for invalid in invalid_cases:
            assert (await client.post(PATH, json=_body() | invalid)).status_code == 400
        assert (await client.post(PATH, content=b"x" * 65537)).status_code == 400
        assert (await client.get("/not-found")).status_code == 404
        assert (await client.get("/v1/models")).json()["data"][0]["owned_by"] == "simulation"
        headers = {"x-storm-request": "req-34"}
        plain = (await client.post(PATH, json=_body(), headers=headers)).json()
        stream = await client.post(PATH, json=_body(stream=True), headers=headers)
        assert stream.headers["content-type"].startswith("text/event-stream")
        frames = [line.removeprefix("data: ") for line in stream.text.splitlines() if line]
        assert frames[-1] == "[DONE]"
        chunks = [json.loads(line) for line in frames[:-1]]
        assert all(c["id"] == plain["id"] == "chatcmpl-req-34" for c in chunks)
        words = [c["choices"][0]["delta"]["content"] for c in chunks[:-2]]
        assert "".join(words) == plain["choices"][0]["message"]["content"]
        assert chunks[-2]["choices"][0]["finish_reason"] == "length"
        assert (
            chunks[-1]["usage"]
            == plain["usage"]
            == dict(prompt_tokens=3, completion_tokens=3, total_tokens=6)
        )
        assert app.running == app.waiting == 0


@pytest.mark.parametrize(
    ("profile", "step_ms", "stream"), [("fast", 8, True), ("balanced", 17, False)]
)
async def test_decode_interval_survives_early_wakeups(
    profile: str, step_ms: int, stream: bool, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A ready I/O loop can wake timers early. Check engine receipts, not HTTP buffering.
    now = 0.0
    receipts: list[dict[str, Any]] = []
    app = Simulator(1, profile, 42)
    clock = SimpleNamespace(perf_counter=lambda: now, time=sim.time.time, sleep=sim.time.sleep)

    async def wake_early(delay: float) -> None:
        nonlocal now
        now += min(delay, 0.002)
        await asyncio.sleep(0)

    async def early_thread(func: object, delay: float) -> None:
        assert func is clock.sleep and 0 < delay <= 0.025
        await wake_early(delay)

    def collect(**fields: Any) -> None:
        receipts.append(fields)

    monkeypatch.setattr(sim, "time", clock)
    monkeypatch.setattr(sim, "os", SimpleNamespace(name="nt" if stream else "posix"))
    monkeypatch.setattr(sim, "asyncio", SimpleNamespace(sleep=wake_early, to_thread=early_thread))
    monkeypatch.setattr(sim, "report", collect)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1", trust_env=False
    ) as client:
        response = await client.post(PATH, json=_body(9, stream))
    assert response.status_code == 200
    (row,) = receipts
    assert row["generated"] == 9 and row["generation_complete"]
    assert row["decode_ms"] == pytest.approx(step_ms * 8, abs=0.001)
    fixed, per_word, _ = sim.PROFILES[profile]
    assert row["prefill_ms"] == pytest.approx(fixed + 3 * per_word, abs=0.001)
    assert app.running == app.waiting == 0


async def test_decode_rebases_after_a_full_missed_interval(monkeypatch: pytest.MonkeyPatch) -> None:
    deadlines: list[float] = []
    now = 0.0

    async def wake_late(deadline: float) -> None:
        nonlocal now
        deadlines.append(deadline)
        # One millisecond of scheduler overhead, then a 20 ms stall on word 3.
        now = deadline + (0.020 if len(deadlines) == 3 else 0.001)

    monkeypatch.setattr(sim, "_wait_until", wake_late)
    monkeypatch.setattr(sim, "time", SimpleNamespace(perf_counter=lambda: now, time=sim.time.time))
    app = Simulator(1, "fast", 42)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://127.0.0.1", trust_env=False
    ) as client:
        assert (await client.post(PATH, json=_body(5))).status_code == 200
    # First output anchors the clock; small delays don't drift, the stall rebases it.
    assert deadlines == pytest.approx([0.0263, 0.0353, 0.0433, 0.0713, 0.0793])


async def _health(client: httpx.AsyncClient, running: int, waiting: int) -> None:
    async with asyncio.timeout(1.5):
        while True:
            state = (await client.get("/health")).json()
            assert state["simulation"] is True and state["capacity"] == 1
            if (state["running"], state["waiting"]) == (running, waiting):
                return
            await asyncio.sleep(0.02)


async def test_live_queue_saturation_disconnect_and_reuse() -> None:
    replica = Replica("r1", "w1", "balanced", 1, 42, lambda *_: None)
    tasks: list[asyncio.Task[httpx.Response]] = []
    try:
        port = await replica.start(None)
        async with httpx.AsyncClient(
            base_url=f"http://127.0.0.1:{port}", trust_env=False, timeout=8
        ) as client:
            try:
                for n in range(3):
                    tasks.append(asyncio.create_task(client.post(PATH, json=_body(256))))
                    await _health(client, 1, n)
                full = await client.post(PATH, json=_body())
                assert full.status_code == 429 and full.json()["error"] == "queue_full"
                # Abandon the last waiter over actual HTTP, not a cancelled ASGI coroutine.
                tasks[-1].cancel()
                await asyncio.gather(tasks[-1], return_exceptions=True)
                await _health(client, 1, 1)
            finally:
                for task in tasks:
                    task.cancel()
                await asyncio.gather(*tasks, return_exceptions=True)
            await _health(client, 0, 0)
            assert (await client.post(PATH, json=_body())).status_code == 200
    finally:
        await replica.stop(crash=True)


async def test_owned_replica_crash_restart_and_pipe_eof() -> None:
    events: list[dict[str, Any]] = []
    replica = Replica("r1", "w1", "fast", 1, 42, lambda _, data: events.append(data))
    try:
        await replica.start(None)
        first = replica.process
        assert first is not None and replica.sample()["status"] == "ready"
        with pytest.raises(RuntimeError, match="already active"):
            await replica.start(None)
        first.kill()
        await asyncio.wait_for(first.wait(), 4)
        assert replica.sample()["status"] == "offline"
        await replica.stop()
        assert not replica.port and replica.reader is None
        await replica.start(None)
        second = replica.process
        assert second is not None and second.stdin and second is not first
        # Simulate the dedicated parent pipe closing while the engine is idle.
        second.stdin.close()
        await asyncio.wait_for(second.wait(), 5)
        assert second.returncode == 0
        await asyncio.gather(replica.stop(), replica.stop())
        assert [e["generation"] for e in events if e["state"] == "exited"] == [1, 2]
        assert replica.process is None
    finally:
        await replica.stop(crash=True)


async def test_failed_readiness_event_reaps_child() -> None:
    def fail_on_ready(kind: str, detail: dict[str, Any]) -> None:
        if kind == "replica" and detail["state"] == "ready":
            raise RuntimeError("checkpoint failed")

    replica = Replica("r1", "w1", "fast", 1, 42, fail_on_ready)
    try:
        with pytest.raises(RuntimeError, match="checkpoint failed"):
            await replica.start(None)
        assert replica.process is None and replica.reader is None and not replica.port
    finally:
        await replica.stop(crash=True)


async def test_reject_unverified_engine_and_keep_draining_telemetry(tmp_path: Path) -> None:
    messages: list[dict[str, Any]] = []
    replica = Replica("r1", "w1", "fast", 1, 42, lambda _, data: messages.append(data))
    unsigned = tmp_path / "unsigned"
    unsigned.write_bytes(b"not a program")
    with pytest.raises(ValueError):
        await replica.start(unsigned)
    assert replica.process is None
    pipe = asyncio.StreamReader()
    pipe.feed_data(b'not-json\n{"request_id":"req-3"}\n')
    pipe.feed_eof()
    await replica._telemetry(pipe)
    assert replica.telemetry_errors == 1
    assert messages == [dict(request_id="req-3", replica_id="r1", worker_id="w1")]
