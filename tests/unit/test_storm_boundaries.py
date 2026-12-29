"""Regression checks for findings from the independent boundary review."""

import asyncio
import json
import os
import time
from collections.abc import AsyncIterator
from dataclasses import replace
from pathlib import Path
from typing import Any
from uuid import uuid4

import psutil
import pytest
from pydantic import ValidationError

from api.services.gateway import GatewayForwardResult
from storm.__main__ import owned_url
from storm.archive import Archive
from storm.bridge import MiniBridge
from storm.bridge_stream import observe
from storm.config import Config, Fault
from storm.experiment import Experiment
from tests.unit.test_storm_bridge import endpoint


async def test_stream_uses_high_resolution_arrival_intervals(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from types import SimpleNamespace

    from storm import bridge_stream

    async def data() -> AsyncIterator[bytes]:
        for word in ("one", "two"):
            chunk = {"choices": [{"delta": {"content": word}}]}
            yield ("data: " + json.dumps(chunk) + "\n\n").encode()
        yield b'data: {"choices":[],"usage":{"completion_tokens":2}}\n\ndata: [DONE]\n\n'

    # Both chunks fit within one 15.625 ms tick on Windows CPython 3.12.
    arrivals = iter((8.00025, 8.001))
    clock = SimpleNamespace(monotonic=lambda: 8.0, perf_counter=lambda: next(arrivals))
    monkeypatch.setattr(bridge_stream, "time", clock)
    report: dict[str, Any] = {"tokens": 0, "itl_ms": []}
    await observe(GatewayForwardResult(200, {}, stream=data()), report, 8.0, True)
    assert report["ttft_ms"] == 0.25 and report["itl_ms"] == [0.75]


async def test_token_usage_does_not_reconstruct_missing_token_boundaries() -> None:
    async def data() -> AsyncIterator[bytes]:
        for word in ("first two", "last"):
            chunk = {"choices": [{"delta": {"content": word}}]}
            yield ("data: " + json.dumps(chunk) + "\n\n").encode()
        yield b'data: {"choices":[],"usage":{"completion_tokens":3}}\n\ndata: [DONE]\n\n'

    report: dict[str, Any] = {"tokens": 0, "itl_ms": []}
    await observe(GatewayForwardResult(200, {}, stream=data()), report, time.perf_counter(), True)
    assert report["tokens"] == 3 and report["content_chunks"] == 2
    assert len(report["chunk_intervals_ms"]) == 1 and report["itl_ms"] == []


async def test_forged_service_and_generation_are_fenced_before_dispatch(tmp_path: Path) -> None:
    async with endpoint([]) as url, MiniBridge(tmp_path, lambda *_: None) as bridge:
        await bridge.sync({"r1": url})
        claim = bridge._active["r1"]
        wrong = claim.owner.copy()
        wrong["generation"] += 1
        assert await bridge._db.routable(claim)
        assert not await bridge._db.routable(replace(claim, owner=wrong))
        assert not await bridge._db.routable(replace(claim, service=uuid4()))


def test_service_metadata_cannot_redirect_demo_or_borrow_unrelated_listener() -> None:
    proc = psutil.Process(os.getpid())
    for url in ("https://example.invalid/storm", "http://127.0.0.1:19191/storm"):
        with pytest.raises(RuntimeError, match="listener identity"):
            owned_url(dict(pid=proc.pid, start=proc.create_time(), url=url))


def test_schedule_accounts_for_shared_worker_and_clamps_wall_budget(tmp_path: Path) -> None:
    crash = Fault(kind="crash", replica_id="r3", at_ms=1000, duration_ms=1000)
    with pytest.raises(ValidationError):
        Config(
            nodes=2,
            replicas=2,
            faults=[Fault(kind="heartbeat", replica_id="r1", at_ms=100, duration_ms=2000), crash],
        )
    with pytest.raises(ValueError, match="120"):
        Experiment(Config(count=200, rate=0.5), Archive(tmp_path))


async def test_same_tick_faults_reserve_scope_before_await(tmp_path: Path) -> None:
    from storm.config import Action

    run = Experiment(Config(nodes=1, count=18, rate=4), Archive(tmp_path))
    run.store.create(run.state(), run.items)
    task = asyncio.create_task(run.execute())
    try:
        async with asyncio.timeout(20):
            while run.status == "starting":
                if task.done():
                    pytest.fail(f"startup ended early: {run.error}")
                await asyncio.sleep(0.05)
        assert run.status == "running"
        act = Action(action="inject", kind="crash", replica_id="r1", duration_ms=200)
        run.action(act)
        with pytest.raises(ValueError):
            run.action(act)
        await asyncio.wait_for(asyncio.shield(task), timeout=30)
        assert run.status == "completed"
        assert run.consistency and run.consistency["recovered"] == 1
    finally:
        run.stop.set()
        await task
