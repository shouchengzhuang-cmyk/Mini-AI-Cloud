"""Only a definitive pre-forward rejection can trigger automatic re-routing."""

import asyncio
from pathlib import Path
from typing import Any

import pytest

from storm.archive import Archive
from storm.bridge import MiniBridge
from storm.config import Config
from storm.experiment import Experiment
from storm.fleet import Fleet
from storm.network import Network
from storm.replica import Replica


@pytest.mark.parametrize("failure", ["unavailable", "execution_revoked", "timeout", "reset"])
async def test_no_duplicate_dispatch_after_forward(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, failure: str
) -> None:
    run = Experiment(Config(count=1, timeout_ms=100), Archive(tmp_path))
    bridge = MiniBridge(tmp_path, run.emit)
    run.fleet = Fleet(run.config, bridge, Network(None, seed=42), None, run.emit)
    for n in (1, 2):
        replica = Replica(f"r{n}", f"w{n}", "balanced", 1, 42, run.emit)
        replica.status = "ready"
        run.fleet.members[replica.rid] = replica
    original = bridge.request
    attempts: list[str] = []

    async def forward(rid: str, data: dict[str, Any], key: str, tenant: str) -> dict[str, Any]:
        attempts.append(rid)
        if len(attempts) > 1:
            return dict(status=200, tokens=1, itl_ms=[], error=None, trace_id="accepted")
        if failure == "unavailable":
            # A real bridge without any active execution must refuse before forwarding.
            return await original(rid, data, key, tenant)
        if failure == "timeout":
            await asyncio.sleep(1)
        return dict(status=503, tokens=0, itl_ms=[], error=failure, trace_id="failed")

    monkeypatch.setattr(bridge, "request", forward)
    await run._send(run.items[0], 0)
    retry = failure == "unavailable"
    assert attempts == (["r1", "r2"] if retry else ["r1"])
    assert len(run.rows) == 1
    assert run.rows[0]["status"] == (200 if retry else 504 if failure == "timeout" else 503)
    assert run.rows[0]["attempts"] == len(attempts)
    assert sum(e["kind"] == "retry" for e in run.events) == int(retry)
    assert all(r.busy == 0 for r in run.fleet.members.values())
    assert run.state()["metrics"]["engine_queue_ms"]["n"] == 0
    run.emit("engine", dict(request_id="req-1", engine_queue_ms=17))
    assert run.state()["metrics"]["engine_queue_ms"]["p50"] == 17
    request = next(e for e in run.events if e["kind"] == "request")
    assert request["detail"]["engine_queue_ms"] is None
