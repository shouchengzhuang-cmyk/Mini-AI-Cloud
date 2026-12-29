"""Check local home exclusivity, operator controls and a private Mini ledger."""

import asyncio
import json
import os
from pathlib import Path
from uuid import uuid4

import pytest
from fastapi import HTTPException

from storm import experiment
from storm.__main__ import exclusive, prepare, publish, running
from storm.api import Controller
from storm.archive import Archive
from storm.config import Action, Config
from storm.experiment import Experiment
from storm.fleet import Fleet


def _key() -> str:
    return str(uuid4())


def test_home_exclusivity_and_stale_pid_record(tmp_path: Path) -> None:
    home = tmp_path / "owned"
    prepare(home)
    with exclusive(home):
        with pytest.raises(OSError):
            with exclusive(home):
                pytest.fail("second owner must not enter")
        publish(home, "http://127.0.0.1:0/storm", "test-run")
        info = running(home)
        assert info is not None and info["pid"] == os.getpid()
        stale = info | dict(start=info["start"] - 1)
        (home / "service.json").write_text(json.dumps(stale), encoding="utf-8")
        assert running(home) is None
    with exclusive(home):
        prepare(home)
    unrelated = tmp_path / "unrelated"
    unrelated.mkdir()
    (unrelated / "notes").write_text("keep", encoding="utf-8")
    with pytest.raises(ValueError):
        prepare(unrelated)
    assert not (unrelated / "owner").exists()


async def test_backlog_pause_resume_and_emergency_stop(tmp_path: Path) -> None:
    controller = Controller(tmp_path)
    spec = Config(
        nodes=1,
        slots=1,
        rate=50,
        concurrency=1,
        count=100,
        output_tokens=256,
        timeout_ms=10000,
        profile="balanced",
    )
    try:
        snapshot = await controller.mutate(_key(), spec)
        rid = snapshot["run_id"]
        exp = controller.current
        assert exp is not None
        async with asyncio.timeout(25):
            while len(exp.waiting) < 2:
                assert controller.busy(), exp.error
                await asyncio.sleep(0.02)
        pause = _key()
        paused = await controller.mutate(pause, Action(action="pause"), rid)
        assert paused["status"] == "paused" and paused["sample"]["waiting"] >= 2
        before = sum(e["kind"] == "arrival" for e in exp.events)
        await asyncio.sleep(0.12)
        same = await controller.mutate(pause, Action(action="pause"), rid)
        assert same["elapsed_ms"] == paused["elapsed_ms"]
        assert before == sum(e["kind"] == "arrival" for e in exp.events)
        with pytest.raises(HTTPException) as duplicate:
            await controller.mutate(_key(), spec)
        assert duplicate.value.status_code == 409
        resumed = await controller.mutate(_key(), Action(action="resume"), rid)
        assert resumed["status"] == "running"
        await controller.mutate(_key(), Action(action="pause"), rid)
        stopped = await controller.mutate(_key(), Action(action="stop"), rid)
        assert stopped["status"] == "stopping"
    finally:
        await controller.shutdown()
    final = await controller.state(rid)
    assert final["status"] == "stopped"
    audit = final["consistency"]
    assert audit["live_processes"] == 0 and not audit["cleanup_errors"]
    assert audit["released"]["active_leases"] == audit["released"]["active_requests"] == 0
    assert final["sample"]["waiting"] == final["sample"]["inflight"] == 0
    assert audit["unique_requests"] <= before < audit["planned"]
    assert audit["cleared"] and audit["abandoned"] >= 2
    dropped = [e["detail"] for e in exp.events if e["kind"] == "abandoned"]
    assert len(dropped) == 1
    assert dropped[0]["count"] == len(set(dropped[0]["request_ids"])) == audit["abandoned"]
    assert Archive(tmp_path).load(rid) == final


async def test_completed_run_ledger_reentry_and_reopen(tmp_path: Path) -> None:
    controller = Controller(tmp_path)
    spec = Config(
        nodes=1,
        count=3,
        rate=10,
        concurrency=2,
        input_tokens=4,
        output_tokens=2,
        profile="fast",
        timeout_ms=10000,
    )
    key = _key()
    try:
        initial = await controller.mutate(key, spec)
        rid = initial["run_id"]
        assert controller.runner
        await asyncio.wait_for(asyncio.shield(controller.runner), 30)
        final = await controller.mutate(key, spec)
        assert final["status"] == "completed", final.get("error")
        assert final["run_id"] == rid and not controller.busy()
        assert final["metrics"]["ok"] == 3
        audit = final["consistency"]
        assert audit["ok"] and audit["unique_requests"] == audit["planned"] == 3
        assert audit["final"]["active_leases"] == 1
        released = audit["released"]
        assert released["usage_rows"] == 3
        assert (
            released["active_leases"] == released["active_requests"] == audit["live_processes"] == 0
        )
    finally:
        await controller.shutdown()
    reopened = Controller(tmp_path)
    assert await reopened.state(rid) == final
    rows = reopened.archive.events(rid)
    assert len(rows) == final["watermark"]
    done = [e["detail"] for e in rows if e["kind"] == "request"]
    assert len({r["trace_id"] for r in done if r["trace_id"]}) == 3
    assert [e["detail"] for e in rows if e["kind"] == "consistency"] == [audit]


async def test_event_budget_exhaustion_cannot_bypass_teardown(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store = Archive(tmp_path)
    run = Experiment(Config(count=1), store)
    store.create(run.state(), run.items)
    close = Fleet.close
    closed = []

    async def exhaust(exp: Experiment) -> None:
        for i in range(2):
            exp.emit("sample", dict(index=i))

    async def observe_cleanup(fleet: Fleet) -> dict[str, object]:
        audit = await close(fleet)
        closed.append(audit)
        return audit

    monkeypatch.setattr(experiment, "MAX_EVENTS", 1)
    monkeypatch.setattr(Experiment, "_drive", exhaust)
    monkeypatch.setattr(Fleet, "close", observe_cleanup)
    await run.execute()
    assert len(closed) == 1 and closed[0]["live_processes"] == 0
    saved = store.load(run.run_id)
    assert saved["status"] == "failed" and saved["error"]
    assert saved["watermark"] == len(store.events(run.run_id)) == 1


async def test_overlapping_network_faults_delay_individual_health_confirmation(
    tmp_path: Path,
) -> None:
    from storm.config import Fault

    config = Config(
        count=9,
        rate=4,
        faults=[
            Fault(kind="latency", replica_id="r1", at_ms=0, duration_ms=200),
            Fault(kind="disconnect", replica_id="r1", at_ms=0, duration_ms=750),
        ],
    )
    archive = Archive(tmp_path)
    run = Experiment(config, archive)
    archive.create(run.state(), run.items)
    await asyncio.wait_for(run.execute(), timeout=45)
    events = archive.events(run.run_id)
    assert run.status == "completed" and run.consistency and run.consistency["ok"]
    faults = {e["detail"]["fault_id"] for e in events if e["kind"] == "fault"}
    deferred = [e for e in events if e["kind"] == "heal"]
    final = [e for e in events if e["kind"] == "recovery"]
    assert len(deferred) == 1 and not deferred[0]["detail"]["verified"]
    assert len(final) == 2 and {e["detail"]["fault_id"] for e in final} == faults
    assert all(e["seq"] > deferred[0]["seq"] for e in final)
    assert all(e["detail"]["verified"] and e["detail"]["audit"]["ok"] for e in final)
    assert final[0]["detail"]["fault_id"] == deferred[0]["detail"]["fault_id"]
    assert final[0]["detail"]["recovery_ms"] >= final[1]["detail"]["recovery_ms"]


async def test_failed_health_batch_cannot_be_confirmed_by_unrelated_fault(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from typing import Any

    from storm.bridge import MiniBridge
    from storm.config import Fault
    from storm.network import Network

    run = Experiment(Config(nodes=1, count=1), Archive(tmp_path / "runs"))
    async with Network() as network, MiniBridge(tmp_path, run.emit, nodes=1) as bridge:
        fleet = Fleet(run.config, bridge, network, None, run.emit)
        try:
            await fleet.scale(1)
            target = fleet.members["r1"]
            spec = Fault(kind="latency", replica_id="r1", duration_ms=200)
            target.faults.update(first="latency", second="latency")
            await fleet.inject(spec, "first", [target], fleet.samples())
            original = bridge.audit

            async def failed_verification() -> dict[str, Any]:
                result = await original()
                if not target.faults:
                    result["ok"] = False
                return result

            with monkeypatch.context() as patch:
                patch.setattr(bridge, "audit", failed_verification)
                await fleet.inject(spec, "second", [target], fleet.samples())
            target.faults["later"] = "latency"
            await fleet.inject(spec, "later", [target], fleet.samples())
            recovered = [e["detail"]["fault_id"] for e in run.events if e["kind"] == "recovery"]
            assert recovered == ["later"]
            assert not fleet.pending_health and fleet.recoveries == 1
        finally:
            await fleet.close()
