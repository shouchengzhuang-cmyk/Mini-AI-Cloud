"""CPU-only checks at the private demo controller boundary."""

import sqlite3
import uuid
from contextlib import closing
from contextvars import ContextVar
from datetime import datetime, timedelta
from pathlib import Path

import pytest
from sqlalchemy import func, select
from sqlalchemy.exc import IntegrityError
from sqlalchemy.ext.asyncio import AsyncSession

from models.usage import UsageLedger
from repositories import tasks
from repositories.clock import database_utcnow
from scripts import orbit_runtime
from scripts.orbit_demo import _database, _failure, controller, trace
from scripts.orbit_runtime import BATCH, NODES, DemoClockError
from worker.fake_runtime import FakeComputeRuntime
from worker.runtime import RuntimeHandle


def test_unrecognized_database_is_never_reused(tmp_path: Path) -> None:
    existing = tmp_path / "orbit-demo.sqlite3"
    with closing(sqlite3.connect(existing)) as connection:
        connection.execute("CREATE TABLE unrelated (value TEXT)")
    initial = existing.read_bytes()
    with pytest.raises(ValueError, match="unrelated"):
        _database(tmp_path)
    assert existing.read_bytes() == initial


def test_trace_is_a_stable_projection_with_relative_times() -> None:
    data = trace()
    assert "CC BY 4.0" in data["license"]
    assert data == trace()
    assert data["trace"][0]["arrival_time"] == 0
    assert all(job["arrival_time"] >= 0 and job["duration_seconds"] > 0 for job in data["trace"])


def test_clock_error_cannot_hide_concurrent_execution_failure() -> None:
    clock = DemoClockError()
    group = ExceptionGroup("parallel", [clock, ExceptionGroup("nested", [clock])])
    mixed = ExceptionGroup("parallel", [group, RuntimeError("stale execution")])
    assert _failure(clock) == _failure(group) == {"status": 503, "error": "MINI_CLOCK"}
    assert _failure(mixed) == {"status": 500, "error": "MINI_ExceptionGroup"}


async def test_fake_control_plane_replay_restart_and_rollback(tmp_path: Path) -> None:
    root = tmp_path / "演示 with spaces"
    async with controller(root) as demo:
        snapshot = await demo.command("snapshot", {})
        assert snapshot["source"] == "FAKE_RUNTIME"
        assert len(snapshot["workers"]) == len(NODES)
        assert len(snapshot["tasks"]) == len(BATCH)
        assert all(job["duration_source"] == "demo" for job in snapshot["tasks"])
        assert (await demo.client.get("/api/v1/orbit/snapshot")).status_code == 409
        proposal = {
            "policy": "binpack",
            "expected_version": 0,
            "experiment_id": "demo-restart",
            "snapshot_digest": snapshot["digest"],
            "request_id": str(uuid.uuid4()),
            "confirm": False,
        }
        shadow = await demo.command("shadow", proposal)
        assert len(shadow["decisions"]) == len(BATCH)
        assert shadow["evidence_kind"] == "SHADOW"
        before = await demo.command("replay", {"expected_version": 0})
        change = await demo.command("apply", proposal | {"confirm": True})
        assert change["version"] == 1
    async with controller(root) as restarted:
        assert (await restarted.command("policy", {}))["version"] == 1
        assert await restarted.command("apply", proposal | {"confirm": True}) == change
        with pytest.raises(ValueError, match="Stale"):
            await restarted.command("replay", {"expected_version": 0})
        after = await restarted.command("replay", {"expected_version": 1})
        assert before["workload_digest"] == after["workload_digest"]
        assert (before["policy"], after["policy"]) == ("spread", "binpack")
        for result in (before, after):
            assert result["evidence_kind"] == "FAKE_RUNTIME"
            assert result["completed"] == len(BATCH)
            assert result["active_reservations"] == 0
        restored = await restarted.command(
            "rollback",
            {
                "confirm": True,
                "expected_version": 1,
                "experiment_id": proposal["experiment_id"],
                "snapshot_digest": snapshot["digest"],
                "request_id": str(uuid.uuid4()),
            },
        )
        assert restored["policy"] == "spread" and restored["version"] == 2


async def test_clock_step_rolls_back_only_settlement(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Affect the first finishing coroutine only. Other leases and the host clock stay real.
    rewind = ContextVar("rewind", default=False)
    wait = FakeComputeRuntime.wait
    executions = 0

    async def finish(runtime: FakeComputeRuntime, handle: RuntimeHandle) -> int:
        nonlocal executions
        result = await wait(runtime, handle)
        executions += 1
        if executions == 1:
            rewind.set(True)
        return result

    async def clock(session: AsyncSession) -> datetime:
        now = await database_utcnow(session)
        if rewind.get():
            rewind.set(False)
            return now - timedelta(days=1)
        return now

    monkeypatch.setattr(FakeComputeRuntime, "wait", finish)
    monkeypatch.setattr(tasks, "database_utcnow", clock)
    async with controller(tmp_path) as demo:
        result = await demo.command("replay", {"expected_version": 0})
        assert result["clock_retries"] == 1
        assert result["completed"] == executions == len(BATCH)
        assert result["active_reservations"] == 0
        async with demo.batch.db.session() as session:
            assert await session.scalar(select(func.count()).select_from(UsageLedger)) == len(BATCH)
            assert not await session.scalar(
                select(UsageLedger.id).where(UsageLedger.finished_at < UsageLedger.started_at)
            )


async def test_unrelated_or_persistent_settlement_failure_stops(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    attempts = 0
    constraint = "ck_usage_ledger_nonnegative"

    async def fail(session: AsyncSession) -> None:
        nonlocal attempts
        attempts += 1
        error = sqlite3.IntegrityError(f"CHECK constraint failed: {constraint}")
        raise IntegrityError(None, None, error)

    async with controller(tmp_path) as demo:
        with pytest.raises(IntegrityError):
            await demo.batch._settle(fail)
        assert attempts == 1
        monkeypatch.setattr(orbit_runtime, "CLOCK_GRACE_SECONDS", 0.0)
        constraint = "ck_usage_ledger_period"
        with pytest.raises(DemoClockError):
            await demo.batch._settle(fail)
        assert attempts == 2 and demo.batch.clock_retries == 0
