"""Exercise the sampler, fresh API instances and real reservation boundaries."""

import uuid
from pathlib import Path

import pytest
from sqlalchemy import update

from core.database import Database
from models.scheduling import GPUDevice
from tests.unit.test_observatory_evidence import (
    OTHER,
    ROOT,
    _client,
    _node,
    _scheduler,
    _task,
)
from tests.unit.test_observatory_evidence import (
    db as db,
)
from worker import device_metrics as dm
from worker import gpu_inventory as gi
from worker import native_metrics as nm


async def test_reservation_scope_after_restart_and_cursor(
    db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _node(db, "alpha")
    task = await _task(db)
    assert (await _scheduler(db, None).run_once()).placed
    async with db.session() as session, session.begin():
        await session.execute(update(GPUDevice).values(fake=False))
    path = f"{ROOT}/workers/alpha/devices"
    monkeypatch.delenv("MINI_DEVICE_METRICS_DIR", raising=False)
    async with _client(db, None) as client:
        key = (await client.get(path)).json()["items"][0]["device_key"]
        path += f"/{key}/history"
        assert (await client.get(path)).json()["storage"] == "disabled"
    monkeypatch.setenv("MINI_DEVICE_METRICS_DIR", str(tmp_path))
    inventory = gi.parse_nvidia_smi_csv("private-device-alpha-0, 0, test-model, 8192, 4000, 8.0")
    assert len(inventory.devices) == 1
    monkeypatch.setattr(gi.NvidiaSMIInventoryProvider, "discover", lambda self: inventory)
    for load in [0, 45, None]:
        monkeypatch.setattr(
            nm,
            "sample_nvidia",
            lambda key, value=load: (
                {} if value is None else {"source": "nvml", "utilization_pct": value}
            ),
        )
        assert dm.collect("alpha", "nvidia") == int(load is not None)

    async with _client(db, None) as client:
        result = await client.get(path, params={"limit": 2})
        assert result.headers["cache-control"] == "private, no-store"
        assert "private-device" not in result.text
        data = result.json()
        assert data["storage"] == "local"
        first, last = data["items"]
        assert first["device"]["telemetry"]["utilization_pct"] == 45
        assert first["device"]["task_id"] == str(task)
        assert last["device"]["telemetry"] is None
        assert last["device"]["memory_free_mb"] == 4000
        page = (await client.get(path, params={"before": data["next_before"]})).json()
        assert page["next_before"] is None and len(page["items"]) == 1
        assert page["items"][0]["device"]["telemetry"]["utilization_pct"] == 0
        assert (await client.get(path, params={"limit": 257})).status_code == 422
        assert (await client.get(path.replace(key, str(uuid.uuid4())))).status_code == 404
    async with _client(db, None, project=OTHER) as client:
        hidden = await client.get(path)
        assert str(task) not in hidden.text and not any(
            row["device"]["reserved"] for row in hidden.json()["items"]
        )


async def test_corrupt_archive_cannot_block_inventory(
    db: Database, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("MINI_DEVICE_METRICS_DIR", str(tmp_path))
    await _node(db, "alpha")
    dm.history(write=True)
    (tmp_path / "device-history-v1" / "samples.sqlite3").write_bytes(b"invalid file" * 100)
    path = f"{ROOT}/workers/alpha/devices"
    async with _client(db, None) as client:
        key = (await client.get(path)).json()["items"][0]["device_key"]
        history = f"{path}/{key}/history"
        assert (await client.get(history)).json()["storage"] == "disabled"
        async with db.session() as session, session.begin():
            await session.execute(update(GPUDevice).values(fake=False))
        assert (await client.get(history)).json()["storage"] == "unavailable"
        assert (await client.get(path)).status_code == 200
