"""Check STORM's isolated on-disk journal, retention and portable exports."""

import csv
import hashlib
import io
import json
import zipfile
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from core.event_journal import Event
from storm import archive
from storm.archive import FORMAT, Archive, digest
from storm.traffic import plan

RID = "a" * 32


def _state(rid: str = RID, status: str = "running", age: int = 0) -> dict[str, Any]:
    return dict(
        format=FORMAT,
        run_id=rid,
        experiment_id="exp-1",
        created_at=(datetime.now(UTC) - timedelta(seconds=age)).isoformat(),
        preset="01",
        policy="pack",
        status=status,
        elapsed_ms=100,
        load_hash=digest(plan({"count": 1})),
        metrics={},
        consistency={"ok": True},
        watermark=0,
    )


def _event(seq: int, kind: str = "sample", **detail: Any) -> Event:
    return Event(
        stream=RID,
        kind=kind,
        key=str(seq),
        observed_at=datetime.now(UTC),
        payload=dict(seq=seq, at_ms=seq, kind=kind, detail=detail),
    )


def _init(root: Path, status: str = "running") -> tuple[Archive, dict[str, Any]]:
    store = Archive(root)
    state = _state(status=status)
    store.create(state, plan({"count": 1}))
    return store, state


def test_lifecycle_updates_listing_and_restart_marks_interruption(tmp_path: Path) -> None:
    store, state = _init(tmp_path)
    with pytest.raises(ValueError):
        store.export(RID, "json")
    store.flush(state | dict(status="paused", watermark=1), [_event(1)])
    assert store.listing()[0]["status"] == "paused"
    reopened = Archive(tmp_path)
    saved = reopened.load(RID)
    assert saved["status"] == "interrupted" and saved["consistency"] is None
    assert Archive(tmp_path).load(RID) == saved
    assert json.loads(reopened.export(RID, "json"))["events"][0]["seq"] == 1


def test_complete_pages_idempotence_and_atomic_conflict(tmp_path: Path) -> None:
    store, state = _init(tmp_path)
    first = _event(1)
    store.flush(state | dict(watermark=1), [first])
    store.flush(state | dict(watermark=1), [first])
    with pytest.raises(ValueError):
        store.flush(state | dict(watermark=2), [_event(2), _event(1, changed=True)])
    assert store.events(RID) == [first.payload]
    tail = [_event(i) for i in range(2, 2003)]
    store.flush(state | dict(status="completed", watermark=2002), tail)
    assert [row["seq"] for row in Archive(tmp_path).events(RID)] == list(range(1, 2003))


@pytest.mark.parametrize(("watermark", "seqs"), [(2, [1]), (1, [1, 2]), (2, [1, 3])])
def test_reject_incomplete_or_inconsistent_terminal_journal(
    tmp_path: Path, watermark: int, seqs: list[int]
) -> None:
    store, state = _init(tmp_path)
    store.flush(state | dict(status="completed", watermark=watermark), [_event(i) for i in seqs])
    with pytest.raises(ValueError):
        store.export(RID, "json")


def test_recover_committed_events_after_interrupted_checkpoint(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, state = _init(tmp_path)

    def fail(path: Path, data: bytes) -> None:
        raise OSError("checkpoint interrupted")

    with monkeypatch.context() as m:
        m.setattr(archive, "_replace", fail)
        with pytest.raises(OSError):
            store.flush(state | dict(watermark=1, status="completed"), [_event(1)])
    assert store.listing()[0]["status"] == "running"
    restored = Archive(tmp_path)
    assert restored.load(RID)["status"] == "interrupted"
    assert [row["seq"] for row in restored.events(RID)] == [1]


def test_export_contents_and_original_load_checksum(tmp_path: Path) -> None:
    store, state = _init(tmp_path)
    rows = [
        _event(1),
        _event(2, "request", request_id="req-1", job_id="-1", status=200, itl_ms=[4, 7], tokens=3),
    ]
    store.flush(state | dict(status="completed", watermark=2), rows)
    with zipfile.ZipFile(io.BytesIO(store.export(RID, "zip"))) as data:
        manifest = data.read("SHA256SUMS").decode().splitlines()
        expected = {
            name: hashlib.sha256(data.read(name)).hexdigest()
            for name in data.namelist()
            if name != "SHA256SUMS"
        }
        assert {line.split()[1]: line.split()[0] for line in manifest} == expected
        assert data.read("evidence.json") == store.export(RID, "json")
        assert data.read("requests.csv") == store.export(RID, "csv")
        table = list(csv.DictReader(io.StringIO(data.read("requests.csv").decode("utf-8-sig"))))
        assert len(table) == 1 and table[0]["run_id"] == RID and table[0]["job_id"] == "'-1"
        assert json.loads(table[0]["itl_ms"]) == [4, 7]
        assert len(data.read("aiperf.jsonl").splitlines()) == 1
    (tmp_path / RID / "load.json").write_bytes(b"[]")
    with pytest.raises(ValueError):
        store.export(RID, "zip")


def test_retention_respects_age_active_and_unmanaged_siblings(tmp_path: Path) -> None:
    store = Archive(tmp_path)
    items = plan({"count": 1})
    store.create(_state("a" * 32, "completed", 300), items)
    store.create(_state("b" * 32, "completed", 200), items)
    store.create(_state("c" * 32, "completed", 100), items)
    assert store.prune(2) == 1 and not (tmp_path / ("a" * 32)).exists()
    other = tmp_path / ("b" * 32) / "keep.txt"
    other.write_text("unmanaged", encoding="utf-8")
    store.create(_state("d" * 32, "running", 9 * 86400), items)
    store.create(_state("e" * 32, "completed", 9 * 86400), items)
    assert store.prune(40) == 1 and not (tmp_path / ("e" * 32)).exists()
    assert store.prune(0) == 1
    assert other.read_text(encoding="utf-8") == "unmanaged"
    assert store.load("d" * 32)["status"] == "running"


def test_invalid_or_mismatched_checkpoint_isolated(tmp_path: Path) -> None:
    store, _ = _init(tmp_path, "completed")
    for rid in ("invalid", "A" * 32, "../" + RID):
        with pytest.raises(KeyError):
            store.load(rid)
    for key, value in (("b", b"{"), ("c", (tmp_path / RID / "state.json").read_bytes())):
        folder = tmp_path / (key * 32)
        folder.mkdir()
        (folder / "state.json").write_bytes(value)
    restored = Archive(tmp_path)
    assert restored.unreadable == 2 and list(restored.index) == [RID]


def test_refuse_linked_load(tmp_path: Path) -> None:
    store, _ = _init(tmp_path, "completed")
    directory = tmp_path / RID
    # All paths and contents are disposable fixtures inside the same private test root.
    (tmp_path / "duplicate").hardlink_to(directory / "load.json")
    with pytest.raises((OSError, ValueError, KeyError)):
        store.export(RID, "json")


def test_refuse_linked_checkpoint_staging_file(tmp_path: Path) -> None:
    store, state = _init(tmp_path, "completed")
    directory = tmp_path / RID
    sibling = tmp_path / "untouched"
    sibling.write_bytes(b"original")
    (directory / "state.new").hardlink_to(sibling)
    with pytest.raises((OSError, ValueError, KeyError)):
        store.flush(state, [])
    assert sibling.read_bytes() == b"original"


def test_lost_first_page_is_never_exported_as_a_complete_run(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    store, state = _init(tmp_path)
    monkeypatch.setattr(archive, "MAX_EVENTS", 2)
    batch = [_event(i) for i in range(1, 4)]
    terminal = state | dict(status="completed", watermark=3)
    with pytest.raises(ValueError, match="capacity"):
        store.flush(terminal, batch)
    assert store.load(RID) == state and not store.events(RID)
    # Recreate a checkpoint written before the admission guard. The capped
    # journal evicts the first row, so export must still fail closed.
    archive._journal(tmp_path / RID).append(batch)
    archive._replace(tmp_path / RID / "state.json", archive.canonical(terminal))
    with pytest.raises(ValueError, match="archive incomplete"):
        store.events(RID)
    with pytest.raises(ValueError):
        store.export(RID, "json")
