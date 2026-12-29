"""The journal is independent from the scheduler, SQLAlchemy and the vendor libraries."""

import os
import sqlite3
import subprocess
import sys
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from core.event_journal import Event, EventJournal

AT = datetime(2026, 1, 1, tzinfo=UTC)


def event(n: int, stream: str = "a") -> Event:
    return Event(
        stream, "metric" if n % 2 else "fault", str(n), AT + timedelta(seconds=n), {"n": n}
    )


def test_atomic_batch_cursor_expiry_and_exact_cleanup(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import core.event_journal as journal

    tick = 10**18
    monkeypatch.setattr(journal.time, "time_ns", lambda: tick)
    path = tmp_path / "journal.sqlite"
    store = EventJournal(path, capacity=4, retention_seconds=10)
    assert store.read("a") == [] and store.purge("a") == 0 and not path.exists()
    path.touch()  # writer died before the first schema transaction
    assert not store.read("a") and store.purge("a") == 0
    store.append([event(1), event(2), event(1), event(3)])
    page = store.read("a", limit=2)
    assert [e.key for e in page] == ["2", "3"]
    assert [e.key for e in store.read("a", before=page[0].seq)] == ["1"]
    assert [e.key for e in store.read("a", kind="metric")] == ["1", "3"]
    with pytest.raises(ValueError, match="conflict"):
        store.append([event(4), Event("a", "other", "2", event(2).observed_at, {"n": 2})])
    assert store.read("a", limit=2) == page
    store.append([event(4), event(5, "b")])
    assert [e.key for e in store.read("a")] == ["2", "3", "4"]
    assert store.purge("b") == 1 and len(store.read("a")) == 3
    tick += 11 * 10**9
    assert not store.read("a")
    store.append([event(1)])
    assert len(store.read("a")) == 1


def test_cross_process_and_overlapping_writers(tmp_path: Path) -> None:
    path = tmp_path / "新目录 #1.sqlite"
    store = EventJournal(path)
    with ThreadPoolExecutor(max_workers=4) as pool:
        list(pool.map(lambda n: store.append([event(n), event(n + 1)]), range(25)))
    assert len(store.read("a")) == 26
    result = subprocess.run(
        [
            sys.executable,
            "-c",
            "from core.event_journal import EventJournal;from pathlib import Path;import sys;"
            "print(len(EventJournal(Path(sys.argv[1])).read('a')))",
            str(path),
        ],
        check=True,
        capture_output=True,
        timeout=30,
    )
    assert result.stdout.strip() == b"26"


def test_no_adoption_of_unrelated_database_and_strict_data(tmp_path: Path) -> None:
    path = tmp_path / "existing.sqlite"
    conn = sqlite3.connect(path)
    conn.execute("CREATE TABLE unrelated(n)")
    conn.close()
    original = path.read_bytes()
    journal = EventJournal(path)
    with pytest.raises(ValueError):
        journal.append([event(1)])
    assert path.read_bytes() == original
    invalid: list[dict[str, object]] = [
        {"large": "x" * 65537},
        {"bad": float("nan")},
        {"oops": b"bad"},
    ]
    for bad in invalid:
        with pytest.raises(ValueError):
            journal.append([Event("x", "y", "z", AT, dict(bad))])
    other = tmp_path / "linked"
    os.link(path, other)
    with pytest.raises(OSError):
        journal.read("a")
