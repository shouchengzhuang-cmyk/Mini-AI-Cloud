"""Run-scoped durable journal and bounded, portable evidence.

One STORM process owns the root. SQLite contains immutable observations. A small
atomic checkpoint holds the config and the last measured state for fast listing.
"""

from __future__ import annotations

import csv
import hashlib
import io
import json
import os
import platform
import re
import sys
import time
import zipfile
from collections.abc import Callable
from datetime import UTC, datetime
from functools import cache, wraps
from pathlib import Path
from threading import RLock
from typing import Any

from core.event_journal import Event, EventJournal
from storm.traffic import aiperf_jsonl

Record = dict[str, Any]
ACTIVE = {"starting", "running", "paused", "stopping"}
FORMAT = "storm.1"
MAX_RUNS = 40
TTL_DAYS = 7
MAX_EVENTS = 12_000
FIELDS = (
    "run_id",
    "experiment_id",
    "created_at",
    "preset",
    "policy",
    "status",
    "elapsed_ms",
    "load_hash",
    "metrics",
)


def summary(state: Record) -> Record:
    result = {k: state[k] for k in FIELDS}
    if "observation_ms" in state:
        result["observation_ms"] = state["observation_ms"]
    return result


def canonical(value: Any) -> bytes:
    return json.dumps(
        value, ensure_ascii=False, allow_nan=False, sort_keys=True, separators=(",", ":")
    ).encode()


def digest(value: Any) -> str:
    return hashlib.sha256(canonical(value)).hexdigest()


def _replace(file: Path, data: bytes) -> None:
    tmp = file.with_suffix(".new")
    if any(x.is_symlink() or (x.exists() and x.stat().st_nlink != 1) for x in (tmp, file)):
        raise ValueError("unsafe checkpoint path")
    with tmp.open("wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    # Win32 readers without FILE_SHARE_DELETE (e.g. a brief file index scan)
    # may block a rename. Keep the last sealed checkpoint until replacement.
    for delay in (0.01, 0.03, 0.1, 0.25, 0):
        try:
            os.replace(tmp, file)
            return
        except PermissionError:
            if not delay or os.name != "nt":
                raise
            time.sleep(delay)


def _journal(directory: Path) -> EventJournal:
    # Expire whole runs first, never age individual events out of a visible run.
    return EventJournal(
        directory / "journal.sqlite3", capacity=MAX_EVENTS, retention_seconds=(TTL_DAYS + 1) * 86400
    )


def _id(run_id: str) -> str:
    if not re.fullmatch("[a-f0-9]{32}", run_id):
        raise KeyError("invalid run")
    return run_id


def _serialized[**P, T](operation: Callable[P, T]) -> Callable[P, T]:
    @wraps(operation)
    def guarded(*args: P.args, **kwargs: P.kwargs) -> T:
        owner = args[0]
        if not isinstance(owner, Archive):
            raise TypeError("expected archive")
        with owner._io:
            return operation(*args, **kwargs)

    return guarded


class Archive:
    def __init__(self, root: Path):
        self._io = RLock()
        self.root = root
        self.root.mkdir(parents=True, exist_ok=True, mode=0o700)
        self.index: dict[str, Record] = {}
        self.unreadable = 0
        for directory in self.root.iterdir():
            if not re.fullmatch("[a-f0-9]{32}", directory.name):
                continue
            try:
                state = self.load(directory.name)
                if state["status"] in ACTIVE:
                    state["status"] = "interrupted"
                    state["error"] = "实验进程意外退出, 保留最后一次持久化观测"
                    state["consistency"] = None
                    _replace(directory / "state.json", canonical(state))
                self.index[directory.name] = summary(state)
            except (KeyError, ValueError, TypeError, OSError):
                self.unreadable += 1
        self.prune(MAX_RUNS)

    @_serialized
    def quarantine(self, run_id: str) -> None:
        if self.index.pop(run_id, None) is not None:
            self.unreadable += 1

    def listing(self) -> list[Record]:
        return sorted(self.index.copy().values(), key=lambda s: s["created_at"], reverse=True)

    @_serialized
    def load(self, run_id: str) -> Record:
        directory = self.root / _id(run_id)
        path = directory / "state.json"
        if (
            directory.is_symlink()
            or directory.is_junction()
            or path.is_symlink()
            or not path.is_file()
            or path.stat().st_nlink != 1
            or path.stat().st_size > 2_000_000
        ):
            raise KeyError("run missing")
        state = json.loads(path.read_bytes())
        if (
            not isinstance(state, dict)
            or state.get("format") != FORMAT
            or state.get("run_id") != run_id
        ):
            raise ValueError("invalid STORM checkpoint")
        datetime.fromisoformat(state["created_at"])
        return state

    @_serialized
    def create(self, state: Record, items: list[Record]) -> None:
        self.prune(MAX_RUNS - 1)
        rid = state["run_id"]
        directory = self.root / _id(rid)
        directory.mkdir(mode=0o700)
        _replace(directory / "load.json", canonical(items))
        self.flush(state, [])

    @_serialized
    def flush(self, state: Record, batch: list[Event]) -> None:
        directory = self.root / _id(state["run_id"])
        if directory.is_symlink() or directory.is_junction():
            raise ValueError("invalid archive path")
        if not 0 <= state.get("watermark", 0) <= MAX_EVENTS:
            raise ValueError("checkpoint exceeds journal capacity")
        if batch:
            _journal(directory).append(batch)
        _replace(directory / "state.json", canonical(state))
        self.index[state["run_id"]] = summary(state)

    @_serialized
    def events(self, rid: str) -> list[Record]:
        state = self.load(rid)
        journal = _journal(self.root / rid)
        before = None
        result: list[Record] = []
        while True:
            rows = journal.read(rid, before=before, limit=2000)
            if not rows:
                break
            result.extend(e.payload for e in rows)
            before = min(e.seq for e in rows)
            if len(rows) < 2000:
                break
        result.sort(key=lambda e: e["seq"])
        sealed = state["status"] not in ACTIVE and state["status"] != "interrupted"
        if (
            (sealed and len(result) != state.get("watermark", 0))
            or len(result) < state.get("watermark", 0)
            or any(e["seq"] != i for i, e in enumerate(result, 1))
        ):
            raise ValueError("archive incomplete")
        return result

    @_serialized
    def prune(self, retain: int) -> int:
        dropped = 0
        for i, entry in enumerate(self.listing()):
            age = time.time() - datetime.fromisoformat(entry["created_at"]).timestamp()
            if i < retain and age < TTL_DAYS * 86400:
                continue
            rid = entry["run_id"]
            try:
                state = self.load(rid)
            except (OSError, ValueError, KeyError, TypeError):
                self.unreadable += 1
                self.index.pop(rid, None)
                continue
            if state["status"] in ACTIVE:
                continue
            directory = self.root / rid
            allowed = {
                "state.json",
                "state.new",
                "load.json",
                "load.new",
                "journal.sqlite3",
                "journal.sqlite3-wal",
                "journal.sqlite3-shm",
                "journal.sqlite3-journal",
            }
            paths = list(directory.iterdir())
            if any(p.name not in allowed or p.is_symlink() or not p.is_file() for p in paths):
                continue
            for p in sorted(paths, key=lambda p: p.name == "state.json"):
                p.unlink(missing_ok=True)
            directory.rmdir()
            self.index.pop(rid)
            dropped += 1
        return dropped

    @_serialized
    def export(self, rid: str, fmt: str) -> bytes:
        state = self.load(rid)
        if state["status"] in ACTIVE:
            raise ValueError("等待本轮归档完成")
        events = self.events(rid)
        path = self.root / rid / "load.json"
        if (
            path.is_symlink()
            or not path.is_file()
            or path.stat().st_nlink != 1
            or path.stat().st_size > 2_000_000
        ):
            raise ValueError("unsafe load manifest")
        items = json.loads(path.read_bytes())
        if digest(items) != state["load_hash"]:
            raise ValueError("load checksum mismatch")
        return evidence(state, items, events, fmt)


@cache
def implementation_digest() -> str:
    # Source checkouts can be offline, detached, or without Git metadata.
    # Text mode normalizes CRLF, and no source text or absolute path is exported.
    root = Path(__file__).resolve().parent
    return digest(
        {
            file.name: file.read_text(encoding="utf8")
            for file in root.glob("*.py")
            if file.is_file() and not file.is_symlink()
        }
    )


def environment() -> Record:
    return {
        "platform": platform.system(),
        "arch": platform.machine(),
        "python": sys.version.split()[0],
        "clock": "perf_counter",
        "clock_scope": "storm_observer",
        "gateway_trace_clock": "monotonic",
        "clock_resolution_ns": round(time.get_clock_info("perf_counter").resolution * 1e9, 3),
        "mini_base": "bb1ade67389d657b17fcfb8ecac32b1246f64f06",
        "observatory_base": "b8fd7f538d1dcd5231b3fb0c279035bd3b8fbcbc",
        "schema": FORMAT,
        "source": "local_simulation",
        "storm_sources_sha256": implementation_digest(),
        "recorded_at": datetime.now(UTC).isoformat(),
    }


def _csv_safe(item: Any) -> str:
    if item is None:
        return ""
    value = str(item)
    if value.lstrip().startswith(("=", "+", "-", "@")):
        return "'" + value
    return value


def evidence(state: Record, items: list[Record], events: list[Record], fmt: str) -> bytes:
    raw = canonical({"run": state, "load": items, "events": events})
    if fmt == "json":
        return raw
    csv_out = io.StringIO(newline="")
    writer = csv.writer(csv_out)
    fields = (
        "request_id",
        "trace_id",
        "job_id",
        "worker_id",
        "replica_id",
        "tenant",
        "status",
        "error",
        "ttft_ms",
        "tpot_ms",
        "e2e_ms",
        "queue_ms",
        "tokens",
    )
    writer.writerow(["experiment_id", "run_id", "seq", "at_ms", *fields, "itl_ms"])
    for e in events:
        if e["kind"] == "request":
            row = e["detail"]
            writer.writerow(
                [
                    _csv_safe(state["experiment_id"]),
                    state["run_id"],
                    e["seq"],
                    e["at_ms"],
                    *(_csv_safe(row.get(k)) for k in fields),
                    json.dumps(row.get("itl_ms", [])),
                ]
            )
    table = csv_out.getvalue().encode("utf-8-sig")
    if fmt == "csv":
        return table
    if fmt != "zip":
        raise ValueError("unknown format")
    files = {
        "evidence.json": raw,
        "requests.csv": table,
        "aiperf.jsonl": aiperf_jsonl(items).encode(),
        "README.txt": (
            b"STORM 1 | Local simulated inference only.\n"
            b"evidence.json: measured events, planned load, configuration and origins.\n"
            b"aiperf.jsonl: synthetic chat payloads only. Arrival times and tenants are in load.\n"
            b"Re-execution does not reproduce OS, network or fault timing.\n"
            b"PAI-derived jobs: see run.atlas.provenance and docs/storm-atlas.md.\n"
        ),
    }
    files["SHA256SUMS"] = "".join(
        f"{hashlib.sha256(v).hexdigest()}  {k}\n" for k, v in sorted(files.items())
    ).encode()
    out = io.BytesIO()
    with zipfile.ZipFile(out, "w", zipfile.ZIP_DEFLATED) as archive:
        for name, content in files.items():
            archive.writestr(name, content)
    return out.getvalue()
