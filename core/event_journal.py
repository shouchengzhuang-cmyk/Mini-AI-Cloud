"""SQLite WAL-backed durable event journal shared by Mini and STORM."""

from __future__ import annotations

import json
import math
import os
import sqlite3
import stat
import time
from collections.abc import Sequence
from contextlib import closing
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path

__all__ = ["Event", "EventJournal"]

_APPLICATION_ID = 0x434D454A  # "CMEJ"
_SCHEMA_NAME = "convergence.event_journal"
_SCHEMA_VERSION = 1
_MAX_PAYLOAD_BYTES = 64 * 1024
_MAX_PAYLOAD_DEPTH = 64
_MAX_READ_LIMIT = 2000
_NS_PER_SECOND = 1_000_000_000

_CREATE_SCHEMA_SQL = (
    """
    CREATE TABLE journal_meta (
        key TEXT PRIMARY KEY,
        value TEXT NOT NULL
    ) WITHOUT ROWID
    """,
    """
    CREATE TABLE events (
        seq INTEGER PRIMARY KEY AUTOINCREMENT,
        stream TEXT NOT NULL,
        kind TEXT NOT NULL,
        key TEXT NOT NULL,
        observed_at TEXT NOT NULL,
        payload_json TEXT NOT NULL,
        written_at INTEGER NOT NULL,
        UNIQUE (stream, key)
    )
    """,
    "CREATE INDEX idx_events_stream_seq ON events (stream, seq DESC)",
    "CREATE INDEX idx_events_stream_kind_seq ON events (stream, kind, seq DESC)",
    "CREATE INDEX idx_events_written_at ON events (written_at)",
)


def _is_plain_int(value: object) -> bool:
    return isinstance(value, int) and not isinstance(value, bool)


def _validate_non_empty_str(value: object, field_name: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 512:
        raise ValueError(f"{field_name} must be a non-empty str")
    return value


def _validate_observed_at(value: object) -> datetime:
    if not isinstance(value, datetime):
        raise ValueError("observed_at must be a timezone-aware datetime")
    if value.tzinfo is None or value.utcoffset() is None:
        raise ValueError("observed_at must be timezone-aware")
    return value


def _validate_json_value(value: object, depth: int) -> None:
    if depth > _MAX_PAYLOAD_DEPTH:
        raise ValueError("payload exceeds maximum nesting depth")
    if value is None or isinstance(value, (bool, int, str)):
        return
    if isinstance(value, float):
        if not math.isfinite(value):
            raise ValueError("payload float values must be finite")
        return
    if isinstance(value, list):
        for item in value:
            _validate_json_value(item, depth + 1)
        return
    if isinstance(value, dict):
        for key, item in value.items():
            if not isinstance(key, str):
                raise ValueError("payload object keys must be str")
            _validate_json_value(item, depth + 1)
        return
    raise ValueError(f"unsupported payload value type: {type(value).__name__}")


def _serialize_payload(payload: object) -> str:
    if not isinstance(payload, dict):
        raise ValueError("payload must be a dict[str, object]")
    _validate_json_value(payload, 0)
    encoded = json.dumps(
        payload,
        ensure_ascii=False,
        separators=(",", ":"),
        sort_keys=True,
        allow_nan=False,
    )
    if len(encoded.encode("utf-8")) > _MAX_PAYLOAD_BYTES:
        raise ValueError(f"payload exceeds {_MAX_PAYLOAD_BYTES} bytes")
    return encoded


def _deserialize_payload(payload_json: str) -> dict[str, object]:
    loaded: object = json.loads(payload_json)
    if not isinstance(loaded, dict):
        raise ValueError("corrupted journal payload: expected JSON object")
    return loaded


def _check_regular_unlinked_file(path: Path) -> os.stat_result | None:
    try:
        st = os.lstat(path)
    except FileNotFoundError:
        return None
    if stat.S_ISLNK(st.st_mode):
        raise OSError(f"refusing symlink path: {path}")
    if not stat.S_ISREG(st.st_mode):
        raise OSError(f"refusing non-regular file path: {path}")
    if st.st_nlink > 1:
        raise OSError(f"refusing hard-linked path: {path}")
    return st


@dataclass(frozen=True)
class Event:
    """Immutable journal event record."""

    stream: str
    kind: str
    key: str
    observed_at: datetime
    payload: dict[str, object]
    seq: int = 0

    def __post_init__(self) -> None:
        _validate_non_empty_str(self.stream, "stream")
        _validate_non_empty_str(self.kind, "kind")
        _validate_non_empty_str(self.key, "key")
        _validate_observed_at(self.observed_at)
        if not isinstance(self.payload, dict):
            raise ValueError("payload must be a dict[str, object]")
        if not _is_plain_int(self.seq) or self.seq < 0:
            raise ValueError("seq must be a non-negative int")


class EventJournal:
    """Durable, multi-process SQLite WAL event journal with bounded retention."""

    def __init__(
        self,
        path: Path,
        *,
        capacity: int = 200000,
        retention_seconds: int = 604800,
    ) -> None:
        if not isinstance(path, Path):
            raise ValueError("path must be a Path")
        if not path.name:
            raise ValueError("path must refer to a file")
        if not _is_plain_int(capacity) or capacity <= 0:
            raise ValueError("capacity must be a positive int")
        if not _is_plain_int(retention_seconds) or retention_seconds <= 0:
            raise ValueError("retention_seconds must be a positive int")
        self._path = path.absolute()
        self._capacity = capacity
        self._ttl_ns = retention_seconds * _NS_PER_SECOND

    def append(self, events: Sequence[Event]) -> None:
        """All or nothing, including conflicts within a single batch."""
        prepared = [
            (
                e.stream,
                e.kind,
                e.key,
                e.observed_at.astimezone(UTC).isoformat(),
                _serialize_payload(e.payload),
            )
            for e in events
        ]
        if not prepared:
            return
        if self._check_paths() is None:
            self._create_empty_file_if_missing()
        with closing(self._open()) as conn:
            # SQLite serializes concurrent first writers even before WAL is enabled.
            if not self._page_count(conn):
                self._initialize(conn)
            self._enable_wal(conn)
            with conn:
                conn.execute("BEGIN IMMEDIATE")
                self._verify_schema(conn)
                now = time.time_ns()
                conn.execute("DELETE FROM events WHERE written_at < ?", (now - self._ttl_ns,))
                for stream, kind, key, at, data in prepared:
                    result = conn.execute(
                        """INSERT INTO events(stream,kind,key,observed_at,payload_json,written_at)
                        VALUES (?,?,?,?,?,?) ON CONFLICT(stream,key) DO NOTHING""",
                        (stream, kind, key, at, data, now),
                    )
                    if result.rowcount == 0:
                        previous = conn.execute(
                            """SELECT kind,observed_at,payload_json FROM events
                            WHERE stream=? AND key=?""",
                            (stream, key),
                        ).fetchone()
                        if previous != (kind, at, data):
                            raise ValueError("event idempotency conflict")
                # seq is monotonic but purge and retries may leave holes.
                if conn.execute("SELECT max(seq) FROM events").fetchone()[0] > self._capacity:
                    self._enforce_capacity(conn)

    def read(
        self, stream: str, *, before: int | None = None, limit: int = 60, kind: str | None = None
    ) -> list[Event]:
        """A stable, exclusive cursor, with the selected page in ingest order."""
        _validate_non_empty_str(stream, "stream")
        if not _is_plain_int(limit) or not 1 <= limit <= _MAX_READ_LIMIT:
            raise ValueError("invalid read limit")
        if before is not None and (not _is_plain_int(before) or not 1 <= before <= 2**63 - 1):
            raise ValueError("invalid cursor")
        clauses = ["stream=?", "written_at>=?"]
        params: list[object] = [stream, time.time_ns() - self._ttl_ns]
        if kind is not None:
            clauses.append("kind=?")
            params.append(_validate_non_empty_str(kind, "kind"))
        if before is not None:
            clauses.append("seq<?")
            params.append(before)
        if self._check_paths() is None:
            return []
        with closing(self._open(read=True)) as conn:
            if not self._page_count(conn):
                return []
            self._verify_schema(conn)
            rows = conn.execute(
                "SELECT stream,kind,key,observed_at,payload_json,seq FROM events WHERE "
                + " AND ".join(clauses)
                + " ORDER BY seq DESC LIMIT ?",
                [*params, limit],
            ).fetchall()
        return [
            Event(s, k, uid, datetime.fromisoformat(at), _deserialize_payload(data), seq)
            for s, k, uid, at, data, seq in reversed(rows)
        ]

    def purge(self, stream: str) -> int:
        """Only a trusted local caller can remove a whole named stream."""
        _validate_non_empty_str(stream, "stream")
        if self._check_paths() is None:
            return 0
        with closing(self._open()) as conn, conn:
            if not self._page_count(conn):
                return 0
            conn.execute("BEGIN IMMEDIATE")
            self._verify_schema(conn)
            return conn.execute("DELETE FROM events WHERE stream=?", (stream,)).rowcount

    def _open(self, *, read: bool = False) -> sqlite3.Connection:
        uri = self._path.absolute().as_uri() + ("?mode=ro" if read else "?mode=rw")
        conn = sqlite3.connect(uri, timeout=1.0, uri=True)
        try:
            self._check_paths()
            conn.execute("PRAGMA trusted_schema=OFF")
            if self._page_count(conn):
                self._verify_schema(conn)
            return conn
        except BaseException:
            conn.close()
            raise

    @staticmethod
    def _enable_wal(conn: sqlite3.Connection) -> None:
        if conn.execute("PRAGMA journal_mode").fetchone()[0].lower() == "wal":
            return
        # Concurrent first writers upgrading the journal can get SQLITE_BUSY
        # immediately, even with a configured busy timeout.
        deadline = time.monotonic() + 1
        while True:
            try:
                if conn.execute("PRAGMA journal_mode=WAL").fetchone()[0].lower() != "wal":
                    raise sqlite3.OperationalError("WAL unavailable")
                return
            except sqlite3.OperationalError as exc:
                if (
                    getattr(exc, "sqlite_errorcode", None)
                    not in (sqlite3.SQLITE_BUSY, sqlite3.SQLITE_LOCKED)
                    or time.monotonic() >= deadline
                ):
                    raise
                time.sleep(0.015)

    def _initialize(self, conn: sqlite3.Connection) -> None:
        with conn:
            conn.execute("BEGIN IMMEDIATE")
            # A first write lock can already allocate SQLite page 1.
            if conn.execute("SELECT 1 FROM sqlite_schema LIMIT 1").fetchone():
                self._verify_schema(conn)
                return
            for ddl in _CREATE_SCHEMA_SQL:
                conn.execute(ddl)
            conn.executemany(
                "INSERT INTO journal_meta(key,value) VALUES (?,?)",
                [("schema", _SCHEMA_NAME), ("version", str(_SCHEMA_VERSION))],
            )
            conn.execute(f"PRAGMA application_id={_APPLICATION_ID}")
            conn.execute(f"PRAGMA user_version={_SCHEMA_VERSION}")

    def _sidecar_paths(self) -> tuple[Path, Path, Path]:
        raw = str(self._path)
        return (self._path, Path(f"{raw}-wal"), Path(f"{raw}-shm"))

    def _check_paths(self) -> os.stat_result | None:
        main_path, wal_path, shm_path = self._sidecar_paths()
        main_stat = _check_regular_unlinked_file(main_path)
        _check_regular_unlinked_file(wal_path)
        _check_regular_unlinked_file(shm_path)
        _check_regular_unlinked_file(Path(str(main_path) + "-journal"))
        return main_stat

    def _create_empty_file_if_missing(self) -> None:
        if self._check_paths() is not None:
            return
        flags = os.O_CREAT | os.O_EXCL | os.O_RDWR | getattr(os, "O_NOFOLLOW", 0)
        try:
            fd = os.open(self._path, flags, 0o600)
        except FileExistsError:
            self._check_paths()
            return
        os.close(fd)

    def _page_count(self, conn: sqlite3.Connection) -> int:
        row = conn.execute("PRAGMA page_count").fetchone()
        return int(row[0]) if row is not None else 0

    def _verify_schema(self, conn: sqlite3.Connection) -> None:
        app_row = conn.execute("PRAGMA application_id").fetchone()
        ver_row = conn.execute("PRAGMA user_version").fetchone()
        app_id = int(app_row[0]) if app_row is not None else 0
        user_ver = int(ver_row[0]) if ver_row is not None else 0
        if app_id != _APPLICATION_ID or user_ver != _SCHEMA_VERSION:
            raise ValueError(
                f"refusing unrecognized sqlite file {self._path}: "
                f"application_id={app_id:#x}, user_version={user_ver}"
            )

        tables = {
            row[0]
            for row in conn.execute(
                "SELECT name FROM sqlite_master WHERE type = 'table' "
                "AND name IN ('journal_meta', 'events')"
            ).fetchall()
        }
        if tables != {"journal_meta", "events"}:
            raise ValueError(f"refusing sqlite file with unexpected tables: {self._path}")

        meta = {
            row[0]: row[1] for row in conn.execute("SELECT key, value FROM journal_meta").fetchall()
        }
        if meta.get("schema") != _SCHEMA_NAME or meta.get("version") != str(_SCHEMA_VERSION):
            raise ValueError(f"refusing sqlite file with incompatible metadata: {self._path}")

    def _enforce_capacity(self, conn: sqlite3.Connection) -> None:
        row = conn.execute("SELECT COUNT(*) FROM events").fetchone()
        total = int(row[0]) if row is not None else 0
        excess = total - self._capacity
        if excess <= 0:
            return
        conn.execute(
            """
            DELETE FROM events
            WHERE seq IN (
                SELECT seq FROM events
                ORDER BY seq ASC
                LIMIT ?
            )
            """,
            (excess,),
        )
