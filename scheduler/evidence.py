"""Opt-in, bounded observation of the global scheduler's actual candidate ordering."""

import logging
import time
import uuid
from collections import OrderedDict
from collections.abc import Mapping
from dataclasses import dataclass
from datetime import UTC, datetime
from hashlib import sha256
from pathlib import Path
from threading import Lock
from typing import Literal

from pydantic import TypeAdapter
from sqlalchemy import event
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.orm import Session

from models.scheduling import PlacementAttempt
from scheduler.evidence_redis import RedisEvidence
from scheduler.evidence_store import EvidenceStore
from scheduler.policies import Placement, TaskSnapshot, WorkerSnapshot

_LOG = logging.getLogger(__name__)
MAX_WORKERS = 64


@dataclass(frozen=True, slots=True)
class RequestEvidence:
    runtime_type: str
    cpu_millicores: int
    memory_mb: int
    gpu_count: int
    gpu_memory_mb: int
    gpu_model: str | None


@dataclass(frozen=True, slots=True)
class CandidateEvidence:
    worker_id: str
    reason: str | None
    score: tuple[float, ...] | None
    rank: int | None
    cpu_available_millicores: int
    memory_available_mb: int
    gpu_available: int
    running_tasks: int
    concurrency: int


@dataclass(frozen=True, slots=True)
class DecisionSnapshot:
    captured_at: datetime
    policy_version: str
    worker_count: int
    truncated: bool
    request: RequestEvidence
    candidates: tuple[CandidateEvidence, ...]
    policy_revision: int | None = None


def _snapshot(
    task: TaskSnapshot,
    workers: list[WorkerSnapshot],
    ranked: list[Placement],
    rejected: Mapping[str, object],
    policy_revision: int | None = None,
) -> DecisionSnapshot:
    # Keep the winner even when the cluster exceeds our per-decision budget.
    selected = {p.worker_id: (i, p.score) for i, p in enumerate(ranked[:MAX_WORKERS], 1)}
    remaining_rejections = MAX_WORKERS - len(selected)
    rows: list[CandidateEvidence] = []
    for worker in workers:
        rank, score = selected.get(worker.id, (None, None))
        if rank is None:
            if remaining_rejections == 0:
                continue
            reason = str(rejected[worker.id])
            remaining_rejections -= 1
        else:
            reason = None
        rows.append(
            CandidateEvidence(
                worker.id,
                reason,
                score,
                rank,
                worker.cpu_allocatable_millicores - worker.reserved_cpu_millicores,
                worker.memory_allocatable_mb - worker.reserved_memory_mb,
                sum(gpu.healthy and not gpu.allocated for gpu in worker.gpu_devices),
                worker.running_tasks,
                worker.concurrency,
            )
        )
    rows.sort(key=lambda row: row.rank or MAX_WORKERS + 1)
    return DecisionSnapshot(
        captured_at=datetime.now(UTC),
        policy_version="mini.choose_placement/v1",
        policy_revision=policy_revision,
        worker_count=len(workers),
        truncated=len(workers) > MAX_WORKERS,
        request=RequestEvidence(
            task.runtime_type,
            task.cpu_millicores,
            task.memory_mb,
            task.gpu_count,
            task.gpu_memory_mb,
            task.gpu_model,
        ),
        candidates=tuple(rows[:MAX_WORKERS]),
    )


type _Key = tuple[uuid.UUID, uuid.UUID, uuid.UUID]
_SNAPSHOT = TypeAdapter(DecisionSnapshot)


def _file_key(key: _Key) -> str:
    return sha256(b"".join(item.bytes for item in key)).hexdigest()[:32]


class DecisionRecorder:
    """Bounded observation. Database rows remain the only authority for outcomes."""

    def __init__(
        self,
        *,
        capacity: int = 256,
        ttl_seconds: int = 900,
        directory: Path | None = None,
        redis_url: str | None = None,
    ) -> None:
        if not 1 <= capacity <= 1024 or not 1 <= ttl_seconds <= 3600:
            raise ValueError("invalid decision evidence retention limits")
        if directory is not None and redis_url is not None:
            raise ValueError("select only one shared evidence store")
        self._redis = (
            RedisEvidence(redis_url, capacity, ttl_seconds) if redis_url is not None else None
        )
        self._capacity = capacity
        self._ttl = ttl_seconds
        self._disk = EvidenceStore(directory, capacity, ttl_seconds) if directory else None
        self._lock = Lock()
        self._records: OrderedDict[_Key, tuple[float, DecisionSnapshot]] = OrderedDict()

    def _expire(self) -> None:
        cutoff = time.monotonic() - self._ttl
        while self._records and next(iter(self._records.values()))[0] <= cutoff:
            self._records.popitem(last=False)

    @property
    def shared(self) -> bool:
        return self.storage != "process"

    @property
    def storage(self) -> Literal["redis", "host", "process"]:
        if self._redis:
            return "redis"
        return "host" if self._disk else "process"

    def close(self) -> None:
        if self._redis:
            self._redis.close()

    def get(
        self, project_id: uuid.UUID, task_id: uuid.UUID, attempt_id: uuid.UUID
    ) -> DecisionSnapshot | None:
        return self.get_many(project_id, task_id, [attempt_id]).get(attempt_id)

    def get_many(
        self, project_id: uuid.UUID, task_id: uuid.UUID, attempts: list[uuid.UUID]
    ) -> dict[uuid.UUID, DecisionSnapshot]:
        return self.lookup(project_id, task_id, attempts) or {}

    def lookup(
        self, project_id: uuid.UUID, task_id: uuid.UUID, attempts: list[uuid.UUID]
    ) -> dict[uuid.UUID, DecisionSnapshot] | None:
        """None distinguishes a transport failure from an empty history."""
        if not attempts:
            return {}
        store = self._redis or self._disk
        if store:
            keys = {_file_key((project_id, task_id, attempt)): attempt for attempt in attempts}
            result = {}
            try:
                for key, payload in store.read(set(keys)).items():
                    try:
                        snapshot = _SNAPSHOT.validate_json(payload, strict=True)
                    except ValueError:
                        continue
                    if snapshot.captured_at.tzinfo and len(snapshot.candidates) <= MAX_WORKERS:
                        result[keys[key]] = snapshot
            except Exception:
                _LOG.warning("decision observer could not read shared evidence")
                return None
            return result
        with self._lock:
            self._expire()
            return {
                attempt: record[1]
                for attempt in attempts
                if (record := self._records.get((project_id, task_id, attempt)))
            }

    def _store(self, key: _Key, snapshot: DecisionSnapshot) -> None:
        if self._redis:
            self._redis.put(
                _file_key(key),
                int(snapshot.captured_at.timestamp() * 1000),
                _SNAPSHOT.dump_json(snapshot),
            )
            return
        if self._disk:
            self._disk.put(_file_key(key), _SNAPSHOT.dump_json(snapshot))
            return
        with self._lock:
            self._expire()
            self._records[key] = (time.monotonic(), snapshot)
            if len(self._records) > self._capacity:
                self._records.popitem(last=False)

    def observe(
        self,
        session: AsyncSession,
        task: TaskSnapshot,
        workers: list[WorkerSnapshot],
        ranked: list[Placement],
        rejected: Mapping[str, object],
        *,
        policy_revision: int | None = None,
    ) -> None:
        """Watch only this candidate transaction, without flushing or issuing SQL."""
        try:
            db = session.sync_session
            transaction = db.get_transaction()
            if transaction is None:
                return
            if not event.contains(db, "after_flush", _identify):
                event.listen(db, "after_flush", _identify)
                event.listen(db, "after_commit", _publish)
                event.listen(db, "after_transaction_end", _discard)
            db.info[_PENDING] = _Pending(
                self,
                transaction,
                uuid.UUID(task.project_id),
                uuid.UUID(task.id),
                _snapshot(task, workers, ranked, rejected, policy_revision),
            )
        except Exception:
            _LOG.warning("decision observer could not attach to this attempt")


# One candidate per outer transaction. Share callbacks across sessions instead of
# retaining a chain of closures, transactions and snapshots on a reused session.
_PENDING = "mini.observatory.pending"


@dataclass(slots=True)
class _Pending:
    recorder: DecisionRecorder
    transaction: object
    project_id: uuid.UUID
    task_id: uuid.UUID
    snapshot: DecisionSnapshot
    attempt_id: uuid.UUID | None = None


def _identify(db: Session, _context: object) -> None:
    pending: _Pending | None = db.info.get(_PENDING)
    if (
        pending is None
        or pending.attempt_id is not None
        or db.in_nested_transaction()
        or db.get_transaction() is not pending.transaction
    ):
        return
    for row in db.new:
        if isinstance(row, PlacementAttempt) and row.task_id == pending.task_id:
            pending.attempt_id = row.id
            break


def _publish(db: Session) -> None:
    pending: _Pending | None = db.info.get(_PENDING)
    if (
        pending is None
        or pending.attempt_id is None
        or db.in_nested_transaction()
        or db.get_transaction() is not pending.transaction
    ):
        return
    try:
        pending.recorder._store(
            (pending.project_id, pending.task_id, pending.attempt_id), pending.snapshot
        )
    except Exception:
        _LOG.warning("decision observer dropped a committed snapshot")


def _discard(db: Session, transaction: object) -> None:
    pending: _Pending | None = db.info.get(_PENDING)
    if pending is not None and transaction is pending.transaction:
        del db.info[_PENDING]
