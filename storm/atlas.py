"""Offline PAI projection and deterministic whole-card replay. No runtime or HTTP access."""

import csv
import hashlib
import io
import json
import math
import re
from collections import Counter
from decimal import Decimal
from heapq import heappop, heappush
from typing import Any

REVISION = "3858992ca41bf92082e6d6522ddf0bebd14e838b"
PREFIX_SHA256 = "1da7fe2a766b2db909f3405afe4a70c1355097ca651c7bab6056a8c7079672d5"
SOURCE = (
    f"https://github.com/alibaba/clusterdata/blob/{REVISION}/cluster-trace-gpu-v2020/"
    "simulator/traces/pai/pai_job_no_estimate_100K.csv"
)
_FIELDS = ("job_id", "num_inst", "submit_time", "num_cpu", "num_gpu", "gpu_type", "duration")
_SAFE_FIELDS = tuple(k for k in _FIELDS if k != "num_cpu")
_MAX_BYTES = 262144
_MAX_ROWS = 2048
type Job = dict[str, Any]


def _digest(rows: list[Job]) -> str:
    return hashlib.sha256(
        json.dumps(rows, separators=(",", ":"), sort_keys=True).encode()
    ).hexdigest()


class _Jobs(list[Job]):
    """Keep source and filter counts scoped to this import, including an empty selection."""

    def __init__(self, rows: list[Job], excluded: dict[str, int], source: str) -> None:
        super().__init__(rows)
        self.excluded = excluded
        self.source = source
        self.digest = _digest(rows)


def _number(value: str, *, integer: bool = False) -> Decimal:
    if not re.fullmatch(r"[0-9]{1,10}(?:\.[0-9]{1,9})?", value):
        raise ValueError("invalid nonnegative decimal")
    n = Decimal(value)
    if integer and n != int(n):
        raise ValueError("expected whole number")
    return n


def _parse(text: str) -> _Jobs:
    if len(text) > _MAX_BYTES or len(text.encode()) > _MAX_BYTES or "\x00" in text:
        raise ValueError("invalid CSV or byte limit exceeded")
    reader = csv.reader(io.StringIO(text.removeprefix("\ufeff"), newline=""), strict=True)
    header = tuple(next(reader, []))
    if header not in (_FIELDS, (*_FIELDS, "user"), _SAFE_FIELDS):
        raise ValueError("expected PAI v2020 simulator header")
    seen: set[str] = set()
    excluded: Counter[str] = Counter()
    rows: list[Job] = []
    for i, fields in enumerate(reader, 1):
        if (
            i > _MAX_ROWS
            or len(fields) != len(header)
            or sum(len(s.encode()) for s in fields) > 1024
        ):
            raise ValueError("invalid CSV record or limit exceeded")
        if header == _SAFE_FIELDS:
            key, instances, arrival, gpu, model, duration = fields
        else:
            key, instances, arrival, cpu, gpu, model, duration = fields[:7]
            _number(cpu)
        if not re.fullmatch(r"[a-zA-Z0-9_-]{1,48}", key) or key in seen:
            raise ValueError("invalid or duplicate job_id")
        seen.add(key)
        if not re.fullmatch(r"[A-Za-z0-9_-]{1,32}", model):
            raise ValueError("invalid gpu_type")
        count = int(_number(instances, integer=True))
        start = int(_number(arrival, integer=True))
        seconds = int(_number(duration, integer=True))
        cards = _number(gpu)
        if count < 1 or seconds < 1 or (model == "CPU" and cards > 0):
            raise ValueError("invalid instance count, duration or CPU/GPU pair")
        if not cards:
            excluded["cpu"] += 1
        elif cards != int(cards):
            excluded["fractional_gpu"] += 1
        elif count != 1:
            excluded["multi_instance"] += 1
        elif seconds > 86400:
            excluded["duration_over_24h"] += 1
        elif model != "T4":
            excluded["non_t4"] += 1
        else:
            rows.append(dict(job_id=key, submit_time=start, duration=seconds, gpus=int(cards)))
    if not seen and header != _SAFE_FIELDS:
        raise ValueError("empty CSV")
    rows.sort(key=lambda j: j["submit_time"])
    return _Jobs(rows, dict(excluded), "custom_csv")


def load_jobs(csv_text: str | None = None) -> list[Job]:
    if csv_text is None:
        from storm.atlas_data import EXCLUDED, PROJECTION_SHA256, ROWS

        rows = [dict(job_id=key, submit_time=t, duration=d, gpus=g) for key, t, d, g in ROWS]
        result = _Jobs(rows, dict(EXCLUDED), "alibaba_pai_v2020")
        if result.digest != PROJECTION_SHA256:
            raise ValueError("invalid PAI projection checksum")
        return result
    if not isinstance(csv_text, str):
        raise ValueError("expected CSV text")
    try:
        return _parse(csv_text)
    except (csv.Error, UnicodeError):
        raise ValueError("invalid CSV encoding or quoting") from None


def sanitized_csv(jobs: list[Job]) -> str:
    """Round-trip only the eligible workload, never source identities or untrusted metadata."""
    if not isinstance(jobs, _Jobs) or jobs.digest != _digest(jobs):
        raise ValueError("expected unmodified load_jobs result")
    stream = io.StringIO(newline="")
    writer = csv.writer(stream, lineterminator="\n")
    writer.writerow(_SAFE_FIELDS)
    for job in jobs:
        writer.writerow((job["job_id"], 1, job["submit_time"], job["gpus"], "T4", job["duration"]))
    return stream.getvalue()


def _schedule(rows: list[Job], nodes: int, slots: int, policy: str, speed: float) -> list[Job]:
    # Keep event boundaries in source seconds; speed only affects the output clock.
    free = [slots] * nodes
    running = [0] * nodes
    finishes: list[tuple[int, int, int]] = []
    pending: list[int] = []
    result: list[Job] = []
    base = rows[0]["submit_time"] if rows else 0
    factor = 1000 / speed
    i = 0
    while i < len(rows) or finishes:
        now = min(
            rows[i]["submit_time"] if i < len(rows) else math.inf,
            finishes[0][0] if finishes else math.inf,
        )
        while finishes and finishes[0][0] == now:
            _, worker, cards = heappop(finishes)
            free[worker] += cards
            running[worker] -= 1
        while i < len(rows) and rows[i]["submit_time"] == now:
            row = rows[i]
            fits = row["gpus"] <= slots
            result.append(
                dict(
                    job_id=row["job_id"],
                    arrival_ms=(now - base) * factor,
                    start_ms=None,
                    end_ms=None,
                    wait_ms=None,
                    duration_ms=row["duration"] * factor,
                    gpus=row["gpus"],
                    gpu_type="T4",
                    worker_id=None,
                    free_before=None,
                    reason=None if fits else "exceeds_node_slots",
                )
            )
            if fits:
                pending.append(i)
            i += 1
        # Same priority: FIFO with backfill when an older job cannot currently fit.
        blocked = []
        for index in pending:
            job = rows[index]
            cards = job["gpus"]
            eligible = [w for w in range(nodes) if free[w] >= cards]
            if not eligible:
                blocked.append(index)
                continue
            if policy == "pack":
                worker = min(eligible, key=lambda w: (free[w], w))
            else:
                worker = min(eligible, key=lambda w: (-free[w], running[w], w))
            end = now + job["duration"]
            result[index].update(
                start_ms=(now - base) * factor,
                end_ms=(end - base) * factor,
                wait_ms=(now - job["submit_time"]) * factor,
                worker_id=f"w{worker + 1}",
                free_before=free.copy(),
            )
            free[worker] -= cards
            running[worker] += 1
            heappush(finishes, (end, worker, cards))
        pending = blocked
    return result


def replay(
    jobs: list[Job], *, nodes: int, slots: int, speed: float, policy: str, limit: int
) -> dict[str, Any]:
    for value, maximum in ((nodes, 6), (slots, 8), (limit, 200)):
        if type(value) is not int or not 1 <= value <= maximum:
            raise ValueError("invalid topology or job limit")
    if (
        type(speed) not in (int, float)
        or not 0.001 <= speed <= 1_000_000
        or policy not in ("pack", "spread")
    ):
        raise ValueError("invalid speed or policy")
    if not isinstance(jobs, _Jobs) or jobs.digest != _digest(jobs):
        raise ValueError("expected unmodified load_jobs result")
    excluded = {**jobs.excluded, "limit": max(0, len(jobs) - limit)}
    rows = _schedule(jobs[:limit], nodes, slots, policy, speed)
    scheduled = [r for r in rows if r["start_ms"] is not None]
    provenance: Job = dict(
        projection_sha256=jobs.digest,
        origin_seconds=jobs[0]["submit_time"] if jobs else None,
        units="relative_ms",
        gpu_type="T4",
        memory_filter=False,
        scope="simulated_gpu_slots",
        input_rows=len(rows) + sum(excluded.values()),
    )
    if jobs.source == "alibaba_pai_v2020":
        provenance.update(
            url=SOURCE,
            revision=REVISION,
            prefix_sha256=PREFIX_SHA256,
            license="CC BY 4.0",
            license_url="https://creativecommons.org/licenses/by/4.0/",
            attribution="Alibaba PAI, Weng et al. (NSDI 2022)",
            changes="Prefix filtered to T4 single-instance whole GPUs <=24h, four columns",
        )
    return dict(
        source=jobs.source,
        provenance=provenance,
        jobs=rows,
        summary=dict(
            total=len(rows),
            scheduled=len(scheduled),
            rejected=len(rows) - len(scheduled),
            excluded=excluded,
            policy=policy,
            speed=speed,
            nodes=nodes,
            slots=slots,
            mean_wait_ms=sum(r["wait_ms"] for r in scheduled) / len(scheduled)
            if scheduled
            else None,
            makespan_ms=max((r["end_ms"] for r in scheduled), default=None),
        ),
    )
