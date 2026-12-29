from __future__ import annotations

import json
import math
import random
from typing import Any

SIM_MODEL = "storm-sim"

MIN_SEED = 0
MAX_SEED = 2_147_483_647
MIN_COUNT = 1
MAX_COUNT = 200
MIN_RATE = 0.5
MAX_RATE = 50.0
MIN_INPUT_TOKENS = 1
MAX_INPUT_TOKENS = 2048
MIN_OUTPUT_TOKENS = 1
MAX_OUTPUT_TOKENS = 256
MIN_TENANTS = 1
MAX_TENANTS = 4

_PATTERNS = frozenset({"constant", "poisson", "burst", "step", "mixed", "atlas"})
_SYNTHETIC_WORDS = (
    "sim",
    "load",
    "ping",
    "step",
    "sync",
    "data",
    "task",
    "flow",
)


def _clamp_int(value: int, low: int, high: int) -> int:
    return max(low, min(high, value))


def _as_int(value: Any, name: str, low: int, high: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"{name} must be an integer")
    if value < low or value > high:
        raise ValueError(f"{name} must be in [{low}, {high}]")
    return value


def _as_float(value: Any, name: str, low: float, high: float) -> float:
    if isinstance(value, bool) or not isinstance(value, (int, float)):
        raise ValueError(f"{name} must be a number")
    result = float(value)
    if not math.isfinite(result) or result < low or result > high:
        raise ValueError(f"{name} must be a finite number in [{low}, {high}]")
    return result


def _as_bool(value: Any, name: str) -> bool:
    if not isinstance(value, bool):
        raise ValueError(f"{name} must be a boolean")
    return value


def _clean_ms(value: float) -> float:
    rounded = round(value, 3)
    return 0.0 if rounded == 0.0 else rounded


def _plan_arrivals(
    pattern: str,
    count: int,
    rate: float,
    rng: random.Random,
) -> list[float]:
    base_interval = 1000.0 / rate
    if pattern == "constant":
        return [_clean_ms(i * base_interval) for i in range(count)]

    if pattern == "poisson":
        arrivals: list[float] = []
        now = 0.0
        for i in range(count):
            if i > 0:
                now += rng.expovariate(rate) * 1000.0
            arrivals.append(_clean_ms(now))
        return arrivals

    if pattern == "burst":
        burst_size = max(2, min(8, count // 3 if count >= 6 else count))
        arrivals = []
        now = 0.0
        for i in range(count):
            if i > 0:
                if i % burst_size != 0:
                    now += base_interval * rng.uniform(0.15, 0.35)
                else:
                    now += base_interval * max(1.5, burst_size * 0.75)
            arrivals.append(_clean_ms(now))
        return arrivals

    if pattern == "step":
        stages = min(4, count)
        arrivals = []
        now = 0.0
        for i in range(count):
            if i > 0:
                stage = min(stages - 1, (i * stages) // count)
                mult = 0.5 + 0.5 * stage
                stage_rate = max(MIN_RATE, rate * mult)
                now += 1000.0 / stage_rate
            arrivals.append(_clean_ms(now))
        return arrivals

    if pattern == "mixed":
        arrivals = []
        now = 0.0
        for i in range(count):
            if i > 0:
                now += base_interval * rng.uniform(0.75, 1.25)
            arrivals.append(_clean_ms(now))
        return arrivals

    raise ValueError(f"Unsupported traffic pattern: {pattern!r}")


def _parse_atlas_jobs(
    jobs: list[dict[str, Any]] | None,
    count: int,
) -> list[tuple[str, float]]:
    if not jobs:
        raise ValueError("atlas pattern requires non-empty jobs")
    parsed: list[tuple[str, float]] = []
    for idx, job in enumerate(jobs):
        if not isinstance(job, dict):
            raise ValueError(f"jobs[{idx}] must be a dict")
        raw_job_id = job.get("job_id")
        if not isinstance(raw_job_id, str) or not raw_job_id.strip():
            raise ValueError(f"jobs[{idx}].job_id must be a non-empty string")
        raw_arrival = job.get("arrival_ms")
        if isinstance(raw_arrival, bool) or not isinstance(raw_arrival, (int, float)):
            raise ValueError(f"jobs[{idx}].arrival_ms must be a number")
        arrival = float(raw_arrival)
        if not math.isfinite(arrival) or arrival < 0.0:
            raise ValueError(f"jobs[{idx}].arrival_ms must be finite and >= 0")
        parsed.append((raw_job_id, _clean_ms(arrival)))
    parsed.sort(key=lambda pair: pair[1])
    return parsed[:count]


def _token_pair(
    pattern: str,
    index: int,
    base_in: int,
    base_out: int,
    rng: random.Random,
) -> tuple[int, int]:
    if pattern == "mixed":
        if index % 2 == 0:
            in_tok = _clamp_int(
                round(base_in * 0.35),
                MIN_INPUT_TOKENS,
                MAX_INPUT_TOKENS,
            )
            out_tok = _clamp_int(
                round(base_out * 0.5),
                MIN_OUTPUT_TOKENS,
                MAX_OUTPUT_TOKENS,
            )
        else:
            in_tok = _clamp_int(
                max(base_in + 1, round(base_in * 2.0)),
                MIN_INPUT_TOKENS,
                MAX_INPUT_TOKENS,
            )
            out_tok = _clamp_int(
                max(base_out + 1, round(base_out * 1.75)),
                MIN_OUTPUT_TOKENS,
                MAX_OUTPUT_TOKENS,
            )
        return in_tok, out_tok

    if pattern == "atlas":
        in_tok = _clamp_int(
            round(base_in * rng.uniform(0.5, 1.5)),
            MIN_INPUT_TOKENS,
            MAX_INPUT_TOKENS,
        )
        out_tok = _clamp_int(
            round(base_out * rng.uniform(0.5, 1.5)),
            MIN_OUTPUT_TOKENS,
            MAX_OUTPUT_TOKENS,
        )
        return in_tok, out_tok

    return base_in, base_out


def plan(
    config: dict[str, Any],
    jobs: list[dict[str, Any]] | None = None,
) -> list[dict[str, Any]]:
    raw_pattern = config.get("pattern", "constant")
    if not isinstance(raw_pattern, str) or raw_pattern not in _PATTERNS:
        raise ValueError(f"Unsupported traffic pattern: {raw_pattern!r}")
    pattern = raw_pattern

    seed = _as_int(config.get("seed", 0), "seed", MIN_SEED, MAX_SEED)
    count = _as_int(config.get("count", 10), "count", MIN_COUNT, MAX_COUNT)
    rate = _as_float(config.get("rate", 5.0), "rate", MIN_RATE, MAX_RATE)
    base_in = _as_int(
        config.get("input_tokens", 128),
        "input_tokens",
        MIN_INPUT_TOKENS,
        MAX_INPUT_TOKENS,
    )
    base_out = _as_int(
        config.get("output_tokens", 64),
        "output_tokens",
        MIN_OUTPUT_TOKENS,
        MAX_OUTPUT_TOKENS,
    )
    tenants = _as_int(config.get("tenants", 1), "tenants", MIN_TENANTS, MAX_TENANTS)
    stream = _as_bool(config.get("stream", False), "stream")

    rng = random.Random(seed)
    items: list[dict[str, Any]] = []

    if pattern == "atlas":
        selected_jobs = _parse_atlas_jobs(jobs, count)
        schedule: list[tuple[str | None, float]] = [
            (job_id, arrival_ms) for job_id, arrival_ms in selected_jobs
        ]
    else:
        arrivals = _plan_arrivals(pattern, count, rate, rng)
        schedule = [(None, arrival_ms) for arrival_ms in arrivals]

    for i, (job_id, arrival_ms) in enumerate(schedule):
        tenant_num = (i % tenants) + 1
        # Alternate lengths within each tenant, including even tenant counts.
        mix_index = i // tenants + i % tenants if pattern == "mixed" else i
        in_tok, out_tok = _token_pair(pattern, mix_index, base_in, base_out, rng)
        items.append(
            {
                "request_id": f"req-{i + 1}",
                "job_id": job_id,
                "arrival_ms": arrival_ms,
                "input_tokens": in_tok,
                "output_tokens": out_tok,
                "tenant": f"tenant-{tenant_num}",
                "priority": MAX_TENANTS - tenant_num,
                "stream": stream,
            }
        )
    return items


def payload(item: dict[str, Any]) -> dict[str, Any]:
    input_tokens = _as_int(
        item.get("input_tokens"),
        "input_tokens",
        MIN_INPUT_TOKENS,
        MAX_INPUT_TOKENS,
    )
    output_tokens = _as_int(
        item.get("output_tokens"),
        "output_tokens",
        MIN_OUTPUT_TOKENS,
        MAX_OUTPUT_TOKENS,
    )
    stream = _as_bool(item.get("stream", False), "stream")
    words = [_SYNTHETIC_WORDS[i % len(_SYNTHETIC_WORDS)] for i in range(input_tokens)]
    return {
        "model": SIM_MODEL,
        "messages": [{"role": "user", "content": " ".join(words)}],
        "max_tokens": output_tokens,
        "stream": stream,
    }


def aiperf_jsonl(items: list[dict[str, Any]]) -> str:
    if not items:
        return ""
    lines = [json.dumps(payload(item), ensure_ascii=True) for item in items]
    return "\n".join(lines) + "\n"
