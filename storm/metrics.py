"""Pure metrics aggregation and quantile helpers for STORM v2.

Definitions and differences from NVIDIA AIPerf:
- ITL / TPOT: AIPerf derives per-request average decode latency by dividing
  decode duration by ``OSL - first_content_chunk_tokens`` (with fallback to
  ``OSL - 1`` or ``OSL`` on explicit empty first chunks). STORM v2 instead
  aggregates recorded real per-token intervals from ``itl_ms`` across
  successful requests and summarizes recorded ``tpot_ms`` values directly,
  without reconstructing ITL from OSL or substituting TPOT when missing.
- Goodput & SLA rate: AIPerf defines ``GoodputMetric`` as
  ``good_request_count / observation_duration`` where "good" may combine
  multiple SLO constraints. STORM v2 defines a good request strictly as a
  successful request (``status == 200`` and no ``error``) whose ``e2e_ms`` is
  valid and ``<= sla_ms``; ``goodput`` divides that count by the actual
  ``elapsed_ms / 1000.0``, while ``sla_rate`` divides by all requests
  (``total``), including errors and timeouts.
- Throughput: ``rps`` and ``tokens_s`` use successful requests and their valid
  output ``tokens`` divided by actual ``elapsed_ms / 1000.0``.
- Quantiles: Linear interpolation (R-7) over valid non-negative finite floats;
  empty distributions return ``None`` for ``p50``/``p95``/``p99`` and ``n=0``.
"""

import math
from typing import Any


def _to_nonneg_float(value: object) -> float | None:
    """Return a finite non-negative float, rejecting bool, NaN, inf, and <0."""
    if isinstance(value, bool) or not isinstance(value, int | float):
        return None
    if value > 2**53 or value < 0:
        return None
    result = float(value)
    if not math.isfinite(result):
        return None
    return result


def _extract_status(value: object) -> int | None:
    """Return an HTTP status code when value is a non-bool int."""
    if isinstance(value, bool) or not isinstance(value, int):
        return None
    return value


def _has_error(value: object) -> bool:
    """Return True when the error field represents a non-empty error."""
    if value is None:
        return False
    if isinstance(value, str):
        return value.strip() != ""
    return True


def _is_timeout(status: int | None, error: object) -> bool:
    """Return True for HTTP 408/504 or error equal to 'timeout'."""
    if status in (408, 504):
        return True
    return isinstance(error, str) and error.strip().lower() == "timeout"


def _percentile_linear(sorted_values: list[float], q: float) -> float:
    """Compute linear-interpolated (R-7) quantile on a non-empty sorted list."""
    n = len(sorted_values)
    if n == 1:
        return sorted_values[0]
    pos = q * (n - 1)
    lo = math.floor(pos)
    hi = math.ceil(pos)
    if lo == hi:
        return sorted_values[lo]
    return sorted_values[lo] + (pos - lo) * (sorted_values[hi] - sorted_values[lo])


def quantiles(values: list[float]) -> dict[str, float | None]:
    """Return p50, p95, p99 (linear interpolation) and valid sample count n.

    Filters out bools, non-finite values (NaN/inf), and negative numbers.
    Returns None for p50/p95/p99 with n=0 when no valid samples exist.
    """
    clean: list[float] = []
    for raw in values:
        val = _to_nonneg_float(raw)
        if val is not None:
            clean.append(val)
    if not clean:
        return {"p50": None, "p95": None, "p99": None, "n": 0}
    clean.sort()
    return {
        "p50": _percentile_linear(clean, 0.50),
        "p95": _percentile_linear(clean, 0.95),
        "p99": _percentile_linear(clean, 0.99),
        "n": len(clean),
    }


def summarize(
    rows: list[dict[str, Any]],
    elapsed_ms: float,
    sla_ms: float,
) -> dict[str, Any]:
    """Aggregate request rows into frozen STORM v2 Metrics with sample counts.

    Rules:
    - Success requires ``status == 200`` (non-bool int) and no ``error``.
    - Timeouts are non-successful rows with ``status`` in ``{408, 504}`` or
      ``error == "timeout"`` (case-insensitive).
    - ``e2e_ms``, ``ttft_ms``, ``tpot_ms``, ``itl_ms``, and ``tokens`` are
      collected only from successful rows; ``queue_ms`` uses all valid rows.
    - ``itl_ms`` flattens recorded per-token interval lists directly rather
      than dividing decode duration by ``OSL - first_chunk_tokens`` as AIPerf
      does.
    - The engine queue includes only reported engine timings, never imputed zeros.
    - SLA compliance requires success and ``e2e_ms <= sla_ms``; ``sla_rate``,
      ``error_rate``, and ``timeout_rate`` use ``total`` as denominator.
    - ``rps``, ``tokens_s``, and ``goodput`` divide by actual ``elapsed_ms``
      in seconds (unlike AIPerf's multi-SLO goodput over observation window).
    """
    total = len(rows)
    ok = 0
    errors = 0
    timeouts = 0
    sla_ok = 0
    total_tokens = 0.0

    ttft_vals: list[float] = []
    tpot_vals: list[float] = []
    itl_vals: list[float] = []
    e2e_vals: list[float] = []
    queue_vals: list[float] = []
    engine_queue_vals: list[float] = []

    sla_limit = _to_nonneg_float(sla_ms)

    for row in rows:
        queue = _to_nonneg_float(row.get("queue_ms"))
        if queue is not None:
            queue_vals.append(queue)
        measured = _to_nonneg_float(row.get("engine_queue_ms"))
        if measured is not None:
            engine_queue_vals.append(measured)

        status = _extract_status(row.get("status"))
        err = row.get("error")
        is_ok = status == 200 and not _has_error(err)

        if is_ok:
            ok += 1

            ttft = _to_nonneg_float(row.get("ttft_ms"))
            if ttft is not None:
                ttft_vals.append(ttft)

            tpot = _to_nonneg_float(row.get("tpot_ms"))
            if tpot is not None:
                tpot_vals.append(tpot)

            e2e = _to_nonneg_float(row.get("e2e_ms"))
            if e2e is not None:
                e2e_vals.append(e2e)
                if sla_limit is not None and e2e <= sla_limit:
                    sla_ok += 1

            tokens = _to_nonneg_float(row.get("tokens"))
            if tokens is not None:
                total_tokens += tokens

            raw_itl = row.get("itl_ms")
            if isinstance(raw_itl, list | tuple):
                for item in raw_itl:
                    itl = _to_nonneg_float(item)
                    if itl is not None:
                        itl_vals.append(itl)
        else:
            errors += 1
            if _is_timeout(status, err):
                timeouts += 1

    valid_elapsed = _to_nonneg_float(elapsed_ms)
    elapsed_s = valid_elapsed / 1000.0 if valid_elapsed is not None and valid_elapsed > 0.0 else 0.0

    rps = ok / elapsed_s if elapsed_s > 0.0 else 0.0
    tokens_s = total_tokens / elapsed_s if elapsed_s > 0.0 else 0.0
    goodput = sla_ok / elapsed_s if elapsed_s > 0.0 else 0.0

    sla_rate = sla_ok / total if total > 0 else 0.0
    error_rate = errors / total if total > 0 else 0.0
    timeout_rate = timeouts / total if total > 0 else 0.0

    return {
        "total": total,
        "ok": ok,
        "errors": errors,
        "timeouts": timeouts,
        "rps": rps,
        "tokens_s": tokens_s,
        "goodput": goodput,
        "sla_rate": sla_rate,
        "error_rate": error_rate,
        "timeout_rate": timeout_rate,
        "ttft_ms": quantiles(ttft_vals),
        "tpot_ms": quantiles(tpot_vals),
        "itl_ms": quantiles(itl_vals),
        "e2e_ms": quantiles(e2e_vals),
        "queue_ms": quantiles(queue_vals),
        "engine_queue_ms": quantiles(engine_queue_vals),
    }
