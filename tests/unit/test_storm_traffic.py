"""Cross-check STORM's workload, routing decisions and measured distributions."""

import json
from copy import deepcopy
from itertools import pairwise
from typing import Any

import pytest
from pydantic import ValidationError

from storm.atlas import load_jobs, replay
from storm.config import Config, presets
from storm.metrics import quantiles, summarize
from storm.router import choose
from storm.traffic import aiperf_jsonl, payload, plan


def test_interpolated_quantiles_and_missing_samples() -> None:
    empty: list[Any] = [None, False, True, "7", float("nan"), float("inf"), -1]
    assert quantiles(empty) == dict(p50=None, p95=None, p99=None, n=0)
    assert quantiles([7]) == dict(p50=7, p95=7, p99=7, n=1)
    source = [*empty, 500, 0, 10, 10, 100]
    assert quantiles(source) == pytest.approx(dict(p50=10, p95=420, p99=484, n=5))
    assert source[-5:] == [500, 0, 10, 10, 100]


def test_invalid_large_values_never_break_snapshot_serialization() -> None:
    assert quantiles([10**500, 2]) == dict(p50=2, p95=2, p99=2, n=1)
    rows: list[dict[str, Any]] = [
        dict(status=200, tokens=1e308),
        dict(status=200, tokens=1e308),
        dict(status=200, tokens=3),
    ]
    summary = summarize(rows, 1000, 500)
    json.dumps(summary, allow_nan=False)
    assert summary["tokens_s"] == 3


def test_success_timeout_sla_and_interval_denominators() -> None:
    rows: list[dict[str, Any]] = [
        dict(
            status=200,
            error=None,
            tokens=4,
            e2e_ms=100,
            ttft_ms=10,
            tpot_ms=30,
            itl_ms=[10, 30, 50],
            queue_ms=5,
        ),
        dict(status=200, error=None, tokens=3, e2e_ms=101, ttft_ms=None, queue_ms=0),
        dict(status=504, error=None, tokens=70, e2e_ms=200, itl_ms=[500], queue_ms=9),
        dict(status=200, error="TIMEOUT", tokens=5, e2e_ms=0, ttft_ms=20, queue_ms=1),
        dict(status=408, error="timeout"),
        dict(status=True, error=None),
        dict(status=200, ttft_ms=float("inf"), itl_ms=[-1, True], tokens=True),
        dict(status=200, error="cancelled", queue_ms=-1),
    ]
    result = summarize(rows, 2000, 100)
    assert (result["total"], result["ok"], result["errors"], result["timeouts"]) == (8, 3, 5, 3)
    assert (result["rps"], result["tokens_s"], result["goodput"]) == (1.5, 3.5, 0.5)
    assert (result["sla_rate"], result["error_rate"], result["timeout_rate"]) == (
        1 / 8,
        5 / 8,
        3 / 8,
    )
    assert result["queue_ms"]["n"] == 4 and result["queue_ms"]["p50"] == 3
    assert result["ttft_ms"]["n"] == 1 and result["ttft_ms"]["p50"] == 10
    assert result["tpot_ms"]["n"] == 1 and result["tpot_ms"]["p50"] == 30
    assert result["itl_ms"]["n"] == 3 and result["itl_ms"]["p50"] == 30
    assert result["e2e_ms"]["p50"] == 100.5
    for elapsed in [0, -1, float("inf"), float("nan")]:
        snapshot = summarize(rows, elapsed, 100)
        assert snapshot["rps"] == snapshot["tokens_s"] == snapshot["goodput"] == 0
        json.dumps(snapshot, allow_nan=False)


@pytest.mark.parametrize("pattern", ["constant", "poisson", "step", "burst", "mixed"])
def test_traffic_shape_and_seeded_policy_comparison(pattern: str) -> None:
    config = Config.model_validate(dict(pattern=pattern, tenants=4, rate=10, count=16)).model_dump()
    items = plan(config)
    assert items == plan(config | {"policy": "pack"})
    assert len(items) == len({x["request_id"] for x in items}) == 16
    assert len({x["tenant"] for x in items}) == 4
    assert len({x["priority"] for x in items}) == 4
    times = [x["arrival_ms"] for x in items]
    assert times == sorted(times) and times[0] == 0
    gaps = [b - a for a, b in pairwise(times)]
    if pattern == "constant":
        assert set(gaps) == {100}
    elif pattern == "step":
        assert gaps[0] > gaps[5] > gaps[9] > gaps[-1]
    elif pattern == "burst":
        assert min(gaps) < 40 and max(gaps) > 150
    elif pattern == "poisson":
        assert len(set(gaps)) > 1 and items != plan(config | {"seed": 43})
    else:
        assert items[0]["input_tokens"] < items[1]["input_tokens"]
        assert items[0]["output_tokens"] < items[1]["output_tokens"]


def test_fault_injection_does_not_change_offered_load() -> None:
    config = Config(pattern="burst").model_dump()
    fault = dict(at_ms=0, duration_ms=2000, kind="latency", replica_id="r1")
    assert plan(config) == plan(config | {"faults": [fault]})


def test_presets_and_atlas_derive_arrivals_only() -> None:
    catalog = presets()
    assert [p["id"] for p in catalog] == [f"{n:02}" for n in range(1, 11)]
    configs = [Config.model_validate(p["config"]) for p in catalog]
    for preset in configs:
        if preset.pattern != "atlas":
            arrivals = plan(preset.model_dump())
            assert len(arrivals) == preset.count
            assert arrivals[-1]["arrival_ms"] <= 120_000
            for fault in preset.faults:
                assert any(
                    fault.at_ms <= i["arrival_ms"] < fault.at_ms + fault.duration_ms
                    for i in arrivals
                )
    cfg = next(c for c in configs if c.pattern == "atlas")
    rows = replay(
        load_jobs(),
        nodes=cfg.nodes,
        slots=cfg.slots,
        speed=cfg.speed,
        policy=cfg.policy,
        limit=cfg.count,
    )["jobs"]
    items = plan(cfg.model_dump(), rows)
    assert len(items) == 24 and items[-1]["arrival_ms"] < 8000
    assert [i["job_id"] for i in items] == [r["job_id"] for r in rows]
    assert [i["arrival_ms"] for i in items] == pytest.approx(
        [r["arrival_ms"] for r in rows], abs=0.00051
    )
    assert items == plan(
        cfg.model_dump(),
        [r | dict(start_ms=None, duration_ms=9999, worker_id=None, tokens=9000) for r in rows],
    )
    with pytest.raises(ValueError):
        plan(cfg.model_dump(), [])
    with pytest.raises(ValueError):
        plan(cfg.model_dump(), [dict(job_id="x", arrival_ms=float("nan"))])


def test_aiperf_raw_payload_jsonl_only_contains_chat_body() -> None:
    items = plan(Config(count=2, input_tokens=2048, output_tokens=256).model_dump())
    items[0].update(fault_id="internal", headers={"x-extra": "internal"}, job_id="internal")
    items[1].update(stream=False, input_tokens=1, output_tokens=1)
    raw = aiperf_jsonl(items)
    assert raw.endswith("\n") and "internal" not in raw
    assert aiperf_jsonl([]) == ""
    lines = raw.splitlines()
    assert len(lines) == len(items)
    for item, line in zip(items, lines, strict=True):
        body = json.loads(line)
        assert body == payload(item)
        assert set(body) == {"model", "messages", "stream", "max_tokens"}
        assert body["stream"] is item["stream"]
        assert body["max_tokens"] == item["output_tokens"]
        assert isinstance(body["messages"], list) and len(body["messages"]) == 1
        message = body["messages"][0]
        assert message["role"] == "user"
        assert len(message["content"].split()) == item["input_tokens"]


def test_reject_out_of_contract_configuration() -> None:
    for field, value in [
        ("count", True),
        ("count", 201),
        ("rate", float("nan")),
        ("rate", 0),
        ("input_tokens", 0),
        ("output_tokens", 257),
        ("stream", 1),
        ("tenants", 5),
    ]:
        with pytest.raises(ValidationError):
            Config.model_validate({field: value})
        with pytest.raises(ValueError):
            plan({field: value})
    with pytest.raises(ValidationError):
        Config(nodes=6, replicas=3)
    with pytest.raises(ValidationError):
        Config(pattern="atlas", atlas_csv="测" * 50000)
    with pytest.raises(ValidationError):
        Config.model_validate(dict(faults=[dict(kind="node", replica_id="r3")]))


def _replica(index: int, busy: int, worker: int = 1, status: str = "ready") -> dict[str, Any]:
    return dict(
        replica_id=f"r{index}",
        worker_id=f"w{worker}",
        capacity=2,
        busy=busy,
        queued=max(0, busy - 2),
        completed=0,
        status=status,
    )


@pytest.mark.parametrize("policy", ["pack", "spread"])
def test_queue_bounds_and_route_evidence(policy: str) -> None:
    rows = [_replica(1, 5), _replica(2, 6), _replica(3, 0, status="offline"), _replica(4, 1, 2)]
    before = deepcopy(rows)
    selected, candidates, reason = choose(rows, policy)
    assert rows == before and selected == "r4" and selected in reason
    assert candidates[0]["replica_id"] == selected and candidates[0]["eligible"]
    assert len(candidates) == len(rows) and all(c["reason"] for c in candidates)
    assert all(c["score"] is None for c in candidates if not c["eligible"])
    queued, choices, why = choose(rows[:3], policy)
    assert choices[0]["replica_id"] == queued == "r1"
    assert "3/4" in choices[0]["reason"] and "3/4" in why
    missing, blocked, why = choose(rows[1:3], policy)
    assert missing is None and why and not any(c["eligible"] for c in blocked)


def test_worker_level_placement_and_stable_ties() -> None:
    rows = [_replica(1, 1), _replica(2, 0), _replica(3, 0, 2)]
    assert choose(rows, "pack")[0] == "r1"
    assert choose(rows, "spread")[0] == "r3"
    ties = [_replica(1, 0), _replica(2, 0)]
    for policy in ("spread", "pack"):
        assert choose(ties, policy) == choose(ties[::-1], policy)
    with pytest.raises(ValueError):
        choose(rows, "invalid")


@pytest.mark.parametrize(
    "bad", [dict(worker_id=""), dict(queued=4), dict(busy=-1), dict(capacity=True)]
)
def test_inconsistent_replica_is_ineligible(bad: dict[str, Any]) -> None:
    selected, candidates, why = choose([_replica(1, 2) | bad], "spread")
    assert selected is None and why
    assert not candidates[0]["eligible"] and candidates[0]["score"] is None
    if "queued" in bad or "worker_id" in bad:
        assert "busy<0" not in candidates[0]["reason"]


@pytest.mark.parametrize("tenants", [1, 2, 3, 4])
def test_mixed_lengths_per_tenant(tenants: int) -> None:
    config = Config(pattern="mixed", tenants=tenants, count=8 * tenants).model_dump()
    items = plan(config)
    for index in range(1, tenants + 1):
        lengths = [r["output_tokens"] for r in items if r["tenant"] == f"tenant-{index}"]
        assert len(set(lengths)) == 2 and all(a != b for a, b in pairwise(lengths))
    assert plan(config | {"policy": "pack"}) == items


def test_engine_queue_never_fills_unobserved_intervals() -> None:
    rows = [{"status": 200, "queue_ms": 7}, {"status": 504, "engine_queue_ms": 11}]
    metrics = summarize(rows, 1000, 100)
    assert metrics["queue_ms"] == quantiles([7])
    assert metrics["engine_queue_ms"] == quantiles([11])
