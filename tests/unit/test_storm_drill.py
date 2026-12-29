"""Recompute the published trials and reject plausible but inconsistent evidence."""

import hashlib
import json
from pathlib import Path
from typing import Any

import pytest

from scripts.storm_drill import verify, verify_outcomes
from storm.config import presets
from storm.metrics import summarize

EVIDENCE = Path(__file__).resolve().parents[2] / "docs/storm-evidence"


def test_published_evidence_checksums() -> None:
    for line in (EVIDENCE / "SHA256SUMS").read_text(encoding="ascii").splitlines():
        digest, name = line.split("  ")
        path = (EVIDENCE / name).resolve()
        assert path.is_relative_to(EVIDENCE)
        assert hashlib.sha256(path.read_bytes()).hexdigest() == digest, name


@pytest.mark.parametrize("series", [EVIDENCE, EVIDENCE / "precise"], ids=["original", "precise"])
def test_drill_outcomes_and_recomputed_metrics(series: Path) -> None:
    plans = {p["id"]: p["config"] for p in presets()}
    for engine, network in (("native", "native"), ("llm-d", "toxiproxy")):
        folder = series / ("native" if engine == "native" else "go")
        rows = json.loads((folder / "results.json").read_bytes())
        assert [r["preset"] for r in rows] == [
            k for k in plans for _ in range(2 if k == "07" else 1)
        ]
        assert rows[6]["load_hash"] == rows[7]["load_hash"]
        assert [rows[i]["policy"] for i in (6, 7)] == ["pack", "spread"]
        for row in rows:
            rid = row["run_id"]
            data = (folder / f"{row['preset']}-{row['policy']}-{rid}.zip").read_bytes()
            assert hashlib.sha256(data).hexdigest() == row["zip_sha256"]
            report = verify(data, rid)
            run = report["run"]
            assert run["engine"] == engine and run["network"] == network
            if series.name == "precise":
                assert run["environment"]["clock"] == "perf_counter"
            assert run["status"] == "completed" and run["consistency"]["ok"]
            assert run["load_hash"] == row["load_hash"]
            assert run["consistency"] == row["consistency"]
            assert len(report["events"]) == row["events"]
            spec = dict(plans[row["preset"]], policy=row["policy"])
            verify_outcomes(report, spec)
            # Local engine receipts may arrive after the request was checkpointed.
            requests = {}
            receipts = {}
            for event in report["events"]:
                detail = event["detail"]
                if event["kind"] == "request":
                    requests[detail["request_id"]] = detail
                if event["kind"] == "engine":
                    receipts[detail["request_id"]] = detail.get("engine_queue_ms")
            assert len(requests) == spec["count"]
            for key, delay in receipts.items():
                requests[key]["engine_queue_ms"] = delay
            expected = summarize(list(requests.values()), run["observation_ms"], spec["sla_ms"])
            assert row["metrics"] == run["metrics"] == expected


def trial(name: str) -> dict[str, Any]:
    path = next((EVIDENCE / "native").glob(name + "-spread-*.zip"))
    return verify(path.read_bytes(), path.stem.split("-")[-1])


def test_healthy_preset_cannot_hide_one_unexpected_failure() -> None:
    report = trial("01")
    first = next(e for e in report["events"] if e["kind"] == "request")
    first["detail"].update(status=503, error="UPSTREAM_DISCONNECTED")
    with pytest.raises(RuntimeError, match="unexpected request"):
        verify_outcomes(report, report["run"]["config"])


def test_internally_consistent_but_unplanned_fault_is_rejected() -> None:
    report = trial("04")
    for event in report["events"]:
        if event["kind"] in ("baseline", "fault", "recovery"):
            event["detail"]["kind"] = "crash"
    with pytest.raises(RuntimeError, match="differs from plan"):
        verify_outcomes(report, report["run"]["config"])


@pytest.mark.parametrize("outside", ["target", "time"])
def test_failure_must_overlap_the_affected_replica(outside: str) -> None:
    report = trial("04")
    request = next(e for e in report["events"] if e["kind"] == "request" and e["detail"]["error"])
    if outside == "target":
        request["detail"]["replica_id"] = "r2"
    else:
        request["detail"]["client_started_ms"] = report["run"]["elapsed_ms"]
    with pytest.raises(RuntimeError, match="unexpected request"):
        verify_outcomes(report, report["run"]["config"])
