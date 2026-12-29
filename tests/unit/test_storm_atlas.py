import json
from typing import Any

import pytest

from scheduler.simulator import SimulatedJob, SimulationConfig, simulate
from scripts.storm_atlas_projection import generate
from storm.atlas import load_jobs, replay, sanitized_csv

HEADER = "job_id,num_inst,submit_time,num_cpu,num_gpu,gpu_type,duration,user\n"


def test_default_projection_and_replay_clock() -> None:
    jobs = load_jobs()
    assert len(jobs) == 158
    assert all(set(j) == {"job_id", "submit_time", "duration", "gpus"} for j in jobs)
    result = replay(jobs, nodes=2, slots=1, speed=128, limit=24, policy="pack")
    assert result["provenance"]["license"] == "CC BY 4.0"
    assert result["provenance"]["input_rows"] == 773
    assert result["summary"]["excluded"] == dict(
        cpu=135, fractional_gpu=329, multi_instance=32, non_t4=116, duration_over_24h=3, limit=134
    )
    assert result["jobs"][-1]["arrival_ms"] == 6984.375
    assert result["summary"]["scheduled"] == 23
    rejected = result["jobs"][3]
    assert rejected["reason"] == "exceeds_node_slots"
    assert all(rejected[k] is None for k in ("worker_id", "start_ms", "end_ms", "wait_ms"))
    assert load_jobs(sanitized_csv(jobs)) == jobs
    assert result == replay(jobs, nodes=2, slots=1, speed=128, limit=24, policy="pack")
    with pytest.raises(ValueError):
        generate(bytes(32751))


def test_filter_then_stable_order_and_safe_roundtrip() -> None:
    csv = HEADER + (
        "a,1,80,8,1,T4,20,private\n"
        "b,1.0,30,0.1,1.0,T4,50,private\n"
        "c,1,30,8,1,T4,1,private\n"
        "d,1,0,2,0,CPU,50,private\n"
        "e,3,0,2,0.25,T4,10,private\n"
        "f,2,0,2,1,T4,10,private\n"
        "g,1,0,2,1,MISC,10,private\n"
        "h,1,0,2,1,T4,86401,private\n"
    )
    jobs = load_jobs(csv)
    out = sanitized_csv(jobs)
    assert "private" not in out and "user" not in out
    one = replay(jobs, nodes=1, slots=1, speed=1, policy="spread", limit=200)
    assert one["summary"]["excluded"] == dict(
        cpu=1, fractional_gpu=1, multi_instance=1, non_t4=1, duration_over_24h=1, limit=0
    )
    assert "private" not in json.dumps(one)
    assert one["source"] == "custom_csv"
    assert "license" not in one["provenance"]
    assert [j["job_id"] for j in one["jobs"]] == ["b", "c", "a"]
    assert [j["start_ms"] for j in one["jobs"]] == [0, 50000, 51000]
    two = replay(load_jobs(out), nodes=1, slots=1, speed=2, policy="spread", limit=200)
    assert [j["start_ms"] for j in two["jobs"]] == [0, 25000, 25500]
    assert two["provenance"]["projection_sha256"] == one["provenance"]["projection_sha256"]


@pytest.mark.parametrize("policy", ["pack", "spread"])
@pytest.mark.parametrize(("nodes", "slots"), [(1, 2), (2, 4), (6, 8)])
def test_capacity_and_mini_simulator_parity(policy: str, nodes: int, slots: int) -> None:
    jobs = load_jobs()
    result = replay(jobs, nodes=nodes, slots=slots, speed=1, limit=200, policy=policy)
    workload = tuple(
        SimulatedJob(
            id=i,
            arrival_time=j["submit_time"],
            duration_seconds=j["duration"],
            gpu_count=j["gpus"],
            cpu_millicores=0,
            memory_mb=0,
        )
        for i, j in enumerate(jobs)
    )
    reference = simulate(
        SimulationConfig(worker_count=nodes, gpus_per_worker=slots, job_count=len(jobs)),
        "binpack" if policy == "pack" else "spread",
        workload=workload,
    )
    assert result["summary"]["scheduled"] == reference.completed_jobs == len(jobs)
    assert result["summary"]["makespan_ms"] == reference.makespan_seconds * 1000
    assert result["summary"]["mean_wait_ms"] / 1000 == pytest.approx(
        reference.average_queue_latency_seconds, abs=0.000001
    )
    for w in range(1, nodes + 1):
        events = []
        for job in result["jobs"]:
            if job["worker_id"] == f"w{w}":
                assert job["start_ms"] >= job["arrival_ms"]
                assert job["free_before"][w - 1] >= job["gpus"]
                events.extend([(job["start_ms"], job["gpus"]), (job["end_ms"], -job["gpus"])])
        used = 0
        for _, delta in sorted(events):
            used += delta
            assert 0 <= used <= slots
        assert used == 0


def test_policy_divergence_and_backfill() -> None:
    jobs = load_jobs(
        HEADER + ("1,1,0,1,1,T4,10,a\n2,1,0,1,1,T4,10,b\n3,1,1,1,4,T4,2,c\n4,1,1,1,1,T4,4,d\n")
    )
    pack = replay(jobs, nodes=2, slots=4, speed=1, limit=4, policy="pack")["jobs"]
    spread = replay(jobs, nodes=2, slots=4, speed=1, limit=4, policy="spread")["jobs"]
    assert pack[2]["start_ms"] == 1000
    assert spread[2]["start_ms"] == 10000
    assert spread[3]["start_ms"] == 1000


@pytest.mark.parametrize(
    "csv",
    [
        "",
        HEADER,
        HEADER + "bad",
        HEADER + "1,1,0,1,1,T4,1,x\n" * 2,
        HEADER + "1,1,0,1,1,T4,1,x,extra",
        HEADER + '1,1,0,1,1,T4,1,"broken',
        HEADER + "1,1,0,1,1,T4,1," + "x" * 1024,
        HEADER + "x" * 262144,
        HEADER + "".join(f"{i},1,0,1,1,T4,1,x\n" for i in range(2049)),
        *(HEADER + f"1,1,0,1,{n},T4,1,x" for n in ("NaN", "inf", "-1", "1e500", "0.0000000001")),
        HEADER + "1,1.5,0,1,1,T4,1,x",
        HEADER + "1,1,0,1,1,T4,0,x",
        HEADER + "1,1,0,1,1,CPU,1,x",
    ],
    ids=lambda value: str(len(value)),
)
def test_reject_invalid_import(csv: str) -> None:
    with pytest.raises(ValueError):
        load_jobs(csv)


def test_no_eligible_jobs_and_tamper_rejection() -> None:
    jobs = load_jobs(HEADER + "x,1,0,1,0.1,T4,1,x")
    assert load_jobs(sanitized_csv(jobs)) == []
    result = replay(jobs, nodes=1, slots=1, policy="pack", speed=1, limit=1)
    assert result["jobs"] == []
    assert result["summary"]["mean_wait_ms"] is None
    jobs.append({"job_id": "unvalidated"})
    with pytest.raises(ValueError):
        sanitized_csv(jobs)
    with pytest.raises(ValueError):
        replay(jobs, nodes=1, slots=1, policy="pack", speed=1, limit=1)


def test_invalid_topology_or_clock() -> None:
    defaults: dict[str, Any] = dict(nodes=1, slots=1, speed=1, policy="pack", limit=1)
    for arg in (
        dict(nodes=7),
        dict(slots=0),
        dict(limit=201),
        dict(speed=True),
        dict(speed=0),
        dict(speed=float("nan")),
        dict(policy="random"),
    ):
        with pytest.raises(ValueError):
            replay(load_jobs(), **(defaults | arg))
