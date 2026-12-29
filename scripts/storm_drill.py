"""Run complete STORM drills in a new private home and verify exported evidence.

Invoke from a locked Mini source checkout. No command accepts a remote target.
"""

from __future__ import annotations

import argparse
import hashlib
import io
import json
import re
import subprocess
import sys
import time
import zipfile
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import psutil

MINI = Path(__file__).resolve().parents[1]


def verify(data: bytes, run_id: str) -> dict[str, Any]:
    with zipfile.ZipFile(io.BytesIO(data)) as z:
        names = {"SHA256SUMS", "evidence.json", "requests.csv", "aiperf.jsonl", "README.txt"}
        if len(z.namelist()) != len(names) or set(z.namelist()) != names:
            raise RuntimeError("unexpected bundle content")
        found = set()
        for line in z.read("SHA256SUMS").decode().splitlines():
            digest, name = line.split("  ")
            if hashlib.sha256(z.read(name)).hexdigest() != digest:
                raise RuntimeError("invalid bundle checksum")
            found.add(name)
        if found != names - {"SHA256SUMS"}:
            raise RuntimeError("missing bundle checksum")
        report: dict[str, Any] = json.loads(z.read("evidence.json"))
        plan = json.dumps(
            report["load"],
            allow_nan=False,
            ensure_ascii=False,
            sort_keys=True,
            separators=(",", ":"),
        ).encode()
        if hashlib.sha256(plan).hexdigest() != report["run"]["load_hash"]:
            raise RuntimeError("load digest differs from plan")
        events = report["events"]
        if (
            report["run"]["run_id"] != run_id
            or len(events) != report["run"]["watermark"]
            or any(e["seq"] != n for n, e in enumerate(events, 1))
        ):
            raise RuntimeError("incomplete event sequence")
        timeline = [e["detail"] for e in events if e["kind"] == "request"]
        if sorted(row["request_id"] for row in timeline) != sorted(
            row["request_id"] for row in report["load"]
        ):
            raise RuntimeError("planned and observed request sets differ")
        total = sum(r["status"] == 200 and not r["error"] for r in timeline)
        metrics = report["run"]["metrics"]
        if (
            metrics["total"] != len(timeline)
            or metrics["errors"] != len(timeline) - total
            or total != metrics["ok"]
            or not total
        ):
            raise RuntimeError("success count mismatch or no successful request")
        return report


def verify_outcomes(report: dict[str, Any], spec: dict[str, Any]) -> None:
    """Require a matching baseline, injection and recovery for every preset fault."""
    if report["run"]["config"] != spec:
        raise RuntimeError("experiment configuration changed")
    stages: dict[str, dict[str, dict[str, Any]]] = {}
    for event in report["events"]:
        kind = event["kind"]
        if kind not in ("baseline", "fault", "recovery"):
            continue
        group = stages.setdefault(event["detail"]["fault_id"], {})
        if kind in group:
            raise RuntimeError("duplicate fault stage")
        group[kind] = event

    plan = sorted(spec["faults"], key=lambda item: item["at_ms"])
    if set(stages) != {f"fault-{n + 1}" for n in range(len(plan))}:
        raise RuntimeError("fault IDs differ from plan")
    for n, expected in enumerate(plan, 1):
        group = stages[f"fault-{n}"]
        if list(group) != ["baseline", "fault", "recovery"]:
            raise RuntimeError("missing or out-of-order fault stages")
        before = group["baseline"]["detail"]
        fault = group["fault"]["detail"]
        after = group["recovery"]["detail"]
        if (
            any(fault[k] != expected[k] for k in ("kind", "replica_id", "duration_ms"))
            or group["fault"]["at_ms"] < expected["at_ms"]
            or fault["replica_id"] not in fault["affected"]
            or not before["audit"]["ok"]
            or not after["verified"]
            or not after["audit"]["ok"]
            or any(
                before[k] != fault[k] or after[k] != fault[k]
                for k in ("kind", "worker_id", "replica_id", "affected")
            )
        ):
            raise RuntimeError("fault target, schedule or audit differs from plan")

    for event in report["events"]:
        if event["kind"] != "request":
            continue
        row = event["detail"]
        if row["status"] == 200 and not row["error"]:
            continue
        if spec["preset"] == "02" and row["status"] == 429 and row["error"] == "queue_full":
            continue
        # Only predeclared, matching fault windows explain the following
        # outcomes. Correlation is not proof of causation.
        for group in stages.values():
            fault = group["fault"]["detail"]
            if (
                row["replica_id"] not in fault["affected"]
                or row["worker_id"] != fault["worker_id"]
                or event["at_ms"] < group["fault"]["at_ms"]
                or row["client_started_ms"] > group["recovery"]["at_ms"]
            ):
                continue
            if (
                fault["kind"] in ("node", "crash", "disconnect")
                and row["status"] in (502, 503)
                and row["error"] == "UPSTREAM_DISCONNECTED"
            ) or (
                fault["kind"] in ("heartbeat", "lease")
                and row["status"] == 503
                and row["error"] == "execution_revoked"
            ):
                break
        else:
            raise RuntimeError(f"unexpected request outcome: {row['request_id']}")


def rss(tree: psutil.Process) -> int:
    value = 0
    for child in [tree, *tree.children(recursive=True)]:
        try:
            value += child.memory_info().rss
        except psutil.NoSuchProcess:
            continue
    return value


def exercise(
    origin: str, output: Path, tree: psutil.Process, choices: list[str]
) -> list[dict[str, Any]]:
    results = []
    prefix = "/api/storm"
    with httpx.Client(base_url=origin, trust_env=False, timeout=15) as c:
        c.get("/storm").raise_for_status()
        catalog = c.get(prefix + "/catalog").raise_for_status().json()
        headers = {"Origin": origin, "X-Storm-Token": catalog["token"]}
        for name in choices:
            spec = next(p["config"] for p in catalog["presets"] if p["id"] == name)
            label = name
            baseline = None
            for policy in ["pack", "spread"] if name == "07" else [spec["policy"]]:
                peak = rss(tree)
                started = time.monotonic()
                spec["policy"] = policy
                headers["X-Action-Id"] = str(uuid4())
                created = (
                    c.post(prefix + "/runs", json=spec, headers=headers).raise_for_status().json()
                )
                rid = created["run_id"]
                url = prefix + "/runs/" + rid
                while True:
                    peak = max(peak, rss(tree))
                    current = c.get(url).raise_for_status().json()
                    if current["status"] not in ("starting", "running", "paused", "stopping"):
                        break
                    if time.monotonic() - started > 205:
                        raise TimeoutError(rid)
                    time.sleep(0.25)
                if current["status"] != "completed" or not current["consistency"]["ok"]:
                    raise RuntimeError(f"{rid} {current['status']}: {current.get('error')}")
                blob = c.get(url + "/export?format=zip").raise_for_status().content
                report = verify(blob, rid)
                if report["run"]["metrics"] != current["metrics"]:
                    raise RuntimeError("exported and live metrics differ")
                duration = round(time.monotonic() - started, 3)
                metrics = current["metrics"]
                summary = {
                    "preset": label,
                    "policy": policy,
                    "run_id": rid,
                    "engine": catalog["engine"],
                    "network": catalog["network"],
                    "elapsed_ms": current["elapsed_ms"],
                    "wall_s": duration,
                    "peak_tree_rss_mib": round(peak / 1048576, 1),
                    "idle_tree_rss_mib": round(rss(tree) / 1048576, 1),
                    "metrics": metrics,
                    "load_hash": current["load_hash"],
                    "consistency": current["consistency"],
                    "recovery": [e["detail"] for e in report["events"] if e["kind"] == "recovery"],
                    "events": len(report["events"]),
                    "zip_sha256": hashlib.sha256(blob).hexdigest(),
                }
                verify_outcomes(report, spec)
                if name == "07":
                    if baseline:
                        compare = (
                            c.get(prefix + "/compare", params={"left": baseline, "right": rid})
                            .raise_for_status()
                            .json()
                        )
                        if not compare["same_load"]:
                            raise RuntimeError("A/B load changed")
                        summary["delta"] = compare["delta"]
                    baseline = rid
                (output / f"{label}-{policy}-{rid}.zip").write_bytes(blob)
                results.append(summary)
                (output / "results.json").write_text(
                    json.dumps(results, ensure_ascii=False, indent=2, allow_nan=False) + "\n",
                    encoding="utf8",
                )
                print(
                    label,
                    policy,
                    current["status"],
                    metrics["ok"],
                    "/",
                    metrics["total"],
                    duration,
                    "s",
                    summary["peak_tree_rss_mib"],
                    "MiB",
                    flush=True,
                )
    return results


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument(
        "--web", type=Path, default=MINI.parent / "Convergence/web/observatory/dist"
    )
    parser.add_argument("--llmd", type=Path)
    parser.add_argument("--toxiproxy", type=Path)
    parser.add_argument(
        "--presets",
        nargs="+",
        choices=[f"{n:02}" for n in range(1, 11)],
        default=[f"{n:02}" for n in range(1, 11)],
    )
    args = parser.parse_args()
    output = args.output.resolve()
    output.mkdir(mode=0o700, parents=True, exist_ok=False)
    home = output / "lab"

    @contextmanager
    def lab() -> Iterator[tuple[str, psutil.Process]]:
        argv = [
            sys.executable,
            "-m",
            "storm",
            "serve",
            "--web",
            str(args.web.resolve()),
            "--home",
            str(home),
        ]
        for option in ("llmd", "toxiproxy"):
            if path := getattr(args, option):
                argv.extend(["--" + option, str(path.resolve())])
        with (output / "service.log").open("ab") as log:
            child = subprocess.Popen(
                argv, cwd=MINI, stdin=subprocess.DEVNULL, stdout=log, stderr=log
            )
        try:
            limit = time.monotonic() + 45
            while not (home / "service.json").exists():
                if child.poll() is not None or time.monotonic() > limit:
                    raise RuntimeError("startup failed; see service.log")
                time.sleep(0.05)
            owner = json.loads((home / "service.json").read_bytes())
            url = owner["url"]
            proc = psutil.Process(owner["pid"])
            tree = psutil.Process(child.pid)
            match = re.fullmatch(r"http://127[.]0[.]0[.]1:([0-9]+)/storm", url)
            # On Windows a virtualenv may use a small forwarding process.
            if not (
                match
                and (proc == tree or proc in tree.children(recursive=True))
                and proc.create_time() == owner["start"]
                and any(
                    c.status == psutil.CONN_LISTEN
                    and c.laddr.ip == "127.0.0.1"
                    and c.laddr.port == int(match[1])
                    for c in proc.net_connections(kind="tcp4")
                )
            ):
                raise RuntimeError("unexpected STORM process")
            yield url, proc
        finally:
            if child.poll() is None:
                try:
                    subprocess.run(
                        [sys.executable, "-m", "storm", "stop", "--home", str(home)],
                        cwd=MINI,
                        check=True,
                        capture_output=True,
                        timeout=40,
                    )
                    child.wait(timeout=5)
                finally:
                    if child.poll() is None:
                        for owned in reversed(psutil.Process(child.pid).children(recursive=True)):
                            with suppress(psutil.NoSuchProcess):
                                owned.kill()
                        child.kill()
                        child.wait(timeout=5)
                        raise RuntimeError("drill forced shutdown")

    with lab() as (url, tree):
        results = exercise(url.removesuffix("/storm"), output, tree, args.presets)
        if tree.children(recursive=True):
            raise RuntimeError("child still running after final run")
    # Re-open the persisted results without relying on a process cache.
    retained = results[-40:]
    with lab() as (new, _):
        with httpx.Client(base_url=new.removesuffix("/storm"), trust_env=False, timeout=10) as c:
            for row in retained:
                rid = row["run_id"]
                latest = c.get("/api/storm/runs/" + rid).raise_for_status().json()
                if latest["metrics"] != row["metrics"] or latest["watermark"] != row["events"]:
                    raise RuntimeError("state changed after restart")
                report = verify(
                    c.get(f"/api/storm/runs/{rid}/export?format=zip").raise_for_status().content,
                    rid,
                )
                verify_outcomes(report, latest["config"])
    print(f"{len(retained)} of {len(results)} checksummed runs verified after restart")


if __name__ == "__main__":
    main()
