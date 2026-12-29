"""Windows only. Run from the trusted Mini root with its .venv Python.

Inject one hard service exit per backend. Use only a local, trusted Observatory
dist and, optionally, the two pinned Windows sidecars. Output must not exist.
Only aggregate counts, timings and digests leave the private temporary homes.
"""

from __future__ import annotations

import argparse
import hashlib
import importlib
import io
import json
import os
import re
import subprocess
import sys
import tempfile
import time
import uuid
import zipfile
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

import httpx
import psutil

if TYPE_CHECKING or sys.platform == "win32":
    api = importlib.import_module("win32api")
    wp = importlib.import_module("win32process")
    wj = importlib.import_module("win32job")
    ev = importlib.import_module("win32event")

Report = dict[str, Any]
SPEC = {"nodes": 2, "replicas": 1, "count": 48, "rate": 3.0, "seed": 42}


def check(ok: bool, message: str) -> None:
    if not ok:
        raise RuntimeError(message)


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def fingerprint(web: Path, sidecars: Path | None) -> Report:
    inputs = [*sorted(Path("storm").glob("*.py")), Path("scripts/observatory_job.py")]
    result = {
        "source": sha(
            b"".join(
                path.name.encode() + hashlib.sha256(path.read_bytes()).digest() for path in inputs
            )
        ),
        "web_index": sha((web / "index.html").read_bytes()),
    }
    if sidecars:
        for name in ("storm-llmd.exe", "toxiproxy.exe"):
            with (sidecars / name).open("rb") as stream:
                result[name] = hashlib.file_digest(stream, "sha256").hexdigest()
    return result


def wait_for(test: Callable[[], bool], seconds: float = 40) -> None:
    deadline = time.monotonic() + seconds
    while not test():
        if time.monotonic() > deadline:
            raise TimeoutError("condition timeout")
        time.sleep(0.075)


def active(job: Any) -> int:
    return int(
        wj.QueryInformationJobObject(job, wj.JobObjectBasicAccountingInformation)["ActiveProcesses"]
    )


@contextmanager
def safety_net(report: Report) -> Iterator[Any]:
    # This handle stays open in the probe, outside the job. Closing it during
    # observation would invalidate the test by forcing the entire subtree down.
    job = wj.CreateJobObject(None, "storm-probe-" + uuid.uuid4().hex)
    if api.GetLastError() == 183:
        job.Close()
        raise RuntimeError("job name collision")
    try:
        key = wj.JobObjectExtendedLimitInformation
        info = wj.QueryInformationJobObject(job, key)
        info["BasicLimitInformation"]["LimitFlags"] = wj.JOB_OBJECT_LIMIT_KILL_ON_JOB_CLOSE
        wj.SetInformationJobObject(job, key, info)
        check(active(job) == 0, "job not empty")
        yield job
    finally:
        try:
            report["fallback_count"] = active(job)
            if report["fallback_count"]:
                wj.TerminateJobObject(job, 128)
                wait_for(lambda: active(job) == 0, 10)
        finally:
            job.Close()


def spawn(job: Any, args: list[str]) -> psutil.Process:
    env = {
        k: os.environ[k] for k in ("SYSTEMROOT", "WINDIR", "TEMP", "TMP", "PATH") if k in os.environ
    }
    env.update(PYTHONUTF8="1", PYTHONNOUSERSITE="1", PYTHONDONTWRITEBYTECODE="1")
    exe = sys.executable
    ph, th, pid, _ = wp.CreateProcess(
        exe,
        subprocess.list2cmdline([exe, *args]),
        None,
        None,
        False,
        wp.CREATE_SUSPENDED | 0x08000000,
        env,
        str(Path.cwd()),
        wp.STARTUPINFO(),
    )
    try:
        wj.AssignProcessToJobObject(job, ph)
        check(wj.IsProcessInJob(ph, job), "job assignment failed")
        wp.ResumeThread(th)
        return psutil.Process(pid)
    except BaseException:
        api.TerminateProcess(ph, 127)
        raise
    finally:
        th.Close()
        ph.Close()


@contextmanager
def member(proc: psutil.Process, job: Any, *, target: bool = False) -> Iterator[Any]:
    # SYNCHRONIZE | PROCESS_QUERY_INFORMATION. Only the verified service
    # gets PROCESS_TERMINATE and the same handle stays pinned across checks.
    ph = api.OpenProcess(0x100000 | 0x400 | int(target), False, proc.pid)
    try:
        check(wj.IsProcessInJob(ph, job) and proc.is_running(), "not a live owned process")
        yield ph
    finally:
        ph.Close()


def listeners(proc: psutil.Process) -> list[int]:
    rows = [c.laddr for c in proc.net_connections(kind="tcp4") if c.status == psutil.CONN_LISTEN]
    check(all(a.ip == "127.0.0.1" for a in rows), "non-local listener")
    return [a.port for a in rows]


@dataclass
class Service:
    job: Any
    launcher: psutil.Process
    args: list[str]
    proc: psutil.Process
    started: float
    port: int

    def validate(self) -> None:
        with member(self.proc, self.job):
            check(
                self.proc.create_time() == self.started
                and self.launcher.is_running()
                and (
                    self.proc == self.launcher
                    or self.proc in self.launcher.children(recursive=True)
                )
                and self.proc.cmdline()[1:] == self.args
                and Path(self.proc.exe()).samefile(getattr(sys, "_base_executable", sys.executable))
                and self.port in listeners(self.proc),
                "service identity mismatch",
            )

    def inspect(self, sidecars: Path | None, report: Report) -> list[psutil.Process]:
        self.validate()
        tree = [self.launcher, *self.launcher.children(recursive=True)]
        counts = {"sim": 0, "storm-llmd.exe": 0, "toxiproxy.exe": 0}
        total = 0
        for child in tree:
            with member(child, self.job):
                ports = listeners(child)
                total += len(ports)
                if child in (self.proc, self.launcher):
                    continue
                exe = Path(child.exe())
                if exe.name.lower() == "conhost.exe":
                    check(
                        exe.samefile(Path(os.environ["SYSTEMROOT"]) / "System32/conhost.exe")
                        and not ports,
                        "unexpected console",
                    )
                    continue
                check(child in self.proc.children(recursive=True), "unexpected process")
                if sidecars:
                    check(
                        exe.name in ("storm-llmd.exe", "toxiproxy.exe")
                        and exe.samefile(sidecars / exe.name),
                        "unexpected sidecar",
                    )
                    role = exe.name
                else:
                    check(child.cmdline()[1:3] == ["-m", "storm.sim"], "unexpected replica")
                    role = "sim"
                if ports:
                    counts[role] += 1
        expected = (0, 2, 1) if sidecars else (2, 0, 0)
        check(
            tuple(counts.values()) == expected and len(tree) == active(self.job), "incomplete tree"
        )
        report.update(processes=len(tree), listening_roles=counts, listeners=total)
        return tree

    def interrupt(self, sidecars: Path | None, report: Report) -> None:
        tree = self.inspect(sidecars, report)
        with member(self.proc, self.job, target=True) as ph:
            self.validate()
            start = time.monotonic()
            api.TerminateProcess(ph, 137)
            check(ev.WaitForSingleObject(ph, 3000) == 0, "termination timeout")
        observations: list[dict[str, int]] = []
        report["samples"] = observations
        for delay in (0.1, 0.5, 1, 2, 4):
            time.sleep(max(0, start + delay - time.monotonic()))
            total = 0
            for child in tree:
                try:
                    if child.is_running():
                        with member(child, self.job):
                            total += len(listeners(child))
                except (psutil.NoSuchProcess, api.error, RuntimeError):
                    if child.is_running():
                        raise
            observations.append(
                dict(
                    ms=round((time.monotonic() - start) * 1000),
                    active=active(self.job),
                    listeners=total,
                )
            )


def launch(home: Path, web: Path, sidecars: Path | None, job: Any) -> Service:
    args = ["-B", "-m", "storm", "serve", "--home", str(home), "--web", str(web), "--port", "0"]
    if sidecars:
        args += [
            "--llmd",
            str(sidecars / "storm-llmd.exe"),
            "--toxiproxy",
            str(sidecars / "toxiproxy.exe"),
        ]
    launcher = spawn(job, args)
    registry = home / "service.json"

    def ready() -> bool:
        check(launcher.is_running(), "launcher exited")
        if not registry.is_file():
            return False
        # A hard exit leaves the old registry in place. Only inspect this launcher's tree.
        entry = json.loads(registry.read_bytes())
        return any(
            p.pid == entry["pid"] and p.create_time() == entry["start"]
            for p in [launcher, *launcher.children(recursive=True)]
        )

    wait_for(ready)
    entry = json.loads(registry.read_bytes())
    match = re.fullmatch(r"http://127\.0\.0\.1:([1-9]\d{0,4})/storm", entry["url"])
    if not match:
        raise RuntimeError("invalid local origin")
    service = Service(
        job, launcher, args, psutil.Process(entry["pid"]), entry["start"], int(match[1])
    )
    service.validate()
    return service


def interrupt(s: Service, home: Path, sidecars: Path | None, report: Report) -> str:
    origin = f"http://127.0.0.1:{s.port}"
    with httpx.Client(base_url=origin + "/api/storm/", trust_env=False, timeout=8) as client:
        catalog = client.get("catalog").raise_for_status().json()
        expected = ("llm-d", "toxiproxy") if sidecars else ("native", "native")
        check((catalog["engine"], catalog["network"]) == expected, "wrong backend")
        s.validate()
        response = client.post(
            "runs",
            json=SPEC,
            headers={
                "Origin": origin,
                "X-Storm-Token": catalog["token"],
                "X-Action-Id": str(uuid.uuid4()),
            },
        )
        rid = str(response.raise_for_status().json()["run_id"])
        check(re.fullmatch("[a-f0-9]{32}", rid) is not None, "invalid run ID")
        checkpoint = home / "runs" / rid / "state.json"

        def recorded() -> bool:
            snap = json.loads(checkpoint.read_bytes())
            check(snap["status"] in {"starting", "running"}, "run ended before injection")
            return snap["status"] == "running" and int(snap["metrics"]["ok"]) >= 2

        wait_for(recorded)
        s.validate()
        state = client.get("runs/" + rid).raise_for_status().json()
        check(state["status"] == "running", "expected running")
    s.interrupt(sidecars, report)
    snap = json.loads(checkpoint.read_bytes())
    check(snap["status"] == "running", "unexpected final checkpoint")
    report.update(checkpoint_ok=snap["metrics"]["ok"], checkpoint_watermark=snap["watermark"])
    return rid


def recover(s: Service, home: Path, rid: str, report: Report) -> None:
    with httpx.Client(
        base_url=f"http://127.0.0.1:{s.port}/api/storm/", trust_env=False, timeout=8
    ) as client:
        listing = client.get("runs").raise_for_status().json()
        check(
            listing["unreadable"] == 0
            and len(listing["runs"]) == 1
            and listing["runs"][0]["status"] == "interrupted",
            "missing interrupted run",
        )
        s.validate()
        state = client.get("runs/" + rid).raise_for_status().json()
        check(
            state["run_id"] == rid
            and state["status"] == "interrupted"
            and state["consistency"] is None,
            "incorrect recovery",
        )
        s.validate()
        data = client.get("runs/" + rid + "/export").raise_for_status().content
        with zipfile.ZipFile(io.BytesIO(data)) as archive:
            files = {"evidence.json", "requests.csv", "README.txt", "aiperf.jsonl"}
            check(
                archive.testzip() is None and set(archive.namelist()) == files | {"SHA256SUMS"},
                "unexpected archive contents",
            )
            for row in archive.read("SHA256SUMS").decode().splitlines():
                digest, name = row.split("  ")
                files.remove(name)
                check(sha(archive.read(name)) == digest, "export digest mismatch")
            payload = json.loads(archive.read("evidence.json"))
            events = len(payload["events"])
            check(
                not files
                and payload["run"] == state
                and events >= state["watermark"]
                and len(payload["load"]) == SPEC["count"],
                "export incomplete",
            )
            report.update(
                status=state["status"],
                ok=state["metrics"]["ok"],
                watermark=state["watermark"],
                events=events,
                zip_sha256=sha(data),
            )
    s.validate()
    registry = home / "service.json"
    info = json.loads(registry.read_bytes())
    check(info["pid"] == s.proc.pid and info["start"] == s.started, "service replaced")
    with (home / "stop").open("x", encoding="ascii") as signal:
        signal.write(info["nonce"])
    wait_for(lambda: active(s.job) == 0, 12)
    check(not registry.exists(), "registry not retired")


def trial(output: Path, web: Path, sidecars: Path | None) -> None:
    mode = "go" if sidecars else "native"
    crash: Report = {}
    restart: Report = {}
    initial = fingerprint(web, sidecars)
    report: Report = dict(
        mode=mode, inputs=initial, config=SPEC, crash=crash, restart=restart, passed=False
    )
    try:
        with tempfile.TemporaryDirectory(dir=output) as td:
            home = Path(td)
            with safety_net(crash) as job:
                rid = interrupt(launch(home, web, sidecars, job), home, sidecars, crash)
            with safety_net(restart) as job:
                recover(launch(home, web, sidecars, job), home, rid, restart)
        check(not crash["fallback_count"] and not restart["fallback_count"], "fallback required")
        check(
            restart["watermark"] == crash["checkpoint_watermark"]
            and restart["ok"] == crash["checkpoint_ok"],
            "checkpoint mismatch",
        )
        check(fingerprint(web, sidecars) == initial, "inputs changed during probe")
        report["passed"] = True
    finally:
        with (output / (mode + ".json")).open("x", encoding="utf8") as f:
            json.dump(report, f, indent=2)
    print(mode, "PASS")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--web", type=Path, required=True)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--sidecars", type=Path, help="add llm-d and Toxiproxy test")
    args = parser.parse_args()
    if sys.platform != "win32":
        parser.error("requires Windows")
    if not Path("storm/__main__.py").is_file() or not Path(sys.executable).samefile(
        ".venv/Scripts/python.exe"
    ):
        parser.error("run from Mini root with its .venv Python")
    for path in (args.web, args.output, args.sidecars):
        if path and str(path.absolute()).startswith("\\\\"):
            parser.error("local paths required")
    web = args.web.resolve(strict=True)
    sidecars = args.sidecars.resolve(strict=True) if args.sidecars else None
    output = args.output.absolute()
    check((web / "index.html").is_file() and (web / "assets").is_dir(), "invalid web build")
    output.mkdir(mode=0o700)
    trial(output, web, None)
    if sidecars:
        trial(output, web, sidecars)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        detail = str(exc) if type(exc) in (RuntimeError, TimeoutError) else type(exc).__name__
        raise SystemExit("Probe failed: " + detail) from None
