"""CLI startup failure ownership and sequential A/B admission."""

import argparse
import json
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import httpx
import psutil
import pytest

from storm import __main__ as cli
from storm.archive import digest
from storm.config import presets
from storm.traffic import plan


def test_startup_timeout_reaps_forwarded_interpreter(tmp_path: Path) -> None:
    # A real launcher waits for another interpreter that never publishes readiness.
    marker = tmp_path / "started"
    serve = (
        "import os, pathlib, sys, time; "
        "pathlib.Path(sys.argv[1]).write_text(str(os.getpid())); time.sleep(60)"
    )
    wrapper = "import subprocess,sys; subprocess.run([sys.executable, '-c', *sys.argv[1:]])"
    proc = subprocess.Popen([sys.executable, "-c", wrapper, serve, str(marker)], cwd=tmp_path)
    try:
        deadline = time.monotonic() + 12
        while not marker.is_file() or not marker.stat().st_size:
            assert proc.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        interpreter = psutil.Process(int(marker.read_text()))
        assert interpreter in psutil.Process(proc.pid).children(recursive=True)
        with pytest.raises(RuntimeError, match="startup timed out"):
            cli._await_start(proc, argparse.Namespace(home=tmp_path), timeout=0.05)
        assert proc.poll() is not None
        assert not interpreter.is_running()
    finally:
        if proc.poll() is None:
            for child in reversed(psutil.Process(proc.pid).children(recursive=True)):
                child.kill()
            proc.kill()
            proc.wait(timeout=5)


@pytest.mark.parametrize("fault", ["", "manual", "changed", "interloper", "paused", "conflict"])
def test_demo_pair_respects_first_run_and_load(monkeypatch: pytest.MonkeyPatch, fault: str) -> None:
    opened: list[str] = []
    monkeypatch.setattr(cli.webbrowser, "open", opened.append)
    sent: list[dict[str, Any]] = []
    keys: set[str] = set()
    origin = "http://127.0.0.1:34567"
    url = origin + "/storm"

    def respond(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if path.endswith("/catalog"):
            return httpx.Response(200, json={"presets": presets(), "token": "private-test-only"})
        if req.method == "POST":
            assert path == "/api/storm/runs" and req.headers["origin"] == origin
            assert req.headers["x-action-id"] not in keys
            keys.add(req.headers["x-action-id"])
            spec = json.loads(req.content)
            sent.append(spec)
            if len(sent) == 2 and fault == "conflict":
                return httpx.Response(409)
            return httpx.Response(
                200, json={"run_id": spec["policy"], "load_hash": digest(plan(spec))}
            )
        assert opened == [url]
        if path.endswith("/events"):
            kind = "action" if fault == "manual" else "run"
            return httpx.Response(200, json={"events": [{"kind": kind, "seq": 1}]})
        if path.endswith("/runs"):
            latest = "other" if fault == "interloper" else "pack"
            return httpx.Response(200, json={"runs": [{"run_id": latest}]})
        spec = sent[-1]
        assert path == "/api/storm/runs/" + spec["policy"]
        return httpx.Response(
            200,
            json={
                "run_id": spec["policy"],
                "load_hash": "different" if fault == "changed" else digest(plan(spec)),
                "status": "paused" if fault == "paused" else "completed",
                "consistency": {"ok": True},
                "config": spec,
                "watermark": 1,
            },
        )

    with httpx.Client(base_url=origin, transport=httpx.MockTransport(respond)) as client:
        if fault:
            with pytest.raises(httpx.HTTPStatusError if fault == "conflict" else RuntimeError):
                cli._demo(client, url, "07", True)
        else:
            cli._demo(client, url, "07", True)
    assert opened == [url] and sent[0]["policy"] == "pack"
    if fault in ("", "conflict"):
        assert sent == [sent[0], dict(sent[0], policy="spread")]
    else:
        assert len(sent) == 1


@pytest.mark.skipif(sys.platform != "win32", reason="Windows file handle sharing")
def test_stop_waits_for_log_release_after_unpublish(tmp_path: Path) -> None:
    service = """
import sys, time
from pathlib import Path
from storm.__main__ import publish
home = Path(sys.argv[1])
publish(home, "http://127.0.0.1:0/storm", "test")
deadline = time.monotonic()+15
while not (home / "stop").exists() and time.monotonic()<deadline:
    time.sleep(.02)
(home / "service.json").unlink()
time.sleep(.6)
"""
    log = tmp_path / "service.log"
    with log.open("wb") as f:
        child = subprocess.Popen([sys.executable, "-c", service, str(tmp_path)], stdout=f)
    try:
        deadline = time.monotonic() + 10
        while not (owned := cli.running(tmp_path)):
            assert child.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        cli._stop(tmp_path, owned)
        log.rename(tmp_path / "retired.log")
    finally:
        child.wait(timeout=20)
