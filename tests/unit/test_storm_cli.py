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


def test_stale_owner_cannot_signal_or_retire_successor(tmp_path: Path) -> None:
    cli.publish(tmp_path, "http://127.0.0.1:0/storm", "first")
    old = cli.running(tmp_path)
    assert old
    cli.publish(tmp_path, old["url"], "second")
    current = cli.running(tmp_path)
    assert current and current["nonce"] == "second"
    stop = tmp_path / "stop"
    stop.write_bytes(b"second")
    with pytest.raises(RuntimeError, match="owner changed"):
        cli._stop(tmp_path, old)
    cli._retire(tmp_path, "first")
    assert cli.running(tmp_path) == current and stop.read_bytes() == b"second"
    stale = current | {"start": current["start"] - 1}
    (tmp_path / "service.json").write_text(json.dumps(stale), encoding="utf8")
    with pytest.raises(RuntimeError, match="process changed"):
        cli._stop(tmp_path, stale)
    assert stop.read_bytes() == b"second"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows file handle sharing")
def test_busy_publication_preserves_record_and_retries(tmp_path: Path) -> None:
    from threading import Timer

    cli.publish(tmp_path, "http://127.0.0.1:0/storm", "old")
    record = tmp_path / "service.json"
    with record.open("rb") as reader:
        with pytest.raises(PermissionError) as exc:
            cli.publish(tmp_path, "http://127.0.0.1:0/storm", "new")
        assert getattr(exc.value, "winerror", None) in (5, 32)
        assert json.loads(record.read_bytes())["nonce"] == "old"
        assert not (tmp_path / "service.new").exists()
        release = Timer(0.12, reader.close)
        release.start()
        try:
            cli.publish(tmp_path, "http://127.0.0.1:0/storm", "new")
        finally:
            release.join()
    assert json.loads(record.read_bytes())["nonce"] == "new"


@pytest.mark.skipif(sys.platform != "win32", reason="Windows file handle sharing")
@pytest.mark.parametrize("persistent", [False, True])
def test_shutdown_unlink_sharing_violation(tmp_path: Path, persistent: bool) -> None:
    from threading import Timer

    service = """
import sys, time
from pathlib import Path
from storm.__main__ import publish, _retire
home = Path(sys.argv[1])
publish(home, "http://127.0.0.1:0/storm", "test")
deadline = time.monotonic()+15
while not (home / "stop").exists() and time.monotonic()<deadline:
    time.sleep(.01)
_retire(home, "test")
"""
    record = tmp_path / "service.json"
    log = tmp_path / "service.log"
    with log.open("wb") as f:
        child = subprocess.Popen([sys.executable, "-c", service, str(tmp_path)], stderr=f)
    try:
        deadline = time.monotonic() + 10
        while not (owned := cli.running(tmp_path)):
            assert child.poll() is None and time.monotonic() < deadline
            time.sleep(0.05)
        with record.open("rb") as reader:
            if persistent:
                with pytest.raises(
                    RuntimeError, match=r"exited with an error|stale service record"
                ):
                    cli._stop(tmp_path, owned)
            else:
                release = Timer(0.2, reader.close)
                release.start()
                try:
                    cli._stop(tmp_path, owned)
                finally:
                    release.join()
    finally:
        child.wait(timeout=20)
    assert not (tmp_path / "stop").exists()
    if persistent:
        assert child.returncode != 0 and record.exists()
        assert b"WinError 32" in log.read_bytes()
    else:
        assert child.returncode == 0 and not record.exists()
        assert log.stat().st_size == 0


@pytest.mark.skipif(sys.platform != "win32", reason="Windows byte range lock")
def test_locked_owner_read_does_not_report_absent(tmp_path: Path) -> None:
    from importlib import import_module
    from threading import Timer

    msvcrt = import_module("msvcrt")

    cli.publish(tmp_path, "http://127.0.0.1:0/storm", "owned")
    with (tmp_path / "service.json").open("r+b") as reader:
        msvcrt.locking(reader.fileno(), msvcrt.LK_NBLCK, 1)
        with pytest.raises(PermissionError):
            cli.running(tmp_path)
        release = Timer(0.12, reader.close)
        release.start()
        try:
            current = cli.running(tmp_path)
            assert current and current["nonce"] == "owned"
        finally:
            release.join()
