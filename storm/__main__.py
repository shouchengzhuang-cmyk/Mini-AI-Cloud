"""Launch and retire one dedicated STORM process without targeting any other service."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import secrets
import socket
import subprocess
import sys
import time
import webbrowser
from collections.abc import Iterator
from contextlib import contextmanager, suppress
from pathlib import Path
from typing import Any
from uuid import uuid4

import httpx
import psutil

from storm.archive import Archive, canonical, digest
from storm.config import WATCHDOG, presets
from storm.traffic import plan

SOURCE = Path(__file__).resolve().parents[1]
DEFAULT_HOME = SOURCE / ".storm"
DEFAULT_WEB = SOURCE.parent / "Convergence" / "web" / "observatory" / "dist"
MARK = "mini-storm-home-v1"


def prepare(home: Path) -> None:
    home.mkdir(parents=True, exist_ok=True, mode=0o700)
    marker = home / "owner"
    if home.is_symlink() or home.is_junction() or marker.is_symlink():
        raise ValueError("invalid home")
    if not marker.exists() and not any(home.iterdir()):
        with marker.open("x", encoding="utf8") as f:
            f.write(MARK)
    if not marker.is_file() or marker.read_text(encoding="utf8") != MARK:
        raise ValueError("use an empty directory dedicated to STORM")
    for name in ("runs", "service.json", "service.log", "lock", "stop", "service.new"):
        p = home / name
        if p.is_symlink() or p.is_junction() or (p.is_file() and p.stat().st_nlink != 1):
            raise ValueError("linked service path")


@contextmanager
def exclusive(home: Path) -> Iterator[None]:
    with (home / "lock").open("a+b") as f:
        if f.tell() == 0:
            f.write(b".")
            f.flush()
        f.seek(0)
        if sys.platform == "win32":
            import msvcrt

            msvcrt.locking(f.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(f, fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def running(home: Path) -> dict[str, Any] | None:
    try:
        info = json.loads((home / "service.json").read_bytes())
        proc = psutil.Process(info["pid"])
        if (
            proc.create_time() == info["start"]
            and proc.is_running()
            and proc.status() != psutil.STATUS_ZOMBIE
        ):
            return dict(info)
    except (psutil.Error, FileNotFoundError, ValueError, KeyError, TypeError):
        pass
    return None


def _configuration(args: argparse.Namespace) -> str:
    return digest([str(SOURCE), str(args.web.resolve()), bool(args.llmd), bool(args.toxiproxy)])


def owned_url(info: dict[str, Any]) -> str:
    url = str(info.get("url", ""))
    match = re.fullmatch(r"http://127[.]0[.]0[.]1:([1-9][0-9]{0,4})/storm", url)
    if match:
        proc = psutil.Process(info["pid"])
        args = proc.cmdline()
        if (
            proc.create_time() == info["start"]
            and any(args[i : i + 3] == ["-m", "storm", "serve"] for i in range(len(args) - 2))
            and any(
                c.status == psutil.CONN_LISTEN
                and c.laddr.ip == "127.0.0.1"
                and c.laddr.port == int(match[1])
                for c in proc.net_connections(kind="tcp4")
            )
        ):
            return url
    raise RuntimeError("invalid STORM listener identity")


def _reuse(info: dict[str, Any], args: argparse.Namespace) -> dict[str, Any]:
    url = owned_url(info)
    if info.get("configuration") != _configuration(args) or (
        args.port and url != f"http://127.0.0.1:{args.port}/storm"
    ):
        raise RuntimeError(
            "different web, engine, network or port; stop the current STORM lab first"
        )
    return info


def publish(home: Path, url: str, nonce: str, configuration: str = "") -> None:
    info = dict(
        pid=os.getpid(),
        start=psutil.Process().create_time(),
        url=url,
        nonce=nonce,
        configuration=configuration,
    )
    tmp = home / "service.new"
    tmp.write_bytes(canonical(info))
    os.replace(tmp, home / "service.json")


async def serve(args: argparse.Namespace) -> None:
    import uvicorn

    from storm.api import Controller, app_for
    from storm.replica import verify_llmd

    home: Path = args.home
    web: Path = args.web
    if not (web / "index.html").is_file() or not (web / "assets").is_dir():
        raise ValueError("build Observatory first (npm ci && npm run build)")
    if args.llmd:
        await asyncio.to_thread(verify_llmd, args.llmd)
    if args.toxiproxy:
        from storm.network_toxi import _verify

        await asyncio.to_thread(_verify, args.toxiproxy)
    controller = Controller(home / "runs", args.llmd, args.toxiproxy)
    nonce = secrets.token_hex(16)
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", args.port))
        sock.listen(64)
        origin = f"http://127.0.0.1:{sock.getsockname()[1]}"
        app = app_for(controller, web, origin)
        cfg = uvicorn.Config(
            app,
            access_log=False,
            log_level="warning",
            proxy_headers=False,
            ws="none",
            timeout_graceful_shutdown=5,
        )

        class LocalServer(uvicorn.Server):
            async def startup(self, sockets: list[socket.socket] | None = None) -> None:
                await super().startup(sockets)
                if self.started:
                    publish(home, origin + "/storm", nonce, _configuration(args))
                    print(origin + "/storm", flush=True)

            async def on_tick(self, counter: int) -> bool:
                try:
                    if (home / "stop").read_text(encoding="ascii") == nonce:
                        return True
                except FileNotFoundError:
                    pass
                return await super().on_tick(counter)

        try:
            await LocalServer(cfg).serve(sockets=[sock])
        finally:
            (home / "service.json").unlink(missing_ok=True)
            (home / "stop").unlink(missing_ok=True)


def start(args: argparse.Namespace) -> dict[str, Any]:
    home = args.home
    info = running(home)
    if info:
        return _reuse(info, args)
    cmd = [
        sys.executable,
        "-m",
        "storm",
        "serve",
        "--home",
        str(home),
        "--web",
        str(args.web),
        "--port",
        str(args.port),
    ]
    for name in ("llmd", "toxiproxy"):
        if path := getattr(args, name):
            cmd.extend(["--" + name, str(path)])
    with (home / "service.log").open("wb") as log:
        proc = subprocess.Popen(
            cmd,
            cwd=SOURCE,
            stdin=subprocess.DEVNULL,
            stdout=log,
            stderr=log,
            creationflags=0x08000000 if os.name == "nt" else 0,
            start_new_session=os.name != "nt",
        )
    return _await_start(proc, args, timeout=30)


def _await_start(
    proc: subprocess.Popen[bytes], args: argparse.Namespace, *, timeout: float
) -> dict[str, Any]:
    deadline = time.monotonic() + timeout
    try:
        while time.monotonic() < deadline:
            if proc.poll() is not None:
                raise RuntimeError(f"STORM failed, see {args.home / 'service.log'}")
            if info := running(args.home):
                return _reuse(info, args)
            time.sleep(0.1)
        raise RuntimeError("startup timed out")
    except BaseException:
        # A Windows venv launcher may forward to a second interpreter. Never
        # target the pid in service.json: it could belong to a concurrent start.
        if proc.poll() is None:
            children: list[psutil.Process] = []
            with suppress(psutil.NoSuchProcess):
                children = psutil.Process(proc.pid).children(recursive=True)
            for child in reversed(children):
                with suppress(psutil.NoSuchProcess):
                    child.kill()
            try:
                proc.wait(timeout=0.5)
            except subprocess.TimeoutExpired:
                proc.kill()
                proc.wait(timeout=5)
            _, alive = psutil.wait_procs(children, timeout=5)
            if alive:
                raise RuntimeError("STORM startup cleanup incomplete") from None
        raise


def _wait_demo(client: httpx.Client, rid: str, config: dict[str, Any], expected: str) -> None:
    path = "/api/storm/runs/" + rid
    deadline = time.monotonic() + WATCHDOG + 25
    while True:
        state = client.get(path).raise_for_status().json()
        if state["run_id"] != rid or state["load_hash"] != expected or state["config"] != config:
            raise RuntimeError("A/B run identity or load changed")
        if state["status"] == "completed" and state["consistency"]["ok"]:
            break
        if state["status"] not in {"starting", "running", "stopping"}:
            raise RuntimeError("A/B interrupted, check the current run")
        if time.monotonic() > deadline:
            raise TimeoutError("A/B run still pending, check the current run")
        time.sleep(0.4)
    # Manual control may have changed the experiment without changing config.
    after = 0
    while after < state["watermark"]:
        page = client.get(path + "/events", params={"after": after}).raise_for_status().json()
        if not page["events"]:
            raise RuntimeError("A/B events incomplete")
        for event in page["events"]:
            after += 1
            if event["seq"] != after or event["kind"] == "action":
                raise RuntimeError("A/B interrupted by manual control or incomplete evidence")
    if after != state["watermark"]:
        raise RuntimeError("A/B event count changed")


def _demo(client: httpx.Client, url: str, preset: str, open_browser: bool) -> None:
    data = client.get("/api/storm/catalog").raise_for_status().json()
    spec = next(x["config"] for x in data["presets"] if x["id"] == preset)
    pair = preset == "07"
    expected = digest(plan(spec)) if pair else ""
    previous = None
    for policy in ["pack", "spread"] if pair else [spec["policy"]]:
        if previous:
            runs = client.get("/api/storm/runs").raise_for_status().json()["runs"]
            if not runs or runs[0]["run_id"] != previous:
                raise RuntimeError("A/B interrupted by another run")
        config = dict(spec, policy=policy)
        result = (
            client.post(
                "/api/storm/runs",
                json=config,
                headers={
                    "Origin": url.removesuffix("/storm"),
                    "X-Storm-Token": data["token"],
                    "X-Action-Id": str(uuid4()),
                },
            )
            .raise_for_status()
            .json()
        )
        rid = result["run_id"]
        print(rid, flush=True)
        if not previous and open_browser:
            webbrowser.open(url)
        if pair:
            if rid == previous or result["load_hash"] != expected:
                raise RuntimeError("A/B launch returned unexpected run or load")
            _wait_demo(client, rid, config, expected)
            previous = rid


def _stop(home: Path, owned: dict[str, Any]) -> None:
    deadline = time.monotonic() + 30
    holders: list[psutil.Process] = []
    if sys.platform == "win32":
        # service.json is unlinked before Python closes service.log. A matching
        # venv forwarder inherits the same handle and can outlive the server.
        with suppress(psutil.NoSuchProcess):
            proc = psutil.Process(owned["pid"])
            if proc.create_time() != owned["start"]:
                return
            holders.append(proc)
            parent = proc.parent()
            if parent and parent.cmdline()[1:] == proc.cmdline()[1:]:
                holders.append(parent)
    (home / "stop").write_text(owned["nonce"], encoding="ascii")
    while running(home) == owned:
        if time.monotonic() > deadline:
            raise RuntimeError("stop timed out; check service.log")
        time.sleep(0.1)
    if holders:
        _, alive = psutil.wait_procs(holders, timeout=max(0, deadline - time.monotonic()))
        if alive:
            raise RuntimeError("STORM still exiting; check service.log")


def main() -> None:
    p = argparse.ArgumentParser()
    p.add_argument("action", choices=["serve", "start", "demo", "status", "stop", "clean"])
    p.add_argument("--home", type=Path, default=DEFAULT_HOME)
    p.add_argument("--web", type=Path, default=DEFAULT_WEB)
    p.add_argument("--port", type=int, default=0)
    p.add_argument("--llmd", type=Path)
    p.add_argument("--toxiproxy", type=Path)
    p.add_argument("--no-browser", action="store_true")
    p.add_argument("--preset", default="01", choices=[x["id"] for x in presets()])
    args = p.parse_args()
    for name in ("web", "home", "llmd", "toxiproxy"):
        if val := getattr(args, name):
            setattr(args, name, val.absolute())
    home = args.home
    if not 0 <= args.port <= 65535:
        p.error("invalid port")
    prepare(home)
    if args.action == "serve":
        with exclusive(home):
            asyncio.run(serve(args))
    elif args.action in ("start", "demo"):
        info = start(args)
        url = info["url"]
        print(url, flush=True)
        if args.action == "demo":
            with httpx.Client(
                base_url=url.removesuffix("/storm"), trust_env=False, timeout=15
            ) as client:
                _demo(client, url, args.preset, not args.no_browser)
        elif not args.no_browser:
            webbrowser.open(url)
    elif args.action == "clean":
        with exclusive(home):
            print("Removed completed STORM runs:", Archive(home / "runs").prune(0))
    elif owned := running(home):
        if args.action == "status":
            print(owned_url(owned))
        else:
            _stop(home, owned)
            print("STORM stopped")
    else:
        print("STORM not running")


if __name__ == "__main__":
    main()
