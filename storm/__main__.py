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
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import psutil

from storm.archive import Archive, canonical, digest
from storm.config import presets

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
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        if proc.poll() is not None:
            raise RuntimeError(f"STORM failed, see {home / 'service.log'}")
        if info := running(home):
            return _reuse(info, args)
        time.sleep(0.1)
    proc.terminate()
    proc.wait(timeout=5)
    raise RuntimeError("startup timed out")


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
            from uuid import uuid4

            import httpx

            with httpx.Client(
                base_url=url.removesuffix("/storm"), trust_env=False, timeout=15
            ) as c:
                data = c.get("/api/storm/catalog").raise_for_status().json()
                spec = next(x["config"] for x in data["presets"] if x["id"] == args.preset)
                response = c.post(
                    "/api/storm/runs",
                    json=spec,
                    headers={
                        "Origin": url.removesuffix("/storm"),
                        "X-Storm-Token": data["token"],
                        "X-Action-Id": str(uuid4()),
                    },
                )
                response.raise_for_status()
                print(response.json()["run_id"])
        if not args.no_browser:
            webbrowser.open(url)
    elif args.action == "clean":
        with exclusive(home):
            print("Removed completed STORM runs:", Archive(home / "runs").prune(0))
    elif owned := running(home):
        if args.action == "status":
            print(owned_url(owned))
        else:
            (home / "stop").write_text(owned["nonce"], encoding="ascii")
            deadline = time.monotonic() + 30
            while running(home) == owned:
                if time.monotonic() > deadline:
                    raise RuntimeError("stop timed out; check service.log")
                time.sleep(0.1)
            print("STORM stopped")
    else:
        print("STORM not running")


if __name__ == "__main__":
    main()
