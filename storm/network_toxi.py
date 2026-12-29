"""Control a pinned Toxiproxy child. Never discover or reuse system services."""

import asyncio
import hashlib
import os
import secrets
import sys
from contextlib import suppress
from pathlib import Path
from typing import Any

import httpx
import psutil

from scripts.observatory_job import protect_demo_children

HASHES = {
    "win32": "06bf1d38d9bbdb0981d011cb0c1f3fe5a716976637c32624f7152f4e2a9773b8",
    "linux": "277edb33f4feab55805a9bb4219f46279bf3b29cc6e1410110951362c9641bb2",
}
# Do not use preexec_fn in an asyncio host with threads. Check for an already dead
# parent after arming PR_SET_PDEATHSIG, then replace the bootstrap in the same PID.
_EXEC = """
import ctypes, os, signal, sys
if ctypes.CDLL(None).prctl(1,signal.SIGKILL,0,0,0) != 0 or os.getppid()!=int(sys.argv[1]):
    sys.exit(1)
os.execv(sys.argv[2],sys.argv[2:])
"""


def _verify(binary: Path) -> Path:
    path = binary.resolve(strict=True)
    if not path.is_file() or path.stat().st_size > 64 * 1024 * 1024:
        raise ValueError("invalid Toxiproxy binary")
    with path.open("rb") as stream:
        if hashlib.file_digest(stream, "sha256").hexdigest() != HASHES.get(sys.platform):
            raise ValueError("unverified Toxiproxy binary")
    return path


def _control_port(pid: int) -> int | None:
    # Ask the OS for this exact child's port. Do not probe a guessed free port.
    for entry in psutil.Process(pid).net_connections(kind="tcp4"):
        if entry.status == psutil.CONN_LISTEN:
            if entry.laddr.ip != "127.0.0.1":
                raise RuntimeError("non-loopback Toxiproxy listener")
            return int(entry.laddr.port)
    return None


class Sidecar:
    def __init__(self) -> None:
        self.process: asyncio.subprocess.Process | None = None
        self.client: httpx.AsyncClient | None = None

    async def start(self, binary: Path, seed: int) -> None:
        path = await asyncio.to_thread(_verify, binary)
        token = secrets.token_urlsafe(32)
        env = {"TOXIPROXY_AUTH_TOKEN": token, "LOG_LEVEL": "error"}
        command = [str(path), "-host", "127.0.0.1", "-port", "0", "-seed", str(seed)]
        if sys.platform == "win32":
            protect_demo_children()
            env["SystemRoot"] = os.environ["SystemRoot"]
        else:
            command = [sys.executable, "-I", "-S", "-c", _EXEC, str(os.getpid()), *command]
        self.process = await asyncio.create_subprocess_exec(
            *command,
            env=env,
            stdin=asyncio.subprocess.DEVNULL,
            stdout=asyncio.subprocess.DEVNULL,
            stderr=asyncio.subprocess.DEVNULL,
            creationflags=0x08000000 if sys.platform == "win32" else 0,
        )
        async with asyncio.timeout(8):
            while True:
                self.check()
                port = await asyncio.to_thread(_control_port, self.process.pid)
                if port is not None:
                    break
                await asyncio.sleep(0.04)
            self.client = httpx.AsyncClient(
                base_url=f"http://127.0.0.1:{port}",
                trust_env=False,
                follow_redirects=False,
                timeout=3,
            )
            if (await self.client.get("/proxies")).status_code != 401:
                raise RuntimeError("Toxiproxy authentication unavailable")
            self.client.headers["Authorization"] = f"Bearer {token}"
            if await self.request("GET", "/proxies") != {}:
                raise RuntimeError("expected empty Toxiproxy")

    def check(self) -> None:
        if not self.process or self.process.returncode is not None:
            raise RuntimeError("Toxiproxy is not running")

    async def request(self, method: str, path: str, **payload: Any) -> dict[str, Any]:
        self.check()
        if not self.client:
            raise RuntimeError("Toxiproxy not initialized")
        try:
            response = await self.client.request(method, path, json=payload or None)
            response.raise_for_status()
            return dict(response.json()) if response.content else {}
        except asyncio.CancelledError:
            await self.close()
            raise
        except (httpx.HTTPError, ValueError, TypeError):
            # A lost response may mean a fault was applied. Stop the entire
            # private sidecar instead of claiming an uncertain rollback.
            await self.close()
            raise RuntimeError("Toxiproxy control request failed") from None

    async def close(self) -> None:
        try:
            if self.client:
                await self.client.aclose()
        finally:
            child = self.process
            if child and child.returncode is None:
                with suppress(ProcessLookupError):
                    child.terminate()
                try:
                    await asyncio.wait_for(child.wait(), 2)
                except TimeoutError:
                    with suppress(ProcessLookupError):
                        child.kill()
                    await child.wait()
