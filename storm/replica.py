"""Owned loopback inference processes. The browser never supplies a path or address."""

from __future__ import annotations

import asyncio
import hashlib
import json
import os
import socket
import sys
from collections.abc import Callable
from contextlib import suppress
from pathlib import Path
from typing import Any

import httpx
import psutil

from storm.process import guarded
from storm.sim import MODEL, PROFILES

# Only builds with the reviewed loopback overlay. The stock binary listens on *:port.
LLMD = {
    "linux": "17aa52632268640fd6166a44bb82e12f09fce63a848fa612b20e2488857e2a3c",
    "win32": "e722658e866e2c854f102979bb15114cc6f772c9048d50d8795176ab7baf09f7",
}
Emit = Callable[[str, dict[str, Any]], None]


def verify_llmd(binary: Path) -> None:
    with binary.open("rb") as f:
        digest = hashlib.file_digest(f, "sha256").hexdigest()
    if digest != LLMD.get(sys.platform):
        raise ValueError("llm-d binary must match the verified loopback-only build")


def _owned(pid: int, port: int) -> bool:
    listeners = [
        item.laddr
        for item in psutil.Process(pid).net_connections(kind="tcp")
        if item.status == psutil.CONN_LISTEN
    ]
    if any(addr.ip != "127.0.0.1" or addr.port != port for addr in listeners):
        raise RuntimeError("unexpected replica listener")
    return bool(listeners)


class Replica:
    def __init__(self, rid: str, worker: str, profile: str, slots: int, seed: int, emit: Emit):
        self.rid = rid
        self.worker = worker
        self.profile = profile
        self.slots = slots
        self.seed = seed
        self.emit = emit
        self.busy = 0
        self.completed = 0
        self.faults: dict[str, str] = {}
        self.status = "starting"
        self.port = 0
        self.url = ""
        self.process: asyncio.subprocess.Process | None = None
        self.reader: asyncio.Task[None] | None = None
        self.generation = 0
        self.telemetry_errors = 0
        self._closing = asyncio.Lock()

    def sample(self) -> dict[str, Any]:
        status = self.status
        if self.process and self.process.returncode is not None:
            status = "offline"
        if (
            self.faults
            and status == "ready"
            and any(
                x in ("disconnect", "heartbeat", "node", "lease", "crash")
                for x in self.faults.values()
            )
        ):
            status = "fault"
        return dict(
            replica_id=self.rid,
            worker_id=self.worker,
            profile=self.profile,
            status=status,
            busy=self.busy,
            capacity=self.slots,
            queued=max(0, self.busy - self.slots),
            completed=self.completed,
            faults=list(self.faults.values()),
        )

    async def _telemetry(self, stream: asyncio.StreamReader) -> None:
        while line := await stream.readline():
            try:
                detail = json.loads(line)
                self.emit("engine", dict(replica_id=self.rid, worker_id=self.worker, **detail))
            except (ValueError, TypeError, KeyError, RuntimeError):
                # Keep draining stdout. A dropped observation invalidates the final audit.
                self.telemetry_errors += 1

    async def start(self, llmd: Path | None) -> int:
        if self.process is not None:
            raise RuntimeError("replica already active")
        self.status = "starting"
        env = {
            key: os.environ[key]
            for key in ("SYSTEMROOT", "WINDIR", "PATH", "TEMP", "TMP")
            if key in os.environ
        }
        env.update(PYTHONUTF8="1", GOMAXPROCS="2", PYTHONNOUSERSITE="1")
        if llmd:
            llmd = await asyncio.to_thread(llmd.resolve, strict=True)
            await asyncio.to_thread(verify_llmd, llmd)
            with socket.socket() as sock:
                sock.bind(("127.0.0.1", 0))
                self.port = sock.getsockname()[1]
            fixed, _, decode = PROFILES[self.profile]
            cmd = [
                str(llmd),
                "--engine",
                "vllm",
                "--mode",
                "random",
                "--model",
                MODEL,
                "--port",
                str(self.port),
                "--seed",
                str(self.seed),
                "--time-to-first-token",
                f"{fixed}ms",
                "--inter-token-latency",
                f"{decode}ms",
                "--max-num-seqs",
                str(self.slots),
                "--max-waiting-queue-length",
                str(2 * self.slots),
            ]
            cmd = guarded(cmd)
        else:
            cmd = [
                sys.executable,
                "-m",
                "storm.sim",
                "--capacity",
                str(self.slots),
                "--profile",
                self.profile,
                "--seed",
                str(self.seed),
            ]
        self.generation += 1
        spawn = asyncio.create_task(
            asyncio.create_subprocess_exec(
                *cmd,
                env=env,
                stdin=asyncio.subprocess.PIPE,
                stdout=asyncio.subprocess.DEVNULL if llmd else asyncio.subprocess.PIPE,
                stderr=asyncio.subprocess.DEVNULL,
                cwd=Path(__file__).parents[1],
                creationflags=0x08000000 if sys.platform == "win32" else 0,
            )
        )
        try:
            child = await asyncio.shield(spawn)
        except asyncio.CancelledError:
            self.process = await spawn
            await self.stop(crash=True)
            raise
        self.process = child
        try:
            async with asyncio.timeout(15):
                if not llmd:
                    assert child.stdout
                    first = await child.stdout.readline()
                    if not first:
                        raise RuntimeError("replica failed to start")
                    self.port = int(json.loads(first)["port"])
                    self.reader = asyncio.create_task(self._telemetry(child.stdout))
                else:
                    while not await asyncio.to_thread(_owned, child.pid, self.port):
                        if child.returncode is not None:
                            raise RuntimeError("llm-d exited at startup")
                        await asyncio.sleep(0.04)
                path = "/health/ready" if llmd else "/health"
                async with httpx.AsyncClient(trust_env=False, timeout=1) as client:
                    while True:
                        if child.returncode is not None:
                            raise RuntimeError("replica stopped before readiness")
                        with suppress(httpx.TransportError):
                            result = await client.get(f"http://127.0.0.1:{self.port}{path}")
                            if result.status_code == 200:
                                break
                        await asyncio.sleep(0.04)
            self.status = "ready"
            self.emit(
                "replica",
                dict(
                    replica_id=self.rid,
                    worker_id=self.worker,
                    state="ready",
                    profile=self.profile,
                    generation=self.generation,
                ),
            )
        except BaseException:
            await self.stop(crash=True)
            raise
        return self.port

    async def stop(self, *, crash: bool = False) -> None:
        async with self._closing:
            cleanup = asyncio.create_task(self._stop(crash))
            try:
                await asyncio.shield(cleanup)
            except asyncio.CancelledError:
                await cleanup
                raise

    async def _stop(self, crash: bool) -> None:
        child = self.process
        self.status = "offline"
        if not child:
            return
        if child.stdin:
            child.stdin.close()
        if child.returncode is None and (crash or self.reader is None):
            with suppress(ProcessLookupError):
                child.kill() if crash else child.terminate()
        try:
            await asyncio.wait_for(child.wait(), timeout=2.5)
        except TimeoutError:
            with suppress(ProcessLookupError):
                child.kill()
            await child.wait()
        if child.stdin:
            with suppress(BrokenPipeError, ConnectionResetError):
                await child.stdin.wait_closed()
        if self.reader:
            try:
                await self.reader
            except Exception:
                self.telemetry_errors += 1
            self.reader = None
        self.process = None
        self.port = 0
        self.url = ""
        self.emit(
            "replica",
            dict(
                replica_id=self.rid,
                worker_id=self.worker,
                state="exited",
                exit_code=child.returncode,
                forced=crash,
                generation=self.generation,
            ),
        )
