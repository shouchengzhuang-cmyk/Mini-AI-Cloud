"""Per-run loopback TCP transport for trusted STORM replica ports."""

import asyncio
import random
import re
import socket
import struct
import sys
from contextlib import suppress
from pathlib import Path
from typing import Self

from storm.network_toxi import Sidecar

_TOXICS = {
    "latency": ("latency", {"latency": 150, "jitter": 0}),
    "jitter": ("latency", {"latency": 100, "jitter": 50}),
    "bandwidth": ("bandwidth", {"rate": 16}),
    "timeout": ("timeout", {"timeout": 0}),
    "reset": ("reset_peer", {"timeout": 0}),
}
_HOST = "127.0.0.1"


def _reset(writer: asyncio.StreamWriter) -> None:
    sock = writer.get_extra_info("socket")
    with suppress(OSError):
        sock.setsockopt(
            socket.SOL_SOCKET,
            socket.SO_LINGER,
            struct.pack("HH" if sys.platform == "win32" else "ii", 1, 0),
        )
    writer.transport.abort()


class _Link:
    def __init__(self, port: int, seed: int) -> None:
        self.port = port
        self.url = ""
        self.faults: dict[str, str] = {}
        self.rng = random.Random(seed)
        self.server: asyncio.Server | None = None
        self.active: dict[asyncio.Task[None], asyncio.StreamWriter] = {}

    def accept(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        if not self.server or "disconnect" in self.faults.values() or len(self.active) >= 128:
            writer.close()
        elif "reset" in self.faults.values():
            _reset(writer)
        else:
            task = asyncio.create_task(self._forward(reader, writer))
            self.active[task] = writer
            task.add_done_callback(self.active.pop)

    async def _pipe(
        self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter, downstream: bool
    ) -> None:
        while data := await reader.read(4096):
            if downstream:
                faults = self.faults.values()
                if "timeout" in faults:
                    continue
                delay = 0.15 if "latency" in faults else 0.0
                if "jitter" in faults:
                    delay += self.rng.randrange(50, 150) / 1000
                if "bandwidth" in faults:
                    delay += len(data) / 16000
                if delay:
                    await asyncio.sleep(delay)
                if "timeout" in faults:
                    continue
            writer.write(data)
            await writer.drain()

    async def _forward(self, reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        remote = None
        pipes: list[asyncio.Task[None]] = []
        try:
            async with asyncio.timeout(3):
                upstream, remote = await asyncio.open_connection(_HOST, self.port)
            pipes = [
                asyncio.create_task(self._pipe(reader, remote, False)),
                asyncio.create_task(self._pipe(upstream, writer, True)),
            ]
            await asyncio.wait(pipes, return_when=asyncio.FIRST_COMPLETED)
        except OSError:
            pass
        finally:
            for task in pipes:
                task.cancel()
            if remote:
                remote.close()
            writer.close()
            await asyncio.gather(*pipes, return_exceptions=True)

    async def drop(self, reset: bool = False) -> None:
        tasks = list(self.active)
        for task in tasks:
            writer = self.active[task]
            if reset:
                _reset(writer)
            else:
                writer.close()
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)

    async def close(self) -> None:
        server, self.server = self.server, None
        if server:
            server.close()
            await self.drop()
            await server.wait_closed()


class Network:
    """Only accepts ports supplied by the owning replica launcher, never request data."""

    def __init__(self, binary: Path | None = None, *, seed: int = 42) -> None:
        if type(seed) is not int or not -(2**63) <= seed < 2**63:
            raise ValueError("invalid network seed")
        self.backend = "native" if binary is None else "toxiproxy"
        self._binary = binary
        self._seed = seed
        self._sidecar = Sidecar() if binary is not None else None
        self._links: dict[str, _Link] = {}
        self._lock = asyncio.Lock()
        self._open = False

    async def __aenter__(self) -> Self:
        async with self._lock:
            if self._open:
                raise RuntimeError("network already open")
            if self._sidecar and self._binary:
                try:
                    await self._sidecar.start(self._binary, self._seed)
                except BaseException:
                    await self._sidecar.close()
                    raise
            self._open = True
            return self

    async def __aexit__(self, *args: object) -> None:
        async with self._lock:
            self._open = False
            if self._sidecar:
                await self._sidecar.close()
            await asyncio.gather(*(link.close() for link in self._links.values()))
            self._links.clear()

    def _check(self, replica_id: str) -> None:
        if not self._open:
            raise RuntimeError("network not open")
        if not re.fullmatch(r"r[1-9][0-9]{0,5}", replica_id):
            raise ValueError("invalid replica")
        if self._sidecar:
            self._sidecar.check()

    async def attach(self, replica_id: str, port: int) -> str:
        async with self._lock:
            self._check(replica_id)
            if type(port) is not int or not 1 <= port <= 65535:
                raise ValueError("invalid internal port")
            if existing := self._links.get(replica_id):
                if port != existing.port:
                    raise ValueError("detach before replacing a replica")
                return existing.url
            link = _Link(port, self._seed + int(replica_id[1:]))
            if self._sidecar:
                proxy = await self._sidecar.request(
                    "POST",
                    "/proxies",
                    name=replica_id,
                    listen=f"{_HOST}:0",
                    upstream=f"{_HOST}:{port}",
                )
                address = proxy["listen"]
                if not re.fullmatch(r"127\.0\.0\.1:[1-9][0-9]{0,4}", address):
                    raise RuntimeError("unexpected proxy address")
            else:
                link.server = await asyncio.start_server(link.accept, _HOST, 0)
                address = f"{_HOST}:{link.server.sockets[0].getsockname()[1]}"
            link.url = f"http://{address}"
            self._links[replica_id] = link
            return link.url

    async def detach(self, replica_id: str) -> None:
        async with self._lock:
            self._check(replica_id)
            if link := self._links.get(replica_id):
                if self._sidecar:
                    await self._sidecar.request("DELETE", f"/proxies/{replica_id}")
                await link.close()
                del self._links[replica_id]

    async def inject(self, replica_id: str, fault_id: str, kind: str) -> None:
        if kind != "disconnect" and kind not in _TOXICS:
            raise ValueError("unknown network fault")
        await self._change(replica_id, fault_id, kind)

    async def heal(self, replica_id: str, fault_id: str) -> None:
        await self._change(replica_id, fault_id, None)

    async def _change(self, replica_id: str, fault_id: str, kind: str | None) -> None:
        async with self._lock:
            self._check(replica_id)
            if not fault_id or len(fault_id) > 128:
                raise ValueError("invalid fault id")
            link = self._links.get(replica_id)
            if not link:
                if kind is None:
                    return
                raise ValueError("replica not attached")
            updated = link.faults.copy()
            if kind is None:
                if updated.pop(fault_id, None) is None:
                    return
            else:
                if fault_id in updated and updated[fault_id] != kind:
                    raise ValueError("fault id already used")
                updated[fault_id] = kind
            # Multiple independent fault IDs may hold the same effect.
            before = set(link.faults.values())
            after = set(updated.values())
            for effect in before ^ after:
                adding = effect in after
                if self._sidecar:
                    path = f"/proxies/{replica_id}"
                    if effect == "disconnect":
                        await self._sidecar.request("POST", path, enabled=not adding)
                    elif adding:
                        typ, attributes = _TOXICS[effect]
                        await self._sidecar.request(
                            "POST",
                            path + "/toxics",
                            name=effect,
                            type=typ,
                            stream="downstream",
                            attributes=attributes,
                        )
                    else:
                        await self._sidecar.request("DELETE", path + "/toxics/" + effect)
                elif (adding and effect in {"disconnect", "reset"}) or (
                    not adding and effect == "timeout"
                ):
                    link.faults = updated
                    await link.drop(reset=effect == "reset")
            link.faults = updated
