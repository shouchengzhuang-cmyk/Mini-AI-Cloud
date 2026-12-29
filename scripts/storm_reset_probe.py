"""Windows TCP closure regression. From the trusted Mini root, run Python -I -B.

All endpoints are owned, ephemeral IPv4 loopback sockets. No service, database,
subprocess or URL argument is used. A failed or inconclusive case exits nonzero.
"""

from __future__ import annotations

import asyncio
import hashlib
import importlib
import json
import select
import socket
import struct
import sys
import time
import traceback
from pathlib import Path
from typing import Any

HOST = "127.0.0.1"
Result = dict[str, Any]


def check(condition: bool) -> None:
    if not condition:
        raise RuntimeError("probe precondition failed")


async def case(mode: str) -> Result:
    network = importlib.import_module("storm.network")
    loop = asyncio.get_running_loop()
    result: Result = dict(mode=mode, exceptions=[])
    stranded: list[socket.socket] = []
    with socket.socket() as backend, socket.socket() as client:
        backend.setblocking(False)
        backend.bind((HOST, 0))
        backend.listen(1)
        client.setblocking(False)
        async with network.Network() as net:
            url = await net.attach("r1", backend.getsockname()[1])
            link = net._links["r1"]
            server = getattr(link, "server", None)
            listener = server.sockets[0] if server is not None else link.listener
            ip, port = listener.getsockname()
            check(ip == HOST and url == f"http://{HOST}:{port}")

            def capture(_: asyncio.AbstractEventLoop, ctx: Result) -> None:
                error = ctx.get("exception")
                tb = getattr(error, "__traceback__", None)
                entry: Result = dict(
                    kind=type(error).__name__, winerror=getattr(error, "winerror", None)
                )
                result["exceptions"].append(entry)
                if tb is None:
                    return
                entry["stack"] = [frame.name for frame in traceback.extract_tb(tb)]
                # For old ProactorEventLoop builds only, retain the accepted socket if
                # shutdown raised before close. Do not change the server's counters.
                for frame, _line in traceback.walk_tb(tb):
                    if server is None or frame.f_code.co_name != "_call_connection_lost":
                        continue
                    transport = frame.f_locals.get("self")
                    if getattr(transport, "_server", None) is server:
                        entry["proxy"] = True
                        sock = getattr(transport, "_sock", None)
                        if isinstance(sock, socket.socket):
                            stranded.append(sock)

            loop.set_exception_handler(capture)
            await loop.sock_connect(client, (HOST, port))
            await loop.sock_sendall(client, b"a")
            peer, _ = await loop.sock_accept(backend)
            with peer:
                check(await loop.sock_recv(peer, 1) == b"a" and len(link.active) == 1)
                if mode != "fin":
                    client.setsockopt(socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("HH", 1, 0))
                if mode.startswith("half"):
                    # The backend has replied, but the proxy still needs to forward the byte.
                    check(peer.send(b"b") == 1)
                    await asyncio.sleep(0)
                    client.shutdown(socket.SHUT_WR)
                    for _ in range(12):
                        await asyncio.sleep(0)
                        if select.select([client], [], [], 0)[0]:
                            break
                    check(client.recv(1, socket.MSG_PEEK) == b"b")
                    result["unread_reply"] = True
                client.close()
                if mode != "half-immediate":
                    await asyncio.sleep(0.15)
                started = time.monotonic()
                closer = asyncio.create_task(net.detach("r1"))
                try:
                    done, _ = await asyncio.wait([closer], timeout=1)
                    result.update(
                        ms=round((time.monotonic() - started) * 1000),
                        timeout=not done,
                        tasks=len(link.active),
                        listener_closed=listener.fileno() == -1,
                    )
                    if server is not None:
                        result.update(
                            server_active=server._active_count, waiters=len(server._waiters or [])
                        )
                    if done:
                        await closer
                    else:
                        chain = []
                        coro: Any = closer.get_coro()
                        while hasattr(coro, "cr_code"):
                            chain.append(coro.cr_code.co_qualname)
                            coro = coro.cr_await
                        result["awaiting"] = chain
                finally:
                    closer.cancel()
                    await asyncio.gather(closer, return_exceptions=True)
                    for sock in stranded:
                        sock.close()
                    result["stranded"] = len(stranded)
    await asyncio.sleep(0.03)
    result["pending"] = len(asyncio.all_tasks()) - 1
    return result


def main() -> None:
    check(sys.platform == "win32" and len(sys.argv) == 1)
    sys.path.insert(0, str(Path.cwd()))
    network = importlib.import_module("storm.network")
    source = Path("storm/network.py")
    check(network.__file__ is not None and source.samefile(network.__file__))
    digest = hashlib.sha256(source.read_bytes()).hexdigest()
    print(json.dumps(dict(python=sys.version.split()[0], source=digest)), flush=True)
    failed = False
    for mode in ("fin", "rst", "half-drain", "half-immediate"):
        result = asyncio.run(asyncio.wait_for(case(mode), 5))
        print(json.dumps(result), flush=True)
        failed |= not result["listener_closed"] or any(
            result[k] for k in ("timeout", "tasks", "pending", "exceptions", "stranded")
        )
    check(hashlib.sha256(source.read_bytes()).hexdigest() == digest)
    if failed:
        raise SystemExit(1)


if __name__ == "__main__":
    try:
        main()
    except Exception as exc:
        raise SystemExit("Probe inconclusive: " + type(exc).__name__) from None
