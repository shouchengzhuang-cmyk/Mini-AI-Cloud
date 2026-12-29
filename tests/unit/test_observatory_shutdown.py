"""Stop the actual demo while an HTTP client is still sending its request."""

import asyncio
import os
import socket
from pathlib import Path

import pytest
import uvicorn

from scripts import observatory_demo


async def test_stop_with_unfinished_upload(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(os, "environ", {"MINI_OBSERVATORY_DIST": str(tmp_path)})
    marker = tmp_path / "stop.signal"
    original = uvicorn.Server.serve
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        host, port = listener.getsockname()
        # Keep ownership from allocation through startup. Never poll an unowned port.
        listener.listen()

        async def run_bound(server: uvicorn.Server) -> None:
            await original(server, sockets=[listener])

        monkeypatch.setattr(uvicorn.Server, "serve", run_bound)
        async with asyncio.TaskGroup() as group:
            service = group.create_task(observatory_demo.serve(port, marker))
            async with asyncio.timeout(30):
                reader, writer = await asyncio.open_connection(host, port)
                try:
                    writer.write(
                        (
                            f"POST /observatory-demo/submit HTTP/1.1\r\nHost: {host}:{port}\r\n"
                            f"Origin: http://{host}:{port}\r\nContent-Type: application/json\r\n"
                            "Content-Length: 20\r\nExpect: 100-continue\r\n\r\n"
                        ).encode()
                    )
                    await writer.drain()
                    assert b"100 Continue" in await reader.readuntil(b"\r\n\r\n")
                    await asyncio.to_thread(marker.touch)
                    # Leaving the connection open used to prevent teardown indefinitely.
                    async with asyncio.timeout(15):
                        await service
                finally:
                    writer.close()
                    await writer.wait_closed()
