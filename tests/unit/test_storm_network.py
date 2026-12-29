import asyncio
import os
import socket
from collections.abc import AsyncIterator
from contextlib import suppress
from pathlib import Path
from time import monotonic
from urllib.parse import urlsplit

import httpx
import pytest
import pytest_asyncio

from storm.network import Network

BINARY = os.environ.get("STORM_TEST_TOXIPROXY")


@pytest.fixture(params=["native", "toxiproxy"])
def binary(request: pytest.FixtureRequest) -> Path | None:
    if request.param == "native":
        return None
    if not BINARY:
        pytest.skip("set STORM_TEST_TOXIPROXY to a pinned local build")
    return Path(BINARY)


async def _echo(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
    try:
        while data := await reader.read(4096):
            writer.write(data)
            await writer.drain()
    except OSError:
        pass
    finally:
        writer.close()


@pytest_asyncio.fixture
async def port() -> AsyncIterator[int]:
    async with await asyncio.start_server(_echo, "127.0.0.1", 0) as server:
        yield int(server.sockets[0].getsockname()[1])


async def _roundtrip(url: str, n: int = 1) -> float:
    endpoint = urlsplit(url)
    assert endpoint.hostname == "127.0.0.1"
    # Closed listeners on Windows typically report WSAECONNREFUSED after ~2.05 s.
    async with asyncio.timeout(6):
        reader, writer = await asyncio.open_connection(endpoint.hostname, endpoint.port)
        try:
            start = monotonic()
            writer.write(b"z" * n)
            await writer.drain()
            assert await reader.readexactly(n) == b"z" * n
            return monotonic() - start
        finally:
            writer.close()
            with suppress(OSError):
                await writer.wait_closed()


async def test_effects_and_cleanup(binary: Path | None, port: int) -> None:
    async with Network(binary) as net:
        url = await net.attach("r1", port)
        assert await net.attach("r1", port) == url
        await _roundtrip(url)
        for kind, size, minimum in [
            ("latency", 1, 0.12),
            ("jitter", 1, 0.035),
            ("bandwidth", 3200, 0.165),
        ]:
            await net.inject("r1", "f", kind)
            assert await _roundtrip(url, size) >= minimum
            await net.heal("r1", "f")
        await net.inject("r1", "hold", "timeout")
        with pytest.raises(TimeoutError):
            async with asyncio.timeout(0.25):
                await _roundtrip(url)
        await net.heal("r1", "hold")
        await _roundtrip(url)
        for effect in ("reset", "disconnect"):
            await net.inject("r1", "d", effect)
            with pytest.raises((ConnectionError, asyncio.IncompleteReadError)):
                await _roundtrip(url)
            await net.heal("r1", "d")
            await _roundtrip(url)
        await net.detach("r1")
        await net.detach("r1")
        url = await net.attach("r1", port)
        await _roundtrip(url)
        proc = net._sidecar.process if net._sidecar else None
    if binary:
        assert proc and proc.returncode is not None
    with pytest.raises(ConnectionRefusedError):
        await _roundtrip(url)


async def test_overlay_and_independent_links(binary: Path | None, port: int) -> None:
    async with Network(binary) as net:
        a, b = await asyncio.gather(net.attach("r1", port), net.attach("r2", port))
        assert a != b
        await asyncio.gather(
            net.inject("r1", "one", "latency"),
            net.inject("r1", "two", "latency"),
            net.inject("r1", "three", "disconnect"),
        )
        await _roundtrip(b)
        with pytest.raises(ValueError):
            await net.inject("r1", "one", "reset")
        await net.heal("r1", "one")
        await net.heal("r1", "three")
        assert await _roundtrip(a) >= 0.12
        await net.heal("r1", "two")
        await net.heal("r1", "two")
        await _roundtrip(a)
        await net.inject("r1", "hold", "timeout")
        await net.detach("r1")
        await _roundtrip(await net.attach("r1", port))


async def test_reject_unowned_configuration(port: int, tmp_path: Path) -> None:
    fake = tmp_path / "untrusted"
    fake.write_bytes(b"untrusted")
    with pytest.raises(ValueError, match="unverified"):
        async with Network(fake):
            pytest.fail("must not silently select native mode")
    async with Network() as net:
        for invalid in (0, 65536, True):
            with pytest.raises(ValueError):
                await net.attach("r1", invalid)
        with pytest.raises(ValueError):
            await net.attach("invalid", port)
        await net.attach("r1", port)
        with pytest.raises(ValueError):
            await net.inject("r1", "f", "unsupported")
    with pytest.raises(RuntimeError):
        await net.attach("r1", port)


@pytest.mark.skipif(not BINARY, reason="requires pinned local Toxiproxy")
async def test_sidecar_requires_auth_and_fails_closed(port: int) -> None:
    assert BINARY
    async with Network(Path(BINARY)) as net:
        child = net._sidecar
        assert child and child.process and child.client
        async with httpx.AsyncClient(base_url=child.client.base_url, trust_env=False) as client:
            assert (await client.get("/proxies")).status_code == 401
        await net.attach("r1", port)
        child.process.kill()
        await child.process.wait()
        with pytest.raises(RuntimeError, match="not running"):
            await net.inject("r1", "fault", "latency")
        assert net.backend == "toxiproxy"


@pytest.mark.skipif(not BINARY, reason="requires pinned local Toxiproxy")
async def test_control_ambiguity_stops_sidecar(port: int, monkeypatch: pytest.MonkeyPatch) -> None:
    assert BINARY
    async with Network(Path(BINARY)) as net:
        child = net._sidecar
        assert child and child.client and child.process
        await net.attach("r1", port)

        async def lose_ack(*args: object, **kwargs: object) -> None:
            raise httpx.ReadTimeout("lost ACK")

        monkeypatch.setattr(child.client, "request", lose_ack)
        with pytest.raises(RuntimeError, match="control request failed"):
            await net.inject("r1", "delay", "latency")
        assert child.process.returncode is not None
        with pytest.raises(RuntimeError, match="not running"):
            await net.heal("r1", "delay")


async def test_reset_during_shutdown_cannot_strand_native_proxy(
    port: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    # On CPython 3.12 / Windows, the peer can reset between EOF and shutdown.
    # Scope the failure to our proxy's accepted socket, not the test server.
    loop = asyncio.get_running_loop()
    errors: list[BaseException | None] = []
    original = socket.socket.shutdown
    handler = loop.get_exception_handler()
    async with Network() as net:
        address = await net.attach("r1", port)
        target = urlsplit(address).port
        hits = 0

        def reset(sock: socket.socket, how: int) -> None:
            nonlocal hits
            if (
                sock.fileno() >= 0
                and sock.family == socket.AF_INET
                and sock.getsockname()[1] == target
            ):
                hits += 1
                raise ConnectionResetError(10054, "peer reset during shutdown")
            original(sock, how)

        loop.set_exception_handler(lambda _, ctx: errors.append(ctx.get("exception")))
        try:
            monkeypatch.setattr(socket.socket, "shutdown", reset)
            await _roundtrip(address)
            await asyncio.wait_for(net.detach("r1"), timeout=1)
        finally:
            loop.set_exception_handler(handler)
        assert hits and not errors
        assert "r1" not in net._links
        await _roundtrip(await net.attach("r1", port))


async def test_fast_reconnect_never_reuses_registered_descriptors(port: int) -> None:
    async with Network() as net:
        url = await net.attach("r1", port)
        for number in range(32):
            # Reuse the same listener without sleeping between TCP connections.
            await _roundtrip(url, number + 1)
        link = net._links["r1"]
        await net.detach("r1")
        assert not link.active and not link.resetting


async def test_cancelled_exit_still_releases_proxy_and_preserves_cancellation(port: int) -> None:
    network = Network()

    async def exit_during_cleanup() -> None:
        async with network:
            await network.attach("r1", port)
            task = asyncio.current_task()
            assert task
            asyncio.get_running_loop().call_soon(task.cancel)

    try:
        with pytest.raises(asyncio.CancelledError):
            await asyncio.create_task(exit_during_cleanup())
        assert not network._links
    finally:
        if network._links:
            await network.__aexit__()


async def test_detach_on_cancel_removes_route_and_propagates(
    port: int, binary: Path | None
) -> None:
    async with Network(binary) as network:
        await network.attach("r1", port)
        link = network._links["r1"]

        async def detach() -> None:
            task = asyncio.current_task()
            assert task
            asyncio.get_running_loop().call_soon(task.cancel)
            await network.detach("r1")

        with pytest.raises(asyncio.CancelledError):
            await asyncio.create_task(detach())
        assert not network._links
        assert link.listener is None and not link.active
        # A cancelled scale-down must not leave a stale proxy or kill the sidecar.
        await _roundtrip(await network.attach("r1", port))
