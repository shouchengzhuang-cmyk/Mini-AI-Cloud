"""Mini plus real ephemeral loopback HTTP servers. No Docker, Redis or system DB."""

import asyncio
import json
from collections.abc import AsyncIterator
from contextlib import AsyncExitStack, asynccontextmanager
from pathlib import Path
from typing import Any

import pytest
from sqlalchemy import select

from models.usage import ServingRequestUsage
from storm.bridge import MiniBridge

BODY: dict[str, Any] = {
    "model": "ignored",
    "messages": [{"role": "user", "content": "prompt sentinel"}],
    "max_tokens": 2,
    "stream": True,
}
USAGE = {"prompt_tokens": 2, "completion_tokens": 2, "total_tokens": 4}


@asynccontextmanager
async def endpoint(
    seen: list[dict[str, Any]],
    *,
    healthy: bool = True,
    pause: tuple[asyncio.Event, asyncio.Event] | None = None,
) -> AsyncIterator[str]:
    async def answer(reader: asyncio.StreamReader, writer: asyncio.StreamWriter) -> None:
        try:
            line = await reader.readline()
            headers = {}
            while piece := (await reader.readline()).strip():
                key, value = piece.decode().split(":", 1)
                headers[key.lower()] = value.strip()
            status = 200
            content_type = "application/json"
            pieces = [b"{}"]
            rid = ""
            if line.startswith(b"GET /health "):
                if not healthy:
                    status = 503
            else:
                body = json.loads(await reader.readexactly(int(headers["content-length"])))
                seen.append({"line": line, "headers": headers, "body": body})
                rid = headers["x-storm-request"]
                if rid == "req-3":
                    status = 429
                    pieces = [b'{"error":"sensitive upstream"}']
                elif not body["stream"]:
                    pieces = [
                        json.dumps(
                            {"choices": [{"message": {"content": "secret"}}], "usage": USAGE}
                        ).encode()
                    ]
                else:
                    content_type = "text/event-stream"
                    first = 'data: {"choices":[{"delta":{"content":"你"}}]}\r\n\r\n'.encode()
                    split = first.index("你".encode()) + 1
                    pieces = [
                        b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n' + first[:split],
                        first[split:],
                        b'data: {"choices":[{"delta":{"content":"world"}}]}\n\n',
                        b"data: " + json.dumps({"choices": [], "usage": USAGE}).encode() + b"\n\n",
                        b"data: [DONE]\n\n",
                    ]
                    if rid == "req-4":
                        pieces.pop()
                    if rid == "req-5":
                        pieces = [b"data: invalid sentinel\n\n"]
            writer.write(
                (
                    f"HTTP/1.1 {status} test\r\nContent-Type: {content_type}\r\n"
                    f"Content-Length: {sum(map(len, pieces))}\r\nConnection: close\r\n\r\n"
                ).encode()
            )
            for i, piece in enumerate(pieces):
                writer.write(piece)
                await writer.drain()
                if i == 1:
                    if rid == "req-6":
                        # EOF with a valid text delta but still missing declared body bytes.
                        return
                    if pause:
                        pause[0].set()
                        await pause[1].wait()
                if len(pieces) > 1:
                    await asyncio.sleep(0.02)
        except ConnectionError:
            pass
        finally:
            writer.close()

    async with await asyncio.start_server(answer, "127.0.0.1", 0) as server:
        yield f"http://127.0.0.1:{server.sockets[0].getsockname()[1]}"


async def test_real_gateway_sse_and_ledger(tmp_path: Path) -> None:
    seen: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    async with endpoint(seen) as url, MiniBridge(tmp_path, lambda _, d: events.append(d)) as bridge:
        await bridge.sync({"r1": url})
        a, b = await asyncio.gather(
            bridge.request("r1", BODY, "req-1", "tenant-1"),
            bridge.request("r1", BODY | {"stream": False}, "req-2", "tenant-2"),
        )
        assert a["status"] == b["status"] == 200
        assert a["tokens"] == b["tokens"] == 2
        assert a["ttft_ms"] > 0 and len(a["itl_ms"]) == 1
        assert b["ttft_ms"] is None and b["itl_ms"] == []
        for request in seen:
            assert request["body"]["model"] == "storm-sim"
            assert request["line"].startswith(b"POST /v1/chat/completions ")
            assert not {"authorization", "cookie", "x-api-key"} & request["headers"].keys()
        async with bridge._db.session() as db:
            ledger = list(await db.scalars(select(ServingRequestUsage)))
            assert {str(row.request_id) for row in ledger} == {a["trace_id"], b["trace_id"]}
            assert all(row.completion_tokens == 2 for row in ledger)
        for number, status, error in [
            (3, 429, "http_429"),
            (4, 502, "missing_done"),
            (5, 502, "invalid_json"),
        ]:
            result = await bridge.request("r1", BODY, f"req-{number}", "tenant-1")
            assert (result["status"], result["error"]) == (status, error)
        assert len(seen) == 5 and "sentinel" not in str(events) and "sensitive" not in str(events)
        audit = await bridge.audit()
        assert audit["ok"] and audit["active_requests"] == 0
        await bridge.sync({})
        assert (await bridge.audit())["active_leases"] == 0


async def test_lease_heartbeat_replacement_and_scale(tmp_path: Path) -> None:
    events: list[dict[str, Any]] = []
    async with AsyncExitStack() as stack:
        urls = {f"r{i}": await stack.enter_async_context(endpoint([])) for i in range(1, 4)}
        bridge = await stack.enter_async_context(
            MiniBridge(tmp_path, lambda _, d: events.append(d))
        )
        await bridge.sync(urls)
        assert (await bridge.audit())["online_workers"] == 2
        previous = bridge._active["r1"]
        await bridge.fault("r1", "lease")
        assert (await bridge.audit())["active_leases"] == 2
        assert (await bridge.request("r1", BODY, "req-1", "tenant-1"))["status"] == 503
        await bridge.recover("r1")
        assert bridge._active["r1"].owner["execution_id"] != previous.owner["execution_id"]
        await bridge.fault("r3", "heartbeat")
        audit = await bridge.audit()
        assert audit["ok"] and audit["isolated"] == 2 and audit["online_workers"] == 1
        assert (await bridge.request("r2", BODY, "req-2", "tenant-2"))["status"] == 200
        await bridge.recover("r1")
        audit = await bridge.audit()
        assert audit["ok"] and audit["active_leases"] == 3 and audit["lost"] == 3
        assert (
            bridge._active["r1"].owner["worker_session_id"] != previous.owner["worker_session_id"]
        )
        assert sum(bool(e.get("competing_claim_rejected")) for e in events) == 3
        assert sum(bool(e.get("old_renewal_rejected")) for e in events) == 3
        await bridge.sync({"r1": urls["r2"]})
        assert (await bridge.audit())["running"] == 1
        await bridge.sync({})
        audit = await bridge.audit()
        assert audit["ok"] and not audit["online_workers"] and not audit["active_leases"]


async def test_isolation_and_probe_failure(tmp_path: Path) -> None:
    async with MiniBridge(tmp_path, lambda *_: None) as bridge:
        for bad in (
            "https://example.invalid",
            "http://localhost:8000",
            "http://127.0.0.1:65536",
            "http://127.0.0.1:12000/health",
            "http://127.0.0.1:12000?",
        ):
            with pytest.raises(ValueError):
                await bridge.sync({"r1": bad})
        async with endpoint([], healthy=False) as url:
            with pytest.raises(RuntimeError, match="not healthy"):
                await bridge.sync({"r1": url})
        assert (await bridge.audit())["running"] == 0
        with pytest.raises(ValueError):
            await bridge.request("r1", BODY, "req-1\r\nInjected: true", "tenant-1")


async def test_broken_stream_is_not_replayed_or_double_billed(tmp_path: Path) -> None:
    seen: list[dict[str, Any]] = []
    async with endpoint(seen) as url, MiniBridge(tmp_path, lambda *_: None) as bridge:
        await bridge.sync({"r1": url})
        result = await bridge.request("r1", BODY, "req-6", "tenant-1")
        assert result["status"] == 502 and result["error"] == "UPSTREAM_DISCONNECTED"
        assert result["ttft_ms"] is not None and len(seen) == 1
        async with bridge._db.session() as db:
            (entry,) = list(await db.scalars(select(ServingRequestUsage)))
            assert str(entry.request_id) == result["trace_id"]
            assert entry.completion_tokens is None and entry.outcome == "upstream_disconnected"
        audit = await bridge.audit()
        assert audit["ok"] and audit["active_requests"] == 0
        await bridge.sync({})
        assert (await bridge.request("r1", BODY, "req-7", "tenant-1"))["status"] == 503
        assert len(seen) == 1


@pytest.mark.parametrize("cancel", [True, False])
async def test_drain_stream_before_scale_down(tmp_path: Path, cancel: bool) -> None:
    seen: list[dict[str, Any]] = []
    sent, resume = asyncio.Event(), asyncio.Event()
    async with (
        endpoint(seen, pause=(sent, resume)) as url,
        MiniBridge(tmp_path, lambda *_: None) as bridge,
    ):
        await bridge.sync({"r1": url})
        async with asyncio.timeout(12):
            request = asyncio.create_task(bridge.request("r1", BODY, "req-7", "tenant-1"))
            await sent.wait()
            retiring = asyncio.create_task(bridge.sync({}))
            try:
                await asyncio.sleep(0)
                assert not retiring.done()
                assert (await bridge.request("r1", BODY, "req-8", "tenant-1"))["status"] == 503
                if cancel:
                    request.cancel()
                    with pytest.raises(asyncio.CancelledError):
                        await request
            finally:
                resume.set()
            if not cancel:
                assert (await request)["status"] == 200
            await retiring
        audit = await bridge.audit()
        assert audit["ok"] and audit["usage_rows"] == 1 and audit["active_leases"] == 0
        assert len(seen) == 1


async def test_replaced_execution_cannot_publish_a_late_stream(tmp_path: Path) -> None:
    sent, resume = asyncio.Event(), asyncio.Event()
    seen: list[dict[str, Any]] = []
    async with (
        endpoint(seen, pause=(sent, resume)) as url,
        MiniBridge(tmp_path, lambda *_: None) as bridge,
    ):
        await bridge.sync({"r1": url})
        async with asyncio.timeout(15):
            old = asyncio.create_task(bridge.request("r1", BODY, "req-9", "tenant-1"))
            try:
                await sent.wait()
                await bridge.fault("r1", "lease")
                await bridge.recover("r1")
            finally:
                resume.set()
            stale = await old
            assert stale["status"] == 503 and stale["error"] == "execution_revoked"
            fresh = await bridge.request("r1", BODY, "req-10", "tenant-1")
            assert fresh["status"] == 200 and len(seen) == 2
        audit = await bridge.audit()
        assert audit["ok"] and audit["active_requests"] == 0 and audit["active_leases"] == 1
        async with bridge._db.session() as session:
            entries = list(await session.scalars(select(ServingRequestUsage)))
        assert sum(str(row.request_id) == fresh["trace_id"] for row in entries) == 1
        assert not any(
            str(row.request_id) == stale["trace_id"] and row.outcome == "success" for row in entries
        )
