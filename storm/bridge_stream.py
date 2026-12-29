"""Observe the actual Gateway response, keeping neither prompts nor response text."""

import json
import time
from collections.abc import AsyncIterator
from typing import Any

from api.services.gateway import GatewayForwardResult

FRAME_LIMIT = 1_000_000


class StreamError(ValueError):
    pass


async def _events(chunks: AsyncIterator[bytes]) -> AsyncIterator[bytes]:
    """Decode complete SSE data events, even across UTF-8 and CRLF boundaries."""
    pending = bytearray()
    lines: list[bytes] = []
    size = 0
    async for chunk in chunks:
        pending.extend(chunk)
        while (end := pending.find(b"\n")) >= 0:
            size += end + 1
            if size >= FRAME_LIMIT:
                raise StreamError("frame_limit")
            line = bytes(pending[:end]).removesuffix(b"\r")
            del pending[: end + 1]
            if line.startswith(b"data:"):
                lines.append(line[5:].removeprefix(b" "))
            elif not line:
                if lines:
                    yield b"\n".join(lines)
                    lines.clear()
                size = 0
        if size + len(pending) >= FRAME_LIMIT:
            raise StreamError("frame_limit")
    if pending or lines:
        raise StreamError("partial_frame")


def _read(data: bytes) -> dict[str, Any]:
    try:
        value = json.loads(data.decode("utf-8"))
    except (ValueError, RecursionError) as exc:
        raise StreamError("invalid_json") from exc
    if not isinstance(value, dict) or "error" in value:
        raise StreamError("upstream_error")
    return value


def _tokens(message: dict[str, Any]) -> int:
    usage = message.get("usage")
    count = usage.get("completion_tokens") if isinstance(usage, dict) else None
    if not isinstance(count, int) or isinstance(count, bool) or count < 0:
        raise StreamError("invalid_usage")
    return count


async def observe(
    result: GatewayForwardResult, report: dict[str, Any], started: float, streamed: bool
) -> None:
    report["status"] = result.status_code
    if not 200 <= result.status_code < 300:
        report["error"] = f"http_{result.status_code}"
        return
    if result.stream is None:
        if streamed:
            raise StreamError("expected_sse")
        message = _read(result.body or b"")
        if not message.get("choices"):
            raise StreamError("missing_choices")
        report["tokens"] = _tokens(message)
        return

    last: float | None = None
    done = False
    count: int | None = None
    async for event in _events(result.stream):
        if done:
            raise StreamError("after_done")
        if event.strip() == b"[DONE]":
            done = True
            continue
        message = _read(event)
        if message.get("usage") is not None:
            count = _tokens(message)
        choices = message.get("choices")
        if not isinstance(choices, list):
            raise StreamError("invalid_choices")
        if not choices:
            continue
        choice = choices[0]
        delta = choice.get("delta") if isinstance(choice, dict) else None
        if not isinstance(delta, dict):
            raise StreamError("invalid_delta")
        content = delta.get("content")
        if content is None or content == "":
            continue
        if not isinstance(content, str):
            raise StreamError("invalid_content")
        now = time.perf_counter()
        if last is None:
            report["ttft_ms"] = round((now - started) * 1000, 3)
        else:
            report["itl_ms"].append(round((now - last) * 1000, 3))
        last = now
        report["tokens"] += 1
        if report["tokens"] > 65536:
            raise StreamError("too_many_deltas")
    if not done:
        raise StreamError("missing_done")
    if count is None:
        raise StreamError("missing_usage")
    if count and last is None:
        raise StreamError("missing_content")
    report["content_chunks"] = report["tokens"]
    if report["tokens"] != count:
        # Multi-token chunks do not reveal per-token timings.
        report["chunk_intervals_ms"] = report["itl_ms"]
        report["itl_ms"] = []
    report["tokens"] = count
