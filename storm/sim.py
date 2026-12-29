"""A bounded OpenAI protocol simulator. No weights, model server or hardware driver."""

from __future__ import annotations

import argparse
import asyncio
import json
import os
import re
import socket
import threading
import time
from collections.abc import AsyncIterator
from typing import Any

import uvicorn
from starlette.requests import Request
from starlette.responses import JSONResponse, StreamingResponse
from starlette.types import Receive, Scope, Send

# Fixed nominal timings in milliseconds, not fitted hardware measurements.
# Each tuple is (fixed prefill, per input word, per generated word).
PROFILES = {"balanced": (55.0, 0.24, 17.0), "fast": (26.0, 0.10, 8.0)}
MODEL = "storm-sim"
WORDS = (" ray", " orbit", " pulse", " wave", " beam", " stream", " cloud", " lab")


def report(**fields: Any) -> None:
    print(json.dumps(fields, separators=(",", ":")), flush=True)


async def _wait_until(deadline: float) -> None:
    """Keep the engine on its own clock even when loop timers wake early."""
    remaining = deadline - time.perf_counter()
    if remaining <= 0:
        # A slow reader may already have used this interval. Still allow cancellation.
        await asyncio.sleep(0)
        return
    while remaining > 0:
        if os.name == "nt":
            # Windows loop ticks can be longer than a token. Only the wait runs
            # off-loop, in short slices so cancellation leaves no long sleeper.
            await asyncio.to_thread(time.sleep, min(remaining, 0.025))
        else:
            await asyncio.sleep(remaining)
        remaining = deadline - time.perf_counter()


class Simulator:
    def __init__(self, capacity: int, profile: str, seed: int):
        if not 1 <= capacity <= 8:
            raise ValueError("invalid capacity")
        self.slots = asyncio.Semaphore(capacity)
        self.capacity = capacity
        self.waiting = self.running = 0
        self.prefill, self.per_word, self.decode = PROFILES[profile]
        self.seed = seed
        self.sequence = 0

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        request = Request(scope, receive)
        path = scope["path"]
        if scope["method"] == "GET" and path in ("/health", "/health/ready", "/v1/models"):
            data = (
                {
                    "object": "list",
                    "data": [{"id": MODEL, "object": "model", "owned_by": "simulation"}],
                }
                if path == "/v1/models"
                else {
                    "status": "ok",
                    "running": self.running,
                    "waiting": self.waiting,
                    "capacity": self.capacity,
                    "simulation": True,
                }
            )
            await JSONResponse(data)(scope, receive, send)
            return
        if scope["method"] != "POST" or path != "/v1/chat/completions":
            await JSONResponse({"error": "not_found"}, status_code=404)(scope, receive, send)
            return
        try:
            body = bytearray()
            async for chunk in request.stream():
                if len(body) + len(chunk) > 65536:
                    raise ValueError
                body.extend(chunk)
            data = json.loads(body)
            messages = data["messages"]
            stream = data.get("stream", False)
            count = data.get("max_tokens", 16)
            if (
                data.get("model") != MODEL
                or type(count) is not int
                or not 1 <= count <= 256
                or type(stream) is not bool
                or not isinstance(messages, list)
                or not 1 <= len(messages) <= 32
            ):
                raise ValueError
            prompt = sum(len(m["content"].split()) for m in messages)
            if not 1 <= prompt <= 2048:
                raise ValueError
        except (KeyError, ValueError, TypeError, AttributeError, RecursionError):
            await JSONResponse({"error": "unsupported_request"}, status_code=400)(
                scope, receive, send
            )
            return
        if self.running + self.waiting >= self.capacity * 3:
            await JSONResponse({"error": "queue_full"}, status_code=429)(scope, receive, send)
            return
        self.sequence += 1
        key = request.headers.get("x-storm-request", "")
        if not re.fullmatch(r"req-[0-9]{1,6}", key):
            key = f"local-{self.sequence}"
        origin = time.perf_counter()
        self.waiting += 1
        try:
            if self.slots.locked():
                # Race the FIFO wait against disconnect; neither abandoned permit nor
                # outstanding receive may escape into the SSE response.
                take = asyncio.create_task(self.slots.acquire())
                gone = asyncio.ensure_future(receive())
                acquired = False
                try:
                    await asyncio.wait((take, gone), return_when=asyncio.FIRST_COMPLETED)
                    if gone.done() and gone.result()["type"] == "http.disconnect":
                        return
                    acquired = await take
                finally:
                    take.cancel()
                    gone.cancel()
                    outcomes = await asyncio.gather(take, gone, return_exceptions=True)
                    if not acquired and outcomes[0] is True:
                        self.slots.release()
            else:
                await self.slots.acquire()
        finally:
            self.waiting -= 1
        self.running += 1
        started = time.perf_counter()
        queue_ms = (started - origin) * 1000
        first: float | None = None
        delivered = 0
        usage = {
            "prompt_tokens": prompt,
            "completion_tokens": count,
            "total_tokens": prompt + count,
        }
        base = {"id": f"chatcmpl-{key}", "model": MODEL, "created": int(time.time())}
        offset = self.seed + int(key.split("-")[1])

        async def tokens() -> AsyncIterator[str]:
            nonlocal first, delivered
            step = self.decode / 1000
            due = started + (self.prefill + self.per_word * prompt) / 1000
            for i in range(count):
                await _wait_until(due)
                now = time.perf_counter()
                if first is None:
                    first = now
                    due = now
                elif now - due >= step:
                    # Rebase after a full missed interval instead of bursting
                    # through the rest of a stalled stream.
                    due = now
                due += step
                delivered += 1
                yield WORDS[(offset + i) % len(WORDS)]

        async def chunks() -> AsyncIterator[str]:
            def frame(choices: list[dict[str, Any]], **extra: Any) -> str:
                value = {**base, "object": "chat.completion.chunk", "choices": choices, **extra}
                return "data: " + json.dumps(value) + "\n\n"

            async for word in tokens():
                yield frame([{"index": 0, "delta": {"content": word}, "finish_reason": None}])
            yield frame([{"index": 0, "delta": {}, "finish_reason": "length"}])
            yield frame([], usage=usage)
            yield "data: [DONE]\n\n"

        try:
            # StreamingResponse watches http.disconnect on the Uvicorn ASGI transport.
            if stream:
                await StreamingResponse(chunks(), media_type="text/event-stream")(
                    scope, receive, send
                )
            else:
                result = []
                async for word in tokens():
                    if await request.is_disconnected():
                        return
                    result.append(word)
                await JSONResponse(
                    {
                        **base,
                        "object": "chat.completion",
                        "usage": usage,
                        "choices": [
                            {
                                "index": 0,
                                "finish_reason": "length",
                                "message": {"role": "assistant", "content": "".join(result)},
                            }
                        ],
                    }
                )(scope, receive, send)
        finally:
            self.running -= 1
            self.slots.release()
            report(
                request_id=key,
                engine_queue_ms=round(queue_ms, 3),
                prefill_ms=round((first - started) * 1000, 3) if first else None,
                decode_ms=round((time.perf_counter() - first) * 1000, 3) if first else None,
                generated=delivered,
                generation_complete=delivered == count,
            )


async def serve(capacity: int, profile: str, seed: int) -> None:
    app = Simulator(capacity, profile, seed)
    cfg = uvicorn.Config(
        app,
        lifespan="off",
        interface="asgi3",
        ws="none",
        access_log=False,
        proxy_headers=False,
        log_level="error",
        timeout_graceful_shutdown=1,
    )
    ready = asyncio.Event()

    class ReadyServer(uvicorn.Server):
        async def startup(self, sockets: list[socket.socket] | None = None) -> None:
            await super().startup(sockets)
            ready.set()

    server = ReadyServer(cfg)
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        listener.listen(64)
        task = asyncio.create_task(server.serve(sockets=[listener]))
        task.add_done_callback(lambda _: ready.set())
        await ready.wait()
        if task.done():
            await task
            raise RuntimeError("replica startup failed")
        report(port=listener.getsockname()[1])

        # A dedicated pipe, never inherited by a sibling. EOF also covers parent crashes.
        def watch_parent() -> None:
            os.read(0, 1)
            server.should_exit = True

        threading.Thread(target=watch_parent, daemon=True).start()
        await task


if __name__ == "__main__":
    parser = argparse.ArgumentParser()
    parser.add_argument("--capacity", type=int, required=True)
    parser.add_argument("--profile", choices=list(PROFILES), required=True)
    parser.add_argument("--seed", type=int, required=True)
    args = parser.parse_args()
    asyncio.run(serve(args.capacity, args.profile, args.seed))
