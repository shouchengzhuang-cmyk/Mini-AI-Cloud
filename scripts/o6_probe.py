"""Sent on stdin to the isolated vLLM container. Never import torch on the host."""

import importlib
import json
import os
import re
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path


def compute(count: int) -> dict[str, int]:
    torch = importlib.import_module("torch")
    cuda = torch.cuda
    if cuda.device_count() != count:
        raise RuntimeError("device count mismatch")
    result = {"devices": count}
    for n in range(count):
        where = f"cuda:{n}"
        # device_count may only touch NVML. Initialize each allocator before resetting it.
        cuda.set_device(n)
        warmup = torch.ones((16, 16), device=where, dtype=torch.float32)
        _ = warmup @ warmup
        cuda.synchronize(n)
        del warmup, _
        cuda.reset_peak_memory_stats(n)
        before = cuda.memory_allocated(n)
        matrix = torch.ones((1024, 1024), device=where, dtype=torch.float32)
        product = matrix @ matrix
        cuda.synchronize(n)
        if not (product.is_cuda and (product == 1024).all().item()):
            raise RuntimeError("arithmetic failed")
        peak = cuda.max_memory_allocated(n) - before
        live = cuda.memory_allocated(n)
        del product, matrix
        cuda.synchronize(n)
        if peak < 8 * 1024 * 1024 or live - cuda.memory_allocated(n) < 8 * 1024 * 1024:
            raise RuntimeError("CUDA allocation mismatch")
        result[f"peak_bytes_{n}"] = int(peak)
    return result


def _activity(metrics: str) -> dict[str, tuple[int, int]] | None:
    """Require both gauges for every label set before comparing successive samples."""
    gauges: dict[str, dict[str, int]] = {}
    for line in metrics.splitlines():
        match = re.fullmatch(r"vllm:num_requests_(running|waiting)(\{.*\})?\s+(\S+)", line)
        if not match:
            continue
        name, labels, raw = match.groups()
        row = gauges.setdefault(labels or "", {})
        try:
            n = float(raw)
        except ValueError:
            return None
        if name in row or not n.is_integer() or n < 0:
            return None
        row[name] = int(n)
    if not gauges or any(len(row) != 2 for row in gauges.values()):
        return None
    return {labels: (row["running"], row["waiting"]) for labels, row in gauges.items()}


def idle(metrics: str) -> bool:
    gauges = _activity(metrics)
    return gauges is not None and all(pair == (0, 0) for pair in gauges.values())


def request(stream: bool, *, cancel: bool = False) -> dict[str, int]:
    httpx = importlib.import_module("httpx")
    start = time.monotonic()
    url = "http://127.0.0.1:8000/v1/chat/completions"
    data = {
        "model": "o6",
        "temperature": 0,
        "max_tokens": 256 if cancel else 24,
        "stream": stream,
        "messages": [{"role": "user", "content": "List integers from 1 to 500."}],
    }
    with httpx.Client(timeout=75, trust_env=False) as client:
        if not stream:
            response = client.post(url, json=data)
            response.raise_for_status()
            payload = response.json()
            content = payload["choices"][0]["message"]["content"]
            tokens = payload["usage"]["completion_tokens"]
            if not isinstance(content, str) or not content.strip() or int(tokens) <= 0:
                raise RuntimeError("no generated content")
            return {"tokens": int(tokens), "elapsed_ms": int((time.monotonic() - start) * 1000)}
        chunks = 0
        first = 0
        done = False

        def gauges() -> dict[str, tuple[int, int]] | None:
            try:
                metrics = client.get("http://127.0.0.1:8000/metrics", timeout=1)
                metrics.raise_for_status()
                return _activity(metrics.text)
            except httpx.HTTPError:
                return None

        baseline = gauges() if cancel else None
        if cancel:
            start = time.monotonic()
        busy = False
        with client.stream("POST", url, json=data) as response:
            response.raise_for_status()
            if "text/event-stream" not in response.headers.get("content-type", ""):
                raise RuntimeError("not SSE")
            for line in response.iter_lines():
                if not line.startswith("data:"):
                    continue
                value = line[5:].strip()
                if value == "[DONE]":
                    done = True
                    break
                choices = json.loads(value)["choices"]
                if not choices:
                    continue
                content = choices[0]["delta"].get("content")
                if isinstance(content, str) and content.strip():
                    chunks += 1
                    if chunks == 1:
                        first = int((time.monotonic() - start) * 1000)
                    if cancel:
                        if choices[0].get("finish_reason"):
                            raise RuntimeError("stream already finished")
                        # A cached zero after close is not evidence of a transition.
                        during = gauges()
                        busy = (
                            baseline is not None
                            and during is not None
                            and baseline.keys() == during.keys()
                            and all(pair == (0, 0) for pair in baseline.values())
                            and any(running > 0 for running, _ in during.values())
                        )
                        break
        if not chunks or done == cancel:
            raise RuntimeError("invalid SSE termination")
        result = {"chunks": chunks, "first_content_ms": first, "done": int(done)}
        if cancel:
            result["busy_observed"] = int(busy)
            closed = time.monotonic()
            if busy and baseline is not None:
                for _ in range(50):
                    after = gauges()
                    if after == baseline:
                        result["idle_after_close_ms"] = int((time.monotonic() - closed) * 1000)
                        break
                    if time.monotonic() - closed >= 10:
                        break
                    time.sleep(0.2)
        return result


def probe(mode: str, arg: str) -> dict[str, int]:
    if mode == "compute":
        return compute(int(arg))
    if mode == "ready":
        httpx = importlib.import_module("httpx")
        start = time.monotonic()
        with httpx.Client(base_url="http://127.0.0.1:8000", timeout=4, trust_env=False) as client:
            while time.monotonic() - start < 480:
                try:
                    if client.get("/health").status_code == 200:
                        if client.get("/version").json()["version"] != arg:
                            raise RuntimeError("unexpected vLLM version")
                        return {"ready_ms": int((time.monotonic() - start) * 1000)}
                except httpx.TransportError:
                    pass
                time.sleep(2)
        raise TimeoutError
    if mode == "inference":
        return request(False)
    if mode in {"sse", "disconnect"}:
        return request(True, cancel=mode == "disconnect")
    if mode == "concurrent":
        with ThreadPoolExecutor(max_workers=2) as pool:
            responses = list(pool.map(request, [False, False]))
        return {"completed": len(responses), "max_ms": max(r["elapsed_ms"] for r in responses)}
    raise ValueError(mode)


if __name__ == "__main__":
    if (
        not sys.flags.isolated
        or sys.argv[0] != "-"
        or not Path("/.dockerenv").is_file()
        or os.getenv("MINI_O6_CONTAINER") != "1"
    ):
        raise SystemExit("Probe requires the isolated O6 runner")
    print(json.dumps(probe(sys.argv[1], sys.argv[2]), allow_nan=False))
