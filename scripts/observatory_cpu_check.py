"""Exercise a newly spawned isolated demo, never an existing service."""

import argparse
import json
import os
import socket
import subprocess
import sys
import tempfile
import time
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import httpx
import psutil

from scripts.observatory_cpu_setup import DEFAULT_DIR

CONTROL = "/observatory-demo/cpu"
TRACES = "/api/v1/observatory/gateway/traces"
CHAT = "/v1/chat/completions"


def child(parent: psutil.Process, directory: Path) -> psutil.Process:
    executable = (directory / "llama" / "llama-server.exe").resolve()
    matches = [
        p
        for p in parent.children(recursive=True)
        if p.name() == "llama-server.exe" and Path(p.exe()).resolve() == executable
    ]
    if len(matches) != 1:
        raise RuntimeError("Expected one child running the pinned server")
    return matches[0]


@contextmanager
def session(directory: Path) -> Iterator[tuple[httpx.Client, psutil.Process]]:
    with socket.socket() as probe:
        probe.bind(("127.0.0.1", 0))
        port = probe.getsockname()[1]
    origin = f"http://127.0.0.1:{port}"
    with tempfile.TemporaryDirectory() as temp:
        marker = Path(temp) / "stop"
        with subprocess.Popen(
            [
                sys.executable,
                "-m",
                "scripts.observatory_demo",
                "--cpu",
                "--cpu-dir",
                str(directory),
                "--port",
                str(port),
                "--stop-file",
                str(marker),
            ],
            env={k: v for k, v in os.environ.items() if not k.startswith("MINI_OBSERVATORY_")},
        ) as server:
            try:
                parent = psutil.Process(server.pid)
                with httpx.Client(
                    base_url=origin, headers={"Origin": origin}, trust_env=False, timeout=90
                ) as client:
                    deadline = time.monotonic() + 210
                    while time.monotonic() < deadline and server.poll() is None:
                        try:
                            if client.get("/livez").is_success:
                                break
                        except httpx.HTTPError:
                            pass
                        time.sleep(0.25)
                    else:
                        raise RuntimeError("Isolated demo did not start")
                    child(parent, directory)
                    token = client.post("/observatory-demo/session")
                    token.raise_for_status()
                    client.headers["X-API-Key"] = token.json()["api_key"]
                    status = client.get(CONTROL)
                    assert status.json()["state"] == "ready"
                    yield client, parent
                    if server.poll() is None:
                        client.post("/observatory-demo/logout").raise_for_status()
            finally:
                marker.touch()
                try:
                    server.wait(timeout=45)
                except subprocess.TimeoutExpired:
                    for process in parent.children(recursive=True):
                        if (
                            process.name() == "llama-server.exe"
                            and Path(process.exe()).resolve()
                            == (directory / "llama" / "llama-server.exe").resolve()
                        ):
                            process.terminate()
                    server.terminate()
                    raise


def payload(text: str, stream: bool) -> dict[str, object]:
    return {
        "model": "observatory-cpu",
        "stream": stream,
        "max_tokens": 96,
        "messages": [{"role": "user", "content": text}],
    }


def measure(
    client: httpx.Client, process: psutil.Process, text: str, *, stream: bool, cancel: bool = False
) -> str:
    process.cpu_percent()
    request = payload(text, stream)
    start = time.monotonic()
    generated = ""
    count = 0
    rss = [process.memory_info().rss]
    with client.stream("POST", CHAT, json=request) as response:
        response.raise_for_status()
        ident = response.headers["x-observatory-request-id"]
        if stream:
            for line in response.iter_lines():
                if not line.startswith("data: ") or line == "data: [DONE]":
                    continue
                item = json.loads(line[6:])
                if item.get("choices"):
                    generated += item["choices"][0]["delta"].get("content") or ""
                if item.get("usage"):
                    count = item["usage"]["completion_tokens"]
                rss.append(process.memory_info().rss)
                if cancel and generated:
                    break
        else:
            item = json.loads(response.read())
            generated = item["choices"][0]["message"]["content"]
            count = item["usage"]["completion_tokens"]
    duration = time.monotonic() - start
    cpu = process.cpu_percent()
    rss.append(process.memory_info().rss)
    assert generated and (cancel or count > 0)
    for _ in range(80):
        history = client.get(TRACES, params={"history": 1})
        history.raise_for_status()
        found = [
            t
            for t in history.json()["items"]
            if t["request_id"] == ident and t["duration_ms"] is not None
        ]
        if found:
            break
        time.sleep(0.15)
    else:
        raise RuntimeError("No completed trace in archive")
    trace = found[0]
    assert trace["runtime"] == "real_cpu"
    assert trace["outcome"] == ("client_disconnect" if cancel else "success"), trace["outcome"]
    assert [event["detail"] for event in trace["events"][-2:]] == ["released", "recorded"]
    replicas = client.get(f"/api/v1/services/{trace['service_id']}/replicas").json()["items"]
    assert all(r["active_requests"] == 0 for r in replicas)
    print(
        json.dumps(
            {
                "request_id": ident,
                "outcome": trace["outcome"],
                "stream": stream,
                "first_token_ms": trace["first_token_ms"],
                "total_ms": round(1000 * duration, 2),
                "server_ms": trace["duration_ms"],
                "generated_tokens": count if not cancel else None,
                "tps_end_to_end": round(count / duration, 2) if count else None,
                "cpu_pct": cpu,
                "rss_mib_sample_max": round(max(rss) / 2**20, 1),
            },
            ensure_ascii=False,
        ),
        flush=True,
    )
    return ident


def failure_checks(directory: Path) -> None:
    # A live backend stalls after the gateway has admitted the request.
    os.environ["MINI_DEMO_INFERENCE_TIMEOUT"] = "2"
    try:
        with session(directory) as (client, parent):
            model = child(parent, directory)
            model.suspend()
            try:
                response = client.post(CHAT, json=payload("hello", False))
            finally:
                model.resume()
            assert response.status_code == 503, response.status_code
            ident = response.headers["x-observatory-request-id"]
            for _ in range(50):
                items = client.get(TRACES, params={"history": 1}).json()["items"]
                row = next(
                    (r for r in items if r["request_id"] == ident and r["duration_ms"]), None
                )
                if row:
                    break
                time.sleep(0.1)
            assert row and row["outcome"] in {"first_token_timeout", "inference_timeout"}
            assert [e["detail"] for e in row["events"][-2:]] == ["released", "recorded"]
            replicas = client.get(f"/api/v1/services/{row['service_id']}/replicas").json()["items"]
            assert replicas and all(r["active_requests"] == 0 for r in replicas)
            print("Timeout", response.status_code, row["outcome"], row["duration_ms"], flush=True)
            if sys.platform == "win32":
                api = model.parent()
                assert api and (api == parent or api in parent.children(recursive=True))
                api.kill()
                api.wait(timeout=10)
                parent.wait(timeout=10)
                model.wait(timeout=10)
                print("API killed, owned llama-server exited", flush=True)
    finally:
        os.environ.pop("MINI_DEMO_INFERENCE_TIMEOUT", None)


def main(directory: Path, samples: int) -> None:
    failure_checks(directory)
    with session(directory) as (client, parent):
        server = child(parent, directory)
        ids = [
            measure(client, server, "用一句话解释什么是集群。", stream=False),
            measure(client, server, "请用两句话介绍北京的故宫。", stream=True),
            measure(client, server, "写一篇三百字的旅行日记。", stream=True, cancel=True),
        ]
        if samples:
            for i in range(samples + 1):
                for stream in (bool(i % 2), not bool(i % 2)):
                    measure(client, server, "用一句话解释什么是集群。", stream=stream)
        server.kill()
        server.wait(timeout=10)
        for _ in range(30):
            if client.get(CONTROL).json()["state"] == "failed":
                break
            time.sleep(0.2)
        else:
            raise RuntimeError("Model exit undetected")
        assert client.post(CHAT, json=payload("你好", False)).status_code == 503
        assert client.post(CONTROL, json={"action": "restart"}).json()["state"] == "ready"
        ids.append(measure(client, child(parent, directory), "用一句话描述海洋。", stream=True))
        assert client.post(CONTROL, json={"action": "stop"}).json()["state"] == "stopped"
    with session(directory) as (client, _):
        history = client.get(TRACES, params={"history": 1, "limit": 100}).json()
        assert set(ids) <= {row["request_id"] for row in history["items"]}
        print("CPU exit, recovery, release, restart history verified", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--cpu-dir", type=Path, default=DEFAULT_DIR)
    parser.add_argument("--samples", type=int, choices=range(0, 21), default=0)
    args = parser.parse_args()
    main(args.cpu_dir.resolve(), args.samples)
