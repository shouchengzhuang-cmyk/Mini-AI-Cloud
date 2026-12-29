"""Real loopback HTTP inference with the dedicated fake model controller."""

import hashlib
import json
from pathlib import Path

import httpx
import pytest

from scripts.observatory_demo import demo


async def test_probe(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "1")
    (tmp_path / "assets").mkdir()
    files = {
        "index.html": b'<head><script src="./assets/test.js"></script></head>',
        "assets/test.js": b"export {}",
        "mark.svg": b"<svg/>",
    }
    for name, content in files.items():
        (tmp_path / name).write_bytes(content)
    manifest = {
        "api": "mini.observatory/v1",
        "files": {n: hashlib.sha256(v).hexdigest() for n, v in files.items()},
    }
    (tmp_path / "observatory.json").write_text(json.dumps(manifest), encoding="utf8")
    monkeypatch.setenv("MINI_OBSERVATORY_DIST", str(tmp_path))
    origin = "http://127.0.0.1:8897"
    async with (
        demo(8897) as gate,
        httpx.AsyncClient(
            base_url=origin, transport=httpx.ASGITransport(app=gate), headers={"Origin": origin}
        ) as client,
    ):
        login = await client.post("/observatory-demo/session")
        client.headers["X-API-Key"] = login.json()["api_key"]
        assert (await client.post("/v1/chat/completions", json={})).status_code == 403
        for mode in ("stream", "normal", "missing"):
            response = await client.post("/observatory-demo/probe", json={"scenario": mode})
            assert response.status_code == 200, response.text
            status = response.json()["status_code"]
            assert status == 200 if mode != "missing" else status >= 400, status
            traces = await client.get("/api/v1/observatory/gateway/traces")
            assert traces.status_code == 200
            trace = traces.json()["items"][0]
            assert trace["status_code"] == status
            assert trace["request_id"] == response.json()["request_id"]
            assert "Observatory local probe" not in traces.text
            if mode == "stream":
                assert trace["first_token_ms"] is not None
                stages = [e["stage"] for e in trace["events"]]
                assert {"dispatch", "first_chunk", "first_token", "release", "usage"} <= set(stages)
