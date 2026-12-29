import hashlib
import json
from pathlib import Path

import pytest
from fastapi import FastAPI
from httpx import ASGITransport, AsyncClient

from api import observatory_live
from api.workbench import install_workbench


def _client() -> AsyncClient:
    app = FastAPI()
    install_workbench(app)
    observatory_live.install_observatory(app)
    return AsyncClient(
        transport=ASGITransport(app=app, root_path="/mini"),
        base_url="https://testserver/mini/",
    )


async def test_default_does_not_mount(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("MINI_OBSERVATORY_ENABLED", raising=False)
    async with _client() as client:
        assert (await client.get("observatory/")).status_code == 404
        assert (await client.get("observatory/assets/a.js")).status_code == 404
        assert (await client.get("workbench/")).status_code == 200


async def test_missing_bundle_only_disables_portal(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "1")
    monkeypatch.setattr(observatory_live, "DIST", tmp_path)
    async with _client() as client:
        response = await client.get("observatory/")
        assert response.status_code == 503
        assert response.headers["cache-control"] == "no-store"
        assert (await client.get("workbench")).status_code == 200


async def test_assets_scoped_and_same_origin_with_prefix(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.setenv("MINI_OBSERVATORY_ENABLED", "1")
    monkeypatch.setattr(observatory_live, "DIST", tmp_path)
    assets = tmp_path / "assets"
    assets.mkdir()
    (tmp_path / "mark.svg").write_text("<svg/>", encoding="utf-8")
    (assets / "a.js").write_text("export {}", encoding="utf-8")
    (tmp_path / "index.html").write_text(
        '<head><script src="./assets/a.js"></script></head>', encoding="utf-8"
    )
    manifest = {
        "api": "mini.observatory/v1",
        "files": {
            n: hashlib.sha256((tmp_path / n).read_bytes()).hexdigest()
            for n in ("index.html", "mark.svg", "assets/a.js")
        },
    }
    (tmp_path / "observatory.json").write_text(json.dumps(manifest), encoding="utf8")
    async with _client() as client:
        response = await client.get("observatory", follow_redirects=True)
        assert response.url.path == "/mini/observatory/"
        assert response.status_code == 200
        assert observatory_live.CONTROL_MODE in response.text
        assert response.headers["cache-control"] == "no-store"
        csp = response.headers["content-security-policy"]
        assert "connect-src 'self';" in csp
        assert "frame-ancestors 'none'" in csp
        assert "form-action 'none'" in csp
        assert (await client.get("observatory/assets/a.js")).text == "export {}"
        assert (await client.get("observatory/mark.svg")).text == "<svg/>"
        assert (await client.get("observatory/assets/%2e%2e/index.html")).status_code == 404
        assert (await client.get("observatory/index.html")).status_code == 404
        assert (await client.get("workbench/assets/workbench.js")).status_code == 200
        assert "/observatory/" not in (await client.get("openapi.json")).json()["paths"]

    (assets / "a.js").write_text("changed", encoding="utf8")
    async with _client() as client:
        assert (await client.get("observatory/")).status_code == 503
        assert (await client.get("workbench/")).status_code == 200
    manifest["api"] = "mini.observatory/v9"
    (tmp_path / "observatory.json").write_text(json.dumps(manifest), encoding="utf8")
    async with _client() as client:
        assert (await client.get("observatory/")).status_code == 503
