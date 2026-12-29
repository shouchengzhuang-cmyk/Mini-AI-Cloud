"""Serve one validated, opt-in Observatory build from memory."""

import hashlib
import json
import logging
import os
import re
from pathlib import Path

from fastapi import FastAPI
from fastapi.responses import HTMLResponse, Response

from api.observatory_evidence import install_evidence
from api.observatory_gateway import install_gateway_traces
from api.observatory_recovery import install_recovery

DIST = Path(__file__).resolve().parents[1] / "web" / "observatory" / "dist"
CONTROL_MODE = '<meta name="observatory-mode" content="control">'
HEADERS = {
    "Cache-Control": "no-store",
    "X-Content-Type-Options": "nosniff",
    "Referrer-Policy": "no-referrer",
    "Content-Security-Policy": (
        "default-src 'self'; script-src 'self'; style-src 'self'; "
        "img-src 'self' data:; connect-src 'self'; object-src 'none'; "
        "base-uri 'none'; form-action 'none'; frame-ancestors 'none'"
    ),
}
TYPES = {
    "js": "text/javascript",
    "css": "text/css",
    "svg": "image/svg+xml",
    "woff2": "font/woff2",
    "png": "image/png",
}


def _bundle(dist: Path) -> tuple[str, dict[str, bytes]]:
    archive: dict[str, bytes] = {}
    manifest = json.loads((dist / "observatory.json").read_text(encoding="utf-8"))
    if not isinstance(manifest, dict) or manifest.get("api") != "mini.observatory/v1":
        raise ValueError("Incompatible Observatory")
    files = manifest["files"]
    if not isinstance(files, dict):
        raise ValueError("Invalid manifest")
    for name, digest in files.items():
        if name not in {"index.html", "mark.svg"} and not re.fullmatch(
            r"assets/[a-zA-Z0-9._-]+\.(?:js|css|svg|woff2|png)", name
        ):
            raise ValueError("Invalid asset path")
        path = (dist / name).resolve()
        if not path.is_relative_to(dist):
            raise ValueError("Asset outside release")
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() != digest:
            raise ValueError("Asset version mismatch")
        archive[name] = data
    template = archive.pop("index.html").decode()
    referenced = set(re.findall(r'["\x27]\./(assets/[^"\x27]+)', template))
    if (
        not referenced
        or not referenced.issubset(archive)
        or "mark.svg" not in archive
        or "</head>" not in template
    ):
        raise ValueError("Incomplete release")
    return template, archive


def install_observatory(app: FastAPI) -> None:
    if os.getenv("MINI_OBSERVATORY_ENABLED") != "1":
        return
    try:
        template, archive = _bundle(
            Path(os.environ.get("MINI_OBSERVATORY_DIST", str(DIST))).resolve()
        )
    except (OSError, ValueError, KeyError, TypeError):
        logging.getLogger(__name__).warning(
            "Check Observatory bundle compatibility and MINI_OBSERVATORY_DIST."
        )
        template, archive = "", {}
    mode = CONTROL_MODE
    if (
        os.getenv("MINI_OBSERVATORY_DEMO") == "1"
        and getattr(getattr(app.state, "settings", None), "app_env", None) == "test"
    ):
        mode += '<meta name="observatory-demo" content="loopback">'
    template = template.replace("Observatory · 调度实验室", "Observatory · 控制面")

    @app.get("/observatory/", include_in_schema=False)
    async def observatory_index() -> HTMLResponse:
        if not template:
            return HTMLResponse(
                "Observatory build missing or incompatible. Check MINI_OBSERVATORY_DIST.",
                status_code=503,
                headers=HEADERS,
            )
        return HTMLResponse(template.replace("</head>", mode + "</head>", 1), headers=HEADERS)

    if template:
        install_evidence(app)
        install_gateway_traces(app)
        install_recovery(app)

        @app.get("/observatory/{name:path}", include_in_schema=False)
        async def asset(name: str) -> Response:
            if name not in archive:
                return Response(status_code=404, headers=HEADERS)
            return Response(
                archive[name], media_type=TYPES[name.rsplit(".", 1)[1]], headers=HEADERS
            )
