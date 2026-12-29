"""Dedicated STORM HTTP surface. Never mounted on the Mini production app."""

from __future__ import annotations

import asyncio
import hashlib
import secrets
import sqlite3
from collections import OrderedDict
from collections.abc import AsyncIterator, Awaitable, Callable
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Literal, get_args
from uuid import UUID

from fastapi import FastAPI, HTTPException, Query, Request
from fastapi.exceptions import RequestValidationError
from starlette.responses import FileResponse, JSONResponse, RedirectResponse, Response
from starlette.staticfiles import StaticFiles

from storm.archive import ACTIVE, Archive, Record, digest, summary
from storm.config import Action, Config, FaultKind, presets
from storm.experiment import Experiment

PREFIX = "/api/storm"
MAX_BODY = 256 * 1024


class Controller:
    def __init__(self, root: Path, llmd: Path | None = None, toxi: Path | None = None):
        self.archive = Archive(root)
        self.llmd = llmd
        self.toxi = toxi
        self.web_manifest_sha256: str | None = None
        self.current: Experiment | None = None
        self.runner: asyncio.Task[None] | None = None
        self.lock = asyncio.Lock()
        self.seen: OrderedDict[str, tuple[str, str]] = OrderedDict()

    def busy(self) -> bool:
        return bool(self.runner and not self.runner.done())

    async def state(self, rid: str) -> Record:
        current, runner = self.current, self.runner
        if current and current.run_id == rid:
            # A new run can be admitted as soon as the previous flush finishes.
            if current.status not in ACTIVE and runner is not None:
                await asyncio.shield(runner)
            return current.state()
        if rid not in self.archive.index:
            raise HTTPException(404, "未找到实验记录")
        return await asyncio.to_thread(self.archive.load, rid)

    async def mutate(self, key: str, op: Config | Action, rid: str = "") -> Record:
        fingerprint = digest([rid, op.model_dump()])
        async with self.lock:
            if key in self.seen:
                recorded, prev = self.seen[key]
                if recorded != fingerprint:
                    raise HTTPException(409, "操作编号与原始请求不一致")
                return await self.state(prev)
            try:
                if isinstance(op, Config):
                    if self.busy():
                        raise HTTPException(409, "请先停止当前实验")
                    run = Experiment(op, self.archive, self.llmd, self.toxi)
                    run.metadata["environment"]["web_manifest_sha256"] = self.web_manifest_sha256
                    await asyncio.to_thread(self.archive.create, run.state(), run.items)
                    self.current = run
                    self.runner = asyncio.create_task(run.execute())
                elif self.current and self.current.run_id == rid and self.busy():
                    run = self.current
                    run.action(op)
                else:
                    raise HTTPException(409, "该实验已结束或不存在")
            except ValueError as exc:
                raise HTTPException(422, str(exc)[:160]) from None
            self.seen[key] = (fingerprint, run.run_id)
            if len(self.seen) > 512:
                self.seen.popitem(last=False)
            return run.state()

    async def shutdown(self) -> None:
        if self.current and self.busy():
            self.current.stop.set()
        if self.runner:
            await self.runner


def app_for(controller: Controller, web: Path, origin: str) -> FastAPI:
    manifest = web / "observatory.json"
    if manifest.is_file() and not manifest.is_symlink():
        controller.web_manifest_sha256 = hashlib.sha256(manifest.read_bytes()).hexdigest()
    token = secrets.token_urlsafe(32)
    host = origin.removeprefix("http://")

    @asynccontextmanager
    async def lifespan(_: FastAPI) -> AsyncIterator[None]:
        try:
            yield
        finally:
            await controller.shutdown()

    app = FastAPI(lifespan=lifespan, docs_url=None, redoc_url=None, openapi_url=None)

    @app.middleware("http")
    async def boundary(
        req: Request, call_next: Callable[[Request], Awaitable[Response]]
    ) -> Response:
        headers = req.headers
        if (
            headers.getlist("host") != [host]
            or headers.get("origin", origin) != origin
            or headers.get("sec-fetch-site", "none") not in ("same-origin", "none")
        ):
            return JSONResponse({"detail": "本地专用入口"}, 403)
        if req.method not in ("GET", "HEAD"):
            if (
                req.method != "POST"
                or headers.getlist("origin") != [origin]
                or not secrets.compare_digest(
                    headers.get("x-storm-token", "").encode(), token.encode()
                )
            ):
                return JSONResponse({"detail": "会话失效, 请刷新页面"}, 403)
            try:
                UUID(headers.get("x-action-id", ""))
            except ValueError:
                return JSONResponse({"detail": "缺少有效操作编号"}, 400)
            length = headers.get("content-length", "")
            if (
                "transfer-encoding" in headers
                or not length.isdecimal()
                or len(length) > 8
                or int(length) > MAX_BODY
                or headers.get("content-type", "").split(";")[0] != "application/json"
            ):
                return JSONResponse({"detail": "仅支持不超过 256 KiB 的 JSON"}, 413)
        response = await call_next(req)
        response.headers.update(
            {
                "Cache-Control": "no-store",
                "X-Content-Type-Options": "nosniff",
                "Content-Security-Policy": "default-src 'self'; frame-ancestors 'none'; "
                "object-src 'none'; base-uri 'none'; style-src 'self' 'unsafe-inline'; "
                "img-src 'self' data:; connect-src 'self'",
                "Referrer-Policy": "no-referrer",
            }
        )
        return response

    @app.exception_handler(RequestValidationError)
    async def validation(_: Request, exc: RequestValidationError) -> Response:
        # Pydantic input may contain a pasted row; never echo it into the response.
        return JSONResponse(
            {"detail": [{"loc": e["loc"], "msg": e["msg"]} for e in exc.errors()[:8]]}, 422
        )

    @app.exception_handler(ValueError)
    @app.exception_handler(KeyError)
    @app.exception_handler(sqlite3.Error)
    @app.exception_handler(OSError)
    async def unavailable(_: Request, exc: Exception) -> Response:
        return JSONResponse({"detail": "实验归档不可用或校验失败"}, 409)

    @app.get("/")
    @app.get("/storm/")
    async def home() -> RedirectResponse:
        return RedirectResponse("/storm")

    @app.get("/storm")
    async def index() -> FileResponse:
        return FileResponse(web / "index.html")

    @app.get("/mark.svg")
    async def icon() -> FileResponse:
        if not (web / "mark.svg").is_file():
            raise HTTPException(404, "缺少站点图标")
        return FileResponse(web / "mark.svg")

    app.mount("/assets", StaticFiles(directory=web / "assets"))

    @app.get(PREFIX + "/catalog")
    async def catalog() -> Record:
        return {
            "token": token,
            "engine": "llm-d" if controller.llmd else "native",
            "network": "toxiproxy" if controller.toxi else "native",
            "presets": presets(),
            "faults": list(get_args(FaultKind)),
        }

    @app.get(PREFIX + "/runs")
    async def listing() -> Record:
        listing = controller.archive.listing()
        current = controller.current
        if current:
            listing = [
                summary(await controller.state(current.run_id)),
                *(s for s in listing if s["run_id"] != current.run_id),
            ]
        return dict(runs=listing, unreadable=controller.archive.unreadable)

    @app.post(PREFIX + "/runs")
    async def launch(request: Request, spec: Config) -> Record:
        return await controller.mutate(request.headers["x-action-id"], spec)

    @app.get(PREFIX + "/runs/{rid}")
    async def get(rid: str) -> Record:
        return await controller.state(rid)

    @app.post(PREFIX + "/runs/{rid}/actions")
    async def action(rid: str, request: Request, command: Action) -> Record:
        return await controller.mutate(request.headers["x-action-id"], command, rid)

    @app.get(PREFIX + "/runs/{rid}/events")
    async def page(
        rid: str,
        after: int = Query(0, ge=0),
        limit: int = Query(500, ge=1, le=1000),
        request_id: str | None = Query(None, max_length=80),
    ) -> Record:
        if controller.current and controller.current.run_id == rid:
            events = controller.current.events
        else:
            await controller.state(rid)
            events = await asyncio.to_thread(controller.archive.events, rid)
        subset = events[after:]
        if request_id is not None:
            subset = [e for e in subset if e["detail"].get("request_id") == request_id]
        return dict(events=subset[:limit], more=len(subset) > limit)

    @app.get(PREFIX + "/runs/{rid}/export")
    async def export(rid: str, format: Literal["json", "csv", "zip"] = "zip") -> Response:
        state = await controller.state(rid)
        if state["status"] in ACTIVE:
            raise HTTPException(409, "等待本轮归档完成")
        data = await asyncio.to_thread(controller.archive.export, rid, format)
        return Response(
            data,
            media_type={"json": "application/json", "csv": "text/csv", "zip": "application/zip"}[
                format
            ],
            headers={"Content-Disposition": f'attachment; filename="storm-{rid}.{format}"'},
        )

    @app.get(PREFIX + "/compare")
    async def compare(left: str, right: str) -> Record:
        a, b = summary(await controller.state(left)), summary(await controller.state(right))
        delta: dict[str, float] = {}
        for key, v in a["metrics"].items():
            if key not in b["metrics"]:  # Older archives do not have engine queue samples.
                continue
            w = b["metrics"][key]
            if isinstance(v, dict) and isinstance(w, dict):
                for q in ("p50", "p95", "p99"):
                    if isinstance(v.get(q), int | float) and isinstance(w.get(q), int | float):
                        delta[f"{key}.{q}"] = w[q] - v[q]
            elif isinstance(v, int | float) and isinstance(w, int | float):
                delta[key] = w - v
        return dict(left=a, right=b, same_load=a["load_hash"] == b["load_hash"], delta=delta)

    return app
