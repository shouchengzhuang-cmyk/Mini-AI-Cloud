"""Run against an explicitly supplied disposable PostgreSQL archive or temporary SQLite."""

import asyncio
import inspect
import os
import subprocess
import sys
import tempfile
import time
import uuid
from pathlib import Path
from statistics import median

import httpx

from api.observatory_gateway import GatewayTrace, GatewayTraces
from scripts.observatory_metrics import report
from tests.unit import test_gateway as fixtures
from tests.unit.test_observatory_gateway import USAGE, _gateway


async def verify(project: uuid.UUID, write: bool) -> None:
    traces = GatewayTraces()
    assert traces.archive
    if write:
        for _ in range(8):
            t = traces.begin(project, "/v1/completions", False)
            t.status_code = 200
            t.terminate("success", None, streaming=False)
            t.finish()
    else:
        rows, _ = await traces.archive.read(project, 50)
        assert len(rows) == 16 and all(
            GatewayTrace.model_validate_json(s).duration_ms is not None for s in rows
        )
        assert not (await traces.archive.read(uuid.uuid4(), 50))[0]
    await traces.archive.close()
    assert not traces.archive.dropped


async def bench(path: Path) -> None:
    fixture = inspect.unwrap(fixtures.gateway_database)(path)
    db = await anext(fixture)
    try:
        await fixtures._ready_service(db)

        def upstream(_: httpx.Request) -> httpx.Response:
            return httpx.Response(200, json={"choices": [{"text": "ok"}], "usage": USAGE})

        for mode in ("off", "memory", "sql"):
            if mode == "sql":
                os.environ["MINI_OBSERVATORY_TRACE_URL"] = (
                    "sqlite+aiosqlite:///" + (path / "archive.db").as_posix()
                )
            else:
                os.environ.pop("MINI_OBSERVATORY_TRACE_URL", None)
            async with _gateway(db, upstream, enabled=mode != "off") as (app, client):
                times = []
                for i in range(33):
                    start = time.perf_counter()
                    r = await client.post(
                        "/v1/completions", json={"model": "chat-main", "prompt": "benchmark"}
                    )
                    assert r.status_code == 200
                    if i >= 3:
                        times.append(1000 * (time.perf_counter() - start))
                report(mode, times)
                if mode == "sql":
                    archive = app.state.gateway_traces.archive
                    await archive.pending.join()
                    reads = []
                    async with archive.engine.connect() as conn:
                        from sqlalchemy import text

                        project = uuid.UUID(
                            str(
                                await conn.scalar(
                                    text("SELECT project FROM observatory_trace_v1 LIMIT 1")
                                )
                            )
                        )
                    for j in range(33):
                        start = time.perf_counter()
                        rows, _ = await archive.read(project, 50)
                        assert len(rows) == 33
                        if j >= 3:
                            reads.append(1000 * (time.perf_counter() - start))
                    report("history", reads)
                    await archive.close()
                    assert archive.dropped == 0
                print(
                    mode,
                    "median_ms p95_ms rps",
                    *(round(n, 2) for n in (median(times), sorted(times)[28], 30000 / sum(times))),
                )
    finally:
        await fixture.aclose()


if __name__ == "__main__":
    if len(sys.argv) == 3:
        asyncio.run(verify(uuid.UUID(sys.argv[1]), sys.argv[2] == "write"))
    else:
        with tempfile.TemporaryDirectory() as directory:
            base = Path(directory)
            if "--disposable-pg" not in sys.argv:
                os.environ["MINI_OBSERVATORY_TRACE_URL"] = (
                    "sqlite+aiosqlite:///" + (base / "shared.db").as_posix()
                )
            elif not os.environ.get("MINI_OBSERVATORY_TRACE_URL", "").startswith(
                "postgresql+asyncpg://"
            ):
                raise SystemExit("supply isolated PostgreSQL URL")
            args = [sys.executable, "-m", "scripts.observatory_archive_check", str(uuid.uuid4())]
            for mode in ("write", "read"):
                workers = [subprocess.Popen([*args, mode]) for _ in range(2)]
                codes = [w.wait() for w in workers]
                assert codes == [0, 0], codes
            print("two writers, two restarted readers: 16/16")
            asyncio.run(bench(base))
