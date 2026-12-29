import asyncio
import time
import uuid
from pathlib import Path

import httpx
import pytest

from api.observatory_gateway import TRACE_HEADER, GatewayTrace, GatewayTraces
from api.trace_archive import TraceArchive
from core.database import Database
from tests.unit import test_gateway as fixtures
from tests.unit.test_gateway import gateway_database as gateway_database
from tests.unit.test_observatory_gateway import URL, USAGE, _gateway


async def test_restart_history_page(
    gateway_database: Database, monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    url = "sqlite+aiosqlite:///" + (tmp_path / "history.db").as_posix()
    monkeypatch.setenv("MINI_OBSERVATORY_TRACE_URL", url)
    await fixtures._ready_service(gateway_database)
    marker = uuid.uuid4().hex

    def upstream(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"choices": [{"text": marker}], "usage": USAGE})

    async with _gateway(gateway_database, upstream) as (app, client):
        ids = []
        for name in ["chat-main", "absent"]:
            response = await client.post(
                "/v1/completions",
                json={"model": name, "prompt": marker},
                headers={"X-API-Key": marker},
            )
            ids.append(response.headers[TRACE_HEADER])
        await app.state.gateway_traces.archive.close()
    async with _gateway(gateway_database, upstream) as (app, client):
        assert (await client.get(URL)).json() == {"items": []}
        first = await client.get(URL, params={"history": 1, "limit": 1})
        assert first.json()["archive"] == "online"
        assert first.json()["items"][0]["request_id"] == ids[1]
        second = await client.get(
            URL, params={"history": 1, "limit": 1, "before": first.json()["next_cursor"]}
        )
        assert marker not in second.text + first.text
        (item,) = second.json()["items"]
        assert (
            item["request_id"] == ids[0]
            and item["status_code"] == 200
            and item["duration_ms"] is not None
        )
        for params, count in [
            ({"errors": "1"}, 1),
            ({"q": ids[0]}, 1),
            ({"since": str(int(time.time() * 1000) + 5000)}, 0),
            ({"until": "1"}, 0),
            ({"stream": "1"}, 0),
        ]:
            data = await client.get(URL, params={"history": "1", **params})
            assert len(data.json()["items"]) == count
        await app.state.gateway_traces.archive.close()


async def test_bounded_order_and_retention(tmp_path: Path) -> None:
    url = "sqlite+aiosqlite:///" + (tmp_path / "history.db").as_posix()
    store = TraceArchive(url, queue_size=2, capacity=1, ttl=1)
    project = uuid.uuid4()

    def make() -> GatewayTrace:
        return GatewayTrace(path="/v1/completions", streamed=False)

    trace = make()
    early = trace.model_copy()
    store.offer(project, make())
    trace.duration_ms = 1
    store.offer(project, trace)
    store.offer(project, early)
    assert store.dropped == 1
    await store.pending.join()
    store.offer(project, early)
    await store.pending.join()
    (row,) = (await store.read(project, 10))[0]
    assert GatewayTrace.model_validate_json(row).duration_ms == 1
    assert (await store.read(uuid.uuid4(), 10))[0] == []
    store.offer(project, make())
    await store.pending.join()
    assert len((await store.read(project, 10))[0]) == 1
    other = uuid.uuid4()
    store.offer(other, make())
    await store.pending.join()
    assert len((await store.read(other, 10))[0]) == 1
    assert len((await store.read(project, 10))[0]) == 1
    await asyncio.sleep(1.01)
    assert (await store.read(project, 10))[0] == []
    await store.store([])
    await store.close()


async def test_unavailable_is_not_fatal(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.setenv(
        "MINI_OBSERVATORY_TRACE_URL",
        "sqlite+aiosqlite:///" + (tmp_path / "missing" / "x.db").as_posix(),
    )
    feed = GatewayTraces()
    project = uuid.uuid4()
    feed.begin(project, "/v1/completions", False)
    assert feed.archive
    await feed.archive.pending.join()
    assert feed.archive.degraded and feed.archive.dropped == 1
    assert len(feed.recent(project, 10).items) == 1
    await feed.archive.close()


async def test_parallel_archive_open_serializes_ddl(tmp_path: Path) -> None:
    url = "sqlite+aiosqlite:///" + (tmp_path / "fresh.db").as_posix()
    stores = [TraceArchive(url) for _ in range(6)]
    try:
        await asyncio.gather(*(s.ensure() for s in stores))
        assert all(s.ready for s in stores)
    finally:
        await asyncio.gather(*(s.close() for s in stores))
