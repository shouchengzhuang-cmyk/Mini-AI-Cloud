"""Exercise trace collection through the gateway and its real SQLite repositories."""

import uuid
from collections.abc import AsyncIterator, Callable
from contextlib import asynccontextmanager
from dataclasses import replace

import httpx
import pytest
from fastapi import FastAPI
from sqlalchemy import select

from api.dependencies import get_principal
from api.errors import register_exception_handlers
from api.observatory_gateway import (
    TRACE_HEADER,
    GatewayTrace,
    GatewayTraces,
    install_gateway_traces,
)
from api.routes import gateway as gateway_routes
from api.services.gateway import GatewayMetrics, GatewayService
from core.database import Database
from core.rbac import Principal, PrincipalKind
from models.usage import ServingRequestUsage
from repositories.services import ServiceRepository
from repositories.usage import UsageRepository
from tests.unit import test_gateway as fixtures
from tests.unit.test_gateway import gateway_database as gateway_database

URL = "/api/v1/observatory/gateway/traces"
CHAT = "/v1/chat/completions"
USAGE = {"prompt_tokens": 2, "completion_tokens": 3, "total_tokens": 5}


@asynccontextmanager
async def _gateway(
    db: Database, handler: Callable[[httpx.Request], httpx.Response], *, enabled: bool = True
) -> AsyncIterator[tuple[FastAPI, httpx.AsyncClient]]:
    async with httpx.AsyncClient(transport=httpx.MockTransport(handler)) as upstream:
        app = FastAPI()
        app.state.gateway_service = GatewayService(
            db,
            upstream,
            GatewayMetrics(),
            request_timeout=5,
            endpoint_host_allowlist="*.test",
            fallback_attempts=1,
        )
        register_exception_handlers(app)
        app.include_router(gateway_routes.router)
        app.dependency_overrides[get_principal] = fixtures._api_key_principal
        if enabled:
            install_gateway_traces(app)
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://gateway.test"
        ) as client:
            yield app, client


async def test_private_trace_matches_usage_and_project(gateway_database: Database) -> None:
    service, replicas = await fixtures._ready_service(gateway_database)
    marker = uuid.uuid4().hex

    def upstream(request: httpx.Request) -> httpx.Response:
        return httpx.Response(200, json={"choices": [{"text": marker}], "usage": USAGE})

    async with _gateway(gateway_database, upstream) as (app, client):
        result = await client.post(
            "/v1/completions",
            json={"model": "chat-main", "prompt": marker},
            headers={TRACE_HEADER: marker, "X-API-Key": marker},
        )
        assert result.status_code == 200
        response = await client.get(URL)
        assert response.headers["cache-control"] == "private, no-store"
        assert all(
            word not in response.text
            for word in [marker, ".test", "org/upstream-model", "chat-main"]
        )
        (trace,) = response.json()["items"]
        assert trace["request_id"] == result.headers[TRACE_HEADER]
        assert trace["service_id"] == str(service)
        assert trace["replica_id"] in {str(replica.id) for replica in replicas}
        assert trace["outcome"] == "success"
        assert trace["first_chunk_ms"] is not None and trace["first_token_ms"] is None
        assert [event["stage"] for event in trace["events"]] == [
            "authenticated",
            "route_selected",
            "replica_acquired",
            "dispatch",
            "headers",
            "first_chunk",
            "response",
            "release",
            "usage",
        ]
        async with gateway_database.session() as session:
            usage = await session.scalar(select(ServingRequestUsage))
            assert usage and str(usage.request_id) == trace["request_id"]
            assert trace["total_tokens"] == usage.total_tokens == 5
        for limit in (0, 101):
            assert (await client.get(URL, params={"limit": limit})).status_code == 422
        app.dependency_overrides[get_principal] = lambda: replace(
            fixtures._api_key_principal(), project_id=uuid.uuid4()
        )
        assert (await client.get(URL, params={"project_id": str(fixtures.PROJECT_ID)})).json() == {
            "items": []
        }
        app.dependency_overrides[get_principal] = lambda: Principal(
            kind=PrincipalKind.LEGACY, project_id=fixtures.PROJECT_ID
        )
        assert (await client.get(URL)).status_code == 403
        assert (await client.post(CHAT, json={"model": marker})).status_code == 401
        app.dependency_overrides[get_principal] = fixtures._api_key_principal
        assert len((await client.get(URL)).json()["items"]) == 1


@pytest.mark.parametrize("enabled", [False, True])
async def test_routing_error_opt_in(gateway_database: Database, enabled: bool) -> None:
    async with _gateway(gateway_database, lambda _: httpx.Response(500), enabled=enabled) as (
        _,
        client,
    ):
        result = await client.post(CHAT, json={"model": "private-unknown-model"})
        assert result.status_code == 404
        response = await client.get(URL)
        if not enabled:
            assert response.status_code == 404 and TRACE_HEADER not in result.headers
            return
        (trace,) = response.json()["items"]
        assert "private-unknown-model" not in response.text
        assert result.headers[TRACE_HEADER] == trace["request_id"]
        assert trace["status_code"] == 404 and trace["error_code"] == "MODEL_NOT_FOUND"
        assert [event["stage"] for event in trace["events"]] == ["authenticated", "error"]


@pytest.mark.parametrize("fault", [False, True])
async def test_sse_first_text_and_terminal_outcome(gateway_database: Database, fault: bool) -> None:
    await fixtures._ready_service(gateway_database)
    chunks = [
        b'data: {"choices":[{"delta":{"role":"assistant"}}]}\n\n',
        b'data: {"choices":[{"delta":{"cont',
        b'ent":"hidden-text"}}]}\n\n',
        b'data: {"choices":[],"usage":'
        b'{"prompt_tokens":2,"completion_tokens":3,"total_tokens":5}}\n\n',
        b"data: [DONE]\n\n",
    ]

    def upstream(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=fixtures.FaultAfterFirstChunkStream(request)
            if fault
            else fixtures.ChunkStream(chunks),
        )

    async with _gateway(gateway_database, upstream) as (_, client):
        result = await client.post(CHAT, json={"model": "chat-main", "stream": True})
        assert result.status_code == 200
        response = await client.get(URL)
        (trace,) = response.json()["items"]
        assert "hidden-text" not in response.text and "pinned" not in response.text
        assert trace["first_chunk_ms"] <= trace["first_token_ms"] <= trace["duration_ms"]
        assert [event["stage"] for event in trace["events"]][-5:] == [
            "first_chunk",
            "first_token",
            "error" if fault else "stream_end",
            "release",
            "usage",
        ]
        assert [event["detail"] for event in trace["events"]][-2:] == ["released", "recorded"]
        if fault:
            assert trace["outcome"] == "upstream_disconnected"
            assert trace["error_code"] == "UPSTREAM_DISCONNECTED"
        else:
            assert result.content == b"".join(chunks)
            assert trace["total_tokens"] == 5


async def test_disconnect_and_cleanup_once(gateway_database: Database) -> None:
    await fixtures._ready_service(gateway_database)

    def upstream(request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            stream=fixtures.ChunkStream([b'data: {"choices":[]}\n\n', b"data: [DONE]\n\n"]),
        )

    async with _gateway(gateway_database, upstream) as (app, _):
        service: GatewayService = app.state.gateway_service
        trace = GatewayTrace(path="/v1/completions", streamed=True)
        result = await service.forward(
            project_id=fixtures.PROJECT_ID,
            public_model="chat-main",
            path=trace.path,
            payload={"model": "chat-main", "stream": True},
            request_headers={},
            stream_requested=True,
            client_disconnected=fixtures._true,
            trace=trace,
        )
        assert result.stream and result.cleanup
        async for _chunk in result.stream:
            pass
        await result.cleanup()
        assert trace.outcome == "client_disconnect" and trace.first_token_ms is None
        assert [event.stage for event in trace.events][-3:] == [
            "client_disconnect",
            "release",
            "usage",
        ]


async def test_vendor_fallback_and_usage_failure(
    gateway_database: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    logical, _, ascend = await fixtures._ready_dual_vendor_services(gateway_database)

    def upstream(request: httpx.Request) -> httpx.Response:
        if request.url.host.startswith("worker-"):
            raise httpx.ConnectError("not-for-trace", request=request)
        return httpx.Response(200, json={"choices": [], "usage": USAGE})

    async def fail(*args: object, **kwargs: object) -> None:
        raise RuntimeError("usage-failure-not-for-trace")

    monkeypatch.setattr(UsageRepository, "record_serving_request", fail)
    async with _gateway(gateway_database, upstream) as (_, client):
        result = await client.post(CHAT, json={"model": "logical-chat", "messages": []})
        assert result.status_code == 200
        response = await client.get(URL)
        (trace,) = response.json()["items"]
        assert "not-for-trace" not in response.text
        assert trace["logical_model_id"] == str(logical) and trace["model_variant_id"] == str(
            ascend
        )
        stages = [event["stage"] for event in trace["events"]]
        assert stages.count("route_selected") == 2 and stages.count("fallback") == 1
        assert stages.count("release") == 2 and stages.count("usage") == 1
        assert trace["events"][-1]["detail"] == "failed"


def test_history_bounded_and_detached() -> None:
    history = GatewayTraces()
    other = uuid.uuid4()
    history.begin(other, "/v1/completions", False)
    for _ in range(256):
        latest = history.begin(fixtures.PROJECT_ID, "/v1/completions", True)
    assert not history.recent(other, 1).items
    (snapshot,) = history.recent(fixtures.PROJECT_ID, 1).items
    for _ in range(64):
        latest.mark("dispatch")
    assert len(latest.events) == 48
    assert snapshot.request_id == latest.request_id and len(snapshot.events) == 1


@pytest.mark.parametrize("reject_fence", [True, False])
async def test_release_outcome_and_usage(
    gateway_database: Database, monkeypatch: pytest.MonkeyPatch, reject_fence: bool
) -> None:
    await fixtures._ready_service(gateway_database)

    async def failed_release(*args: object, **kwargs: object) -> bool:
        if reject_fence:
            return False
        raise RuntimeError("release failed")

    monkeypatch.setattr(ServiceRepository, "release_endpoint_request", failed_release)
    async with _gateway(gateway_database, lambda _: httpx.Response(200, json={"choices": []})) as (
        _,
        client,
    ):
        assert (await client.post(CHAT, json={"model": "chat-main"})).status_code == 200
        (trace,) = (await client.get(URL)).json()["items"]
        release, usage = trace["events"][-2:]
        assert release["stage"] == "release"
        assert release["detail"] == ("fence_rejected" if reject_fence else "failed")
        assert usage["stage"] == "usage"
        assert usage["detail"] == ("recorded" if reject_fence else "skipped_release_failed")
        async with gateway_database.session() as session:
            row = await session.scalar(select(ServingRequestUsage))
            assert (row is not None) == reject_fence


def test_gpu_admission_resets_on_fallback_and_never_promotes_fake() -> None:
    from datetime import UTC, datetime

    from repositories.services import EndpointSelection
    from worker.vllm_runtime import VLLMGpuEvidence

    binding = VLLMGpuEvidence(datetime.now(UTC), 2, 2)
    endpoint = EndpointSelection(uuid.uuid4(), uuid.uuid4(), 1, uuid.uuid4(), "http://localhost")
    trace = GatewayTrace(path="/v1/chat/completions", streamed=False)
    trace._lookup = lambda item: binding if item == endpoint else None
    trace.record_binding(endpoint)
    loaded = GatewayTrace.model_validate_json(trace.model_dump_json())
    assert loaded.gpu_admission == binding
    trace.record_binding(replace(endpoint, generation=2))
    assert trace.gpu_admission is None
    trace.runtime = "fake"
    trace.record_binding(endpoint)
    assert trace.gpu_admission is None
    trace.finish()
    assert trace._lookup is None
