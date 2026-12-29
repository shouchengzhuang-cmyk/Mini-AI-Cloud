import asyncio
from collections.abc import Awaitable, Callable
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, Request
from fastapi.responses import Response, StreamingResponse
from starlette.types import Send

from api.dependencies import get_principal
from api.errors import APIError
from api.observatory_gateway import TRACE_HEADER, GatewayTraces
from api.schemas.gateway import OpenAIModelList, OpenAIProxyRequest
from api.services.gateway import GatewayForwardResult, GatewayService, _await_cancel_safe
from core.rbac import Permission, Principal, PrincipalKind, require_permission

router = APIRouter(tags=["openai-gateway"])


class _GatewayStreamingResponse(StreamingResponse):
    """Close the upstream iterator even when downstream ``send`` is cancelled."""

    gateway_cleanup: Callable[[], Awaitable[None]] | None = None

    async def stream_response(self, send: Send) -> None:
        try:
            await super().stream_response(send)
        finally:

            async def cleanup() -> None:
                try:
                    close = getattr(self.body_iterator, "aclose", None)
                    if close is not None:
                        await close()
                finally:
                    if self.gateway_cleanup is not None:
                        await self.gateway_cleanup()

            await _await_cancel_safe(cleanup())


def get_gateway_service(request: Request) -> GatewayService:
    gateway = getattr(request.app.state, "gateway_service", None)
    if not isinstance(gateway, GatewayService):
        raise RuntimeError("gateway service is not configured")
    return gateway


async def require_gateway_principal(
    principal: Annotated[Principal, Depends(get_principal)],
) -> Principal:
    if principal.kind != PrincipalKind.API_KEY:
        raise APIError(
            401,
            "API_KEY_REQUIRED",
            "The OpenAI-compatible gateway requires API key authentication",
            headers={"WWW-Authenticate": "Bearer"},
        )
    try:
        require_permission(principal, Permission.MODEL_READ)
    except PermissionError as exc:
        raise APIError(403, "PERMISSION_DENIED", str(exc)) from exc
    return principal


@router.get("/v1/models", response_model=OpenAIModelList)
async def list_gateway_models(
    gateway: Annotated[GatewayService, Depends(get_gateway_service)],
    principal: Annotated[Principal, Depends(require_gateway_principal)],
) -> OpenAIModelList:
    assert principal.project_id is not None
    return await gateway.list_models(project_id=principal.project_id)


@router.post("/v1/chat/completions")
async def proxy_chat_completions(
    payload: OpenAIProxyRequest,
    request: Request,
    gateway: Annotated[GatewayService, Depends(get_gateway_service)],
    principal: Annotated[Principal, Depends(require_gateway_principal)],
) -> Response:
    return await _proxy(
        gateway=gateway,
        principal=principal,
        request=request,
        payload=payload,
        path="/v1/chat/completions",
    )


@router.post("/v1/completions")
async def proxy_completions(
    payload: OpenAIProxyRequest,
    request: Request,
    gateway: Annotated[GatewayService, Depends(get_gateway_service)],
    principal: Annotated[Principal, Depends(require_gateway_principal)],
) -> Response:
    return await _proxy(
        gateway=gateway,
        principal=principal,
        request=request,
        payload=payload,
        path="/v1/completions",
    )


async def _proxy(
    *,
    gateway: GatewayService,
    principal: Principal,
    request: Request,
    payload: OpenAIProxyRequest,
    path: Literal["/v1/chat/completions", "/v1/completions"],
) -> Response:
    assert principal.project_id is not None
    recorder: GatewayTraces | None = getattr(request.app.state, "gateway_traces", None)
    runtime: Literal["fake", "real_cpu", "unknown"] = "unknown"
    if getattr(request.app.state, "observatory_cpu_model", None) == payload.model:
        runtime = "real_cpu"
    elif getattr(request.app.state, "demo_lease_checks", None) is not None:
        runtime = "fake"
    trace = (
        recorder.begin(principal.project_id, path, payload.stream, runtime) if recorder else None
    )
    controller = getattr(request.app.state, "vllm_replica_runtime", None)
    if trace is not None and controller is not None:
        project_id = principal.project_id
        trace._lookup = lambda endpoint: controller.gpu_evidence(
            project_id=project_id,
            replica_id=endpoint.replica_id,
            generation=endpoint.generation,
            execution_id=endpoint.execution_id,
        )
    try:
        result = await gateway.forward(
            project_id=principal.project_id,
            public_model=payload.model,
            path=path,
            payload=payload.model_dump(mode="json"),
            request_headers=request.headers,
            stream_requested=payload.stream,
            client_disconnected=request.is_disconnected,
            trace=trace,
        )
    except APIError as exc:
        if trace:
            trace.status_code = exc.status_code
            trace.terminate("route_error", exc.code, streaming=False)
            trace.finish()
            exc.headers[TRACE_HEADER] = str(trace.request_id)
        raise
    except asyncio.CancelledError:
        if trace:
            trace.status_code = 499
            trace.terminate("client_disconnect", "CLIENT_DISCONNECTED", streaming=False)
            trace.finish()
        raise
    except Exception:
        if trace:
            trace.status_code = 500
            trace.terminate("internal_error", "INTERNAL_SERVER_ERROR", streaming=False)
            trace.finish()
        raise
    response = _gateway_response(result)
    if trace:
        trace.status_code = result.status_code
        if trace.duration_ms is not None:
            trace.finish()
        response.headers[TRACE_HEADER] = str(trace.request_id)
    return response


def _gateway_response(result: GatewayForwardResult) -> Response:
    if result.stream is not None:
        response = _GatewayStreamingResponse(
            result.stream,
            status_code=result.status_code,
            headers=result.headers,
        )
        response.gateway_cleanup = result.cleanup
        return response
    return Response(
        content=result.body or b"",
        status_code=result.status_code,
        headers=result.headers,
    )
