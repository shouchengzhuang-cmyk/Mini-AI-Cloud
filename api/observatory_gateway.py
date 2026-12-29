"""Bounded, project-scoped observations of the in-process Mini inference gateway."""

import time
import uuid
from collections import deque
from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import Depends, FastAPI, Query, Response
from pydantic import Field, PrivateAttr

from api.dependencies import get_principal
from api.errors import APIError
from api.schemas.common import ResponseModel
from core.enums import ErrorCode
from core.rbac import Permission, Principal, PrincipalKind, has_permission

TRACE_HEADER = "x-observatory-request-id"
_TRACE_CODES = frozenset(
    {
        ErrorCode.NO_HEALTHY_REPLICA.value,
        ErrorCode.UPSTREAM_CONNECT_TIMEOUT.value,
        ErrorCode.INFERENCE_REQUEST_TIMEOUT.value,
        ErrorCode.UPSTREAM_DISCONNECTED.value,
        "GATEWAY_MODEL_NAME_CONFLICT",
        "MODEL_NOT_FOUND",
        "UNSAFE_REPLICA_ENDPOINT",
        "CLIENT_DISCONNECTED",
        "INTERNAL_SERVER_ERROR",
        "UPSTREAM_REDIRECT_REJECTED",
        "UPSTREAM_HTTP_ERROR",
        "UPSTREAM_RESPONSE_TOO_LARGE",
    }
)
type Stage = Literal[
    "authenticated",
    "route_selected",
    "replica_acquired",
    "dispatch",
    "headers",
    "first_chunk",
    "first_token",
    "stream_end",
    "client_disconnect",
    "error",
    "response",
    "fallback",
    "release",
    "usage",
]


def trace_code(code: str | None) -> str | None:
    if code is None:
        return None
    return code if code in _TRACE_CODES else "OTHER_ERROR"


class GatewayEvent(ResponseModel):
    stage: Stage
    elapsed_ms: float
    detail: str | None = None


class GatewayTrace(ResponseModel):
    """A server-generated UUID connects this trace to the existing usage record."""

    request_id: uuid.UUID = Field(default_factory=uuid.uuid4)
    started_at: datetime = Field(default_factory=lambda: datetime.now(UTC))
    path: Literal["/v1/chat/completions", "/v1/completions"]
    streamed: bool
    status_code: int | None = None
    outcome: str = "pending"
    error_code: str | None = None
    duration_ms: float | None = None
    first_chunk_ms: float | None = None
    first_token_ms: float | None = None
    service_id: uuid.UUID | None = None
    replica_id: uuid.UUID | None = None
    logical_model_id: uuid.UUID | None = None
    model_variant_id: uuid.UUID | None = None
    vendor: str | None = None
    total_tokens: int | None = None
    events: list[GatewayEvent] = Field(default_factory=list)
    _clock: float = PrivateAttr(default_factory=time.monotonic)

    def elapsed(self) -> float:
        return round((time.monotonic() - self._clock) * 1000, 3)

    def mark(self, stage: Stage, detail: str | None = None, *, at: float | None = None) -> None:
        if len(self.events) < 48:
            self.events.append(
                GatewayEvent(
                    stage=stage, elapsed_ms=self.elapsed() if at is None else at, detail=detail
                )
            )

    def chunk(self) -> None:
        if self.first_chunk_ms is None:
            self.first_chunk_ms = self.elapsed()
            self.mark("first_chunk", at=self.first_chunk_ms)

    def observe_delta(self, payload: object) -> None:
        """Timestamp the first complete SSE event with text without copying its content."""
        if self.first_token_ms is not None or not isinstance(payload, dict):
            return
        choices = payload.get("choices")
        if not isinstance(choices, list):
            return
        for choice in choices:
            if not isinstance(choice, dict):
                continue
            delta = choice.get("delta")
            value = delta.get("content") if isinstance(delta, dict) else choice.get("text")
            if isinstance(value, str) and value:
                self.first_token_ms = self.elapsed()
                self.mark("first_token", at=self.first_token_ms)
                return

    def terminate(self, outcome: str, code: str | None, *, streaming: bool) -> None:
        if self.outcome != "pending":
            return
        self.outcome = outcome
        self.error_code = trace_code(code)
        if outcome == "client_disconnect":
            self.mark("client_disconnect", self.error_code)
        elif self.error_code:
            self.mark("error", self.error_code)
        else:
            self.mark("stream_end" if streaming else "response")


class TracePage(ResponseModel):
    items: list[GatewayTrace]


class GatewayTraces:
    """All mutations are synchronous on the ASGI loop; readers see detached snapshots."""

    def __init__(self) -> None:
        self._entries: deque[tuple[uuid.UUID, GatewayTrace]] = deque(maxlen=256)

    def begin(
        self,
        project_id: uuid.UUID,
        path: Literal["/v1/chat/completions", "/v1/completions"],
        streamed: bool,
    ) -> GatewayTrace:
        trace = GatewayTrace(path=path, streamed=streamed)
        trace.mark("authenticated")
        self._entries.appendleft((project_id, trace))
        return trace

    def recent(self, project_id: uuid.UUID, limit: int) -> TracePage:
        items = []
        for owner, trace in self._entries:
            if owner == project_id:
                items.append(trace.model_copy(deep=True))
                if len(items) == limit:
                    break
        return TracePage(items=items)


def install_gateway_traces(app: FastAPI) -> None:
    traces = GatewayTraces()
    app.state.gateway_traces = traces

    @app.get("/api/v1/observatory/gateway/traces", tags=["observatory"])
    async def list_traces(
        response: Response,
        principal: Annotated[Principal, Depends(get_principal)],
        limit: Annotated[int, Query(ge=1, le=100)] = 50,
    ) -> TracePage:
        if (
            principal.kind != PrincipalKind.API_KEY
            or principal.project_id is None
            or not has_permission(principal, Permission.MODEL_READ)
            or not has_permission(principal, Permission.USAGE_READ)
        ):
            raise APIError(403, "PERMISSION_DENIED", "Project model and usage access required")
        response.headers["Cache-Control"] = "private, no-store"
        return traces.recent(principal.project_id, limit)
