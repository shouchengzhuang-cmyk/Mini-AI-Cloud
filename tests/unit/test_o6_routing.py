"""Exercise the project catalog and the final Gateway request reservation."""

from datetime import UTC, datetime, timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import httpx
import pytest
from sqlalchemy import select, update

from api.errors import APIError
from api.services.gateway import GatewayMetrics, GatewayService
from core.database import Database
from core.enums import RuntimeType, WorkerStatus
from models.service import ModelService, ServiceReplica, ServingRuntime
from models.usage import ServingRequestUsage
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.gateway_routing import GatewayRoutingRepository
from repositories.services import ServiceRepository
from repositories.workers import WorkerRepository
from tests.unit.test_gateway import PROJECT_ID, _false, _ready_service
from tests.unit.test_gateway import gateway_database as gateway_database


async def _service(
    db: Database,
    *,
    runtime: ServingRuntime = ServingRuntime.VLLM,
    kind: RuntimeType = RuntimeType.DOCKER,
    count: int = 1,
) -> UUID:
    service_id, _ = await _ready_service(db)
    async with db.session() as session, session.begin():
        await session.execute(
            update(ModelService)
            .where(ModelService.id == service_id)
            .values(gpu_count=count, runtime=runtime, runtime_type=kind)
        )
        await session.execute(update(ServiceReplica).values(runtime=runtime))
    return service_id


@pytest.mark.parametrize("fault", ["expired", "missing", "offline"])
async def test_gpu_lease_required_before_dispatch(gateway_database: Database, fault: str) -> None:
    db = gateway_database
    service_id = await _service(db)
    async with db.session() as session, session.begin():
        if fault == "offline":
            await session.execute(update(Worker).values(status=WorkerStatus.OFFLINE))
        else:
            expiry = None if fault == "missing" else datetime.now(UTC) - timedelta(seconds=3)
            await session.execute(update(ServiceReplica).values(lease_expires_at=expiry))
        assert not await GatewayRoutingRepository.list_available_models(
            session, project_id=PROJECT_ID
        )

    async def unreachable(request: httpx.Request) -> httpx.Response:
        pytest.fail("Gateway contacted a fenced GPU endpoint")

    async with httpx.AsyncClient(transport=httpx.MockTransport(unreachable)) as client:
        gateway = GatewayService(
            db, client, GatewayMetrics(), request_timeout=2, endpoint_host_allowlist="*.test"
        )
        with pytest.raises(APIError) as error:
            await gateway.forward(
                project_id=PROJECT_ID,
                public_model="chat-main",
                path="/v1/completions",
                payload={"model": "chat-main", "prompt": "hello"},
                request_headers={},
                stream_requested=False,
                client_disconnected=_false,
            )
    assert error.value.status_code == 503 and error.value.code == "NO_HEALTHY_REPLICA"
    async with db.session() as session:
        usage = (await session.scalars(select(ServingRequestUsage))).one()
        assert usage.replica_id is None and usage.outcome == "no_healthy_replica"
        service = await session.get(ModelService, service_id)
        assert service and service.round_robin_cursor == 0
        assert not any(await session.scalars(select(ServiceReplica.active_requests)))


@pytest.mark.parametrize("prior_age", [0, 30])
async def test_takeover_fences_only_the_previous_worker_session(
    gateway_database: Database, prior_age: int, monkeypatch: pytest.MonkeyPatch
) -> None:
    db = gateway_database
    service_id = await _service(db)
    async with db.session() as session, session.begin():
        worker = await session.get(Worker, "worker-a")
        assert worker
        old = worker.worker_session_id
        now = await database_utcnow(session)
        monkeypatch.setattr("repositories.workers.database_utcnow", AsyncMock(return_value=now))
        replica = (
            await session.scalars(
                select(ServiceReplica).where(ServiceReplica.worker_id == worker.id)
            )
        ).one()
        assert replica.execution_id
        original = replica.lease_expires_at
        for worker_session in (old, uuid4()):
            await WorkerRepository.register(
                session,
                worker_id=worker.id,
                hostname="test",
                concurrency=2,
                cpu_count=2,
                memory_total_mb=4096,
                docker_version="test",
                labels={},
                gpu_count=1,
                gpu_model="test",
                gpu_memory_mb=8192,
                worker_session_id=worker_session,
            )
            if worker_session == old:
                assert original == replica.lease_expires_at
                worker.started_at = now - timedelta(seconds=prior_age)
        assert not await ServiceRepository.renew_replica_lease(
            session,
            replica_id=replica.id,
            worker_id=worker.id,
            worker_session_id=old,
            generation=replica.generation,
            execution_id=replica.execution_id,
            lease_expires_at=datetime.now(UTC) + timedelta(minutes=2),
        )
        await WorkerRepository.drain(session, "worker-b", reason="dedicated vLLM")
    async with db.session() as session, session.begin():
        assert await GatewayRoutingRepository.list_available_models(session, project_id=PROJECT_ID)
        _, route = await GatewayRoutingRepository.choose_route(
            session, project_id=PROJECT_ID, public_model="chat-main"
        )
        assert route and route.service_id == service_id
        assert route.selection.endpoint_url == "http://worker-b.test:8000"
        assert (
            await session.scalar(
                select(ServiceReplica.active_requests).where(ServiceReplica.worker_id == "worker-a")
            )
            == 0
        )


@pytest.mark.parametrize(
    ("runtime", "kind", "count"),
    [
        (ServingRuntime.VLLM, RuntimeType.DOCKER, 0),
        (ServingRuntime.FAKE, RuntimeType.FAKE, 1),
        (ServingRuntime.VLLM, RuntimeType.KUBERNETES, 1),
    ],
)
async def test_non_docker_gpu_paths_keep_nullable_lease_contract(
    gateway_database: Database, runtime: ServingRuntime, kind: RuntimeType, count: int
) -> None:
    db = gateway_database
    await _service(db, runtime=runtime, kind=kind, count=count)
    async with db.session() as session, session.begin():
        await session.execute(update(ServiceReplica).values(lease_expires_at=None))
    async with db.session() as session, session.begin():
        assert await GatewayRoutingRepository.list_available_models(session, project_id=PROJECT_ID)
        _, route = await GatewayRoutingRepository.choose_route(
            session, project_id=PROJECT_ID, public_model="chat-main"
        )
        assert route
