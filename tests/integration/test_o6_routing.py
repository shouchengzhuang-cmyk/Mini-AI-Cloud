"""PostgreSQL lock waits must count against a Docker GPU routing lease."""

import asyncio
from datetime import timedelta
from uuid import uuid4

import pytest
from sqlalchemy import select

from core.database import Database
from core.enums import RuntimeType
from models.identity import Project
from models.service import ModelService, ReplicaHealth, ServiceReplica, ServingRuntime
from repositories.clock import database_utcnow
from repositories.gateway_routing import GatewayRoutingRepository
from repositories.quotas import QuotaRepository
from repositories.services import ServiceRepository
from repositories.workers import WorkerRepository
from tests.integration.test_kubernetes_serving_postgresql import _cleanup
from tests.integration.test_o6_lease import _expire_while_blocked

pytestmark = [pytest.mark.integration, pytest.mark.live]


async def test_route_rechecks_lease_after_replica_lock(live_database: Database) -> None:
    db = live_database
    project = uuid4()
    worker_id = f"o6-route-{project.hex}"
    async with db.session() as session, session.begin():
        session.add(Project(id=project, name="O6 routing", slug=worker_id))
        await session.flush()
        await QuotaRepository.initialize(session, project_id=project)
        worker = await WorkerRepository.register(
            session,
            worker_id=worker_id,
            hostname=worker_id,
            concurrency=1,
            cpu_count=2,
            memory_total_mb=4096,
            docker_version="test",
            labels={},
            gpu_count=1,
            gpu_model="test",
            gpu_memory_mb=8192,
        )
        service = await ServiceRepository.create(
            session,
            project_id=project,
            name=worker_id,
            model="test/model",
            runtime=ServingRuntime.VLLM,
            runtime_type=RuntimeType.DOCKER,
            image="test/vllm:local",
            cpu_millicores=100,
            memory_mb=256,
            gpu_count=1,
            gpu_memory_mb=256,
            desired_replicas=1,
        )
        await ServiceRepository.reconcile_locked(session, service)
        (replica,) = await ServiceRepository.list_replicas(session, service.id)
        execution = uuid4()
        assert await ServiceRepository.bind_replica_execution(
            session,
            replica_id=replica.id,
            generation=replica.generation,
            worker_id=worker.id,
            worker_session_id=worker.worker_session_id,
            execution_id=execution,
            lease_expires_at=await database_utcnow(session) + timedelta(minutes=1),
        )
        assert await ServiceRepository.mark_replica_running(
            session,
            replica_id=replica.id,
            generation=replica.generation,
            execution_id=execution,
            endpoint_url="http://gpu.test:8000",
        )
        assert await ServiceRepository.record_replica_health(
            session,
            replica_id=replica.id,
            generation=replica.generation,
            execution_id=execution,
            health=ReplicaHealth.HEALTHY,
        )

    async def route() -> bool:
        async with db.session() as session, session.begin():
            _, selection = await GatewayRoutingRepository.choose_route(
                session, project_id=project, public_model=worker_id
            )
            return selection is not None

    try:
        async with asyncio.TaskGroup() as group:
            async with db.session() as blocker, blocker.begin():
                assert (
                    await blocker.scalar(
                        select(ServiceReplica.id)
                        .where(ServiceReplica.id == replica.id)
                        .with_for_update()
                    )
                    == replica.id
                )
                result = group.create_task(route())
                await _expire_while_blocked(blocker, replica.id)
        assert result.result() is False
        async with db.session() as session:
            assert (
                await session.scalar(
                    select(ServiceReplica.active_requests).where(ServiceReplica.id == replica.id)
                )
                == 0
            )
            assert (
                await session.scalar(
                    select(ModelService.round_robin_cursor).where(ModelService.id == service.id)
                )
                == 0
            )
    finally:
        await _cleanup(db, project_ids=[project], service_ids=[service.id], worker_ids=[worker_id])
