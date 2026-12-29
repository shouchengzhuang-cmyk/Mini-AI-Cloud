"""PostgreSQL row-lock regression for Docker GPU admission and renewal."""

import asyncio
import uuid

import httpx
import pytest
from sqlalchemy import func, select, text, update
from sqlalchemy.ext.asyncio import AsyncSession

from api.services.vllm_replica_runtime import VLLMReplicaRuntimeController
from core.database import Database
from core.enums import RuntimeType
from models.identity import Project
from models.service import ModelService, ReplicaStatus, ServiceReplica, ServingRuntime
from repositories.quotas import QuotaRepository
from repositories.services import ServiceRepository
from tests.integration.test_kubernetes_serving_postgresql import _cleanup
from tests.unit.test_vllm_gpu_evidence import A, B, _ProbedContainer, _ProbedContainers
from tests.unit.test_vllm_replica_runtime import _gpu, _Inventory, _replicas
from tests.unit.test_vllm_runtime import _DockerClient
from worker.vllm_runtime import DockerVLLMRuntimeAdapter

pytestmark = [pytest.mark.integration, pytest.mark.live]


async def _expire_while_blocked(blocker: AsyncSession, replica_id: uuid.UUID) -> None:
    # Do not infer a lock wait from elapsed time. The competing transaction must
    # have begun before the old lease's new deadline, and exit the wait after it.
    waiting = text(
        "SELECT EXISTS (SELECT FROM pg_locks WHERE NOT granted "
        "AND pg_backend_pid() = ANY(pg_blocking_pids(pid)))"
    )
    async with asyncio.timeout(10):
        while not await blocker.scalar(waiting):
            await blocker.execute(text("SELECT pg_sleep(0.01)"))
    await blocker.execute(
        update(ServiceReplica)
        .where(ServiceReplica.id == replica_id)
        .values(lease_expires_at=func.clock_timestamp())
    )


@pytest.mark.parametrize("phase", ["publish", "renew"])
async def test_blocked_execution_cannot_outlive_lease(
    live_database: Database, monkeypatch: pytest.MonkeyPatch, phase: str
) -> None:
    db = live_database
    project_id = uuid.uuid4()
    worker_id = f"o6-lock-{project_id.hex}"
    docker = _DockerClient()
    docker.containers = _ProbedContainers("none")
    runtime = DockerVLLMRuntimeAdapter(
        cluster_id="o6", endpoint_host="127.0.0.1", stop_timeout=7, client=docker
    )
    # GPU and HTTP are deterministic substitutes. PostgreSQL locks and clocks are real.
    responses = iter([503, 200] if phase == "publish" else [200])
    transport = httpx.MockTransport(lambda _: httpx.Response(next(responses)))
    async with httpx.AsyncClient(transport=transport) as client:
        controller = VLLMReplicaRuntimeController(
            db,
            runtime,
            worker_id=worker_id,
            http_client=client,
            inventory_provider=_Inventory((_gpu(A), _gpu(B, index=1))),
        )
        original = controller.claim_candidates_query
        monkeypatch.setattr(
            controller,
            "claim_candidates_query",
            lambda limit: original(limit).where(ModelService.project_id == project_id),
        )
        async with db.session() as session, session.begin():
            session.add(Project(id=project_id, name="O6 lease", slug=worker_id))
            await session.flush()
            await QuotaRepository.initialize(session, project_id=project_id)
            service = await ServiceRepository.create(
                session,
                project_id=project_id,
                name=worker_id,
                model="test/model",
                runtime=ServingRuntime.VLLM,
                runtime_type=RuntimeType.DOCKER,
                image="test/vllm:local",
                cpu_millicores=100,
                memory_mb=256,
                gpu_count=2,
                gpu_memory_mb=256,
                tensor_parallel_size=2,
                desired_replicas=1,
            )
            await ServiceRepository.reconcile_locked(session, service)
            service_id = service.id
        try:
            started = await controller.run_once()
            assert started.launched == 1 and started.ready == int(phase == "renew")
            (replica,) = await _replicas(db, service_id)
            assert replica.execution_id is not None
            async with asyncio.TaskGroup() as tasks:
                async with db.session() as blocker, blocker.begin():
                    assert (
                        await blocker.scalar(
                            select(ServiceReplica.id)
                            .where(
                                ServiceReplica.id == replica.id,
                                ServiceReplica.lease_expires_at > func.clock_timestamp(),
                            )
                            .with_for_update()
                        )
                        == replica.id
                    )
                    if phase == "publish":
                        publish = tasks.create_task(controller._advance_starting_replicas())
                    else:
                        renew = tasks.create_task(controller._renew_active_leases())
                    await _expire_while_blocked(blocker, replica.id)
            if phase == "publish":
                assert publish.result() == (0, 0, 1)
            else:
                assert renew.result() == 1
            (finished,) = await _replicas(db, service_id)
            assert finished.status == ReplicaStatus.LOST
            assert finished.ready_at == replica.ready_at
            assert finished.lease_expires_at is None and finished.endpoint_url is None
            assert (
                controller.gpu_evidence(
                    project_id=project_id,
                    replica_id=replica.id,
                    generation=replica.generation,
                    execution_id=replica.execution_id,
                )
                is None
            )
            container = docker.containers.container
            assert isinstance(container, _ProbedContainer) and container.removed
        finally:
            await controller.close()
            await _cleanup(
                db,
                project_ids=[project_id],
                service_ids=[service_id],
                worker_ids=[worker_id],
            )
