"""A late HTTP health response must not restore routing after GPU loss."""

import httpx
from sqlalchemy import update

from api.services.service_health import ServiceHealthController
from api.services.vllm_replica_runtime import VLLMReplicaRuntimeController
from core.database import Database
from models.service import ReplicaHealth, ServiceReplica
from repositories.services import ServiceRepository
from tests.unit.test_o6_recovery import _DelayedRemoval
from tests.unit.test_vllm_replica_runtime import (
    PROJECT_ID,
    _create_service,
    _gpu,
    _healthy_response,
    _Inventory,
    _replicas,
)
from tests.unit.test_vllm_replica_runtime import (
    vllm_runtime_database as vllm_runtime_database,
)


async def test_late_healthy_probe_cannot_route_replica_during_failed_gpu_cleanup(
    vllm_runtime_database: Database,
) -> None:
    db = vllm_runtime_database
    service = await _create_service(db, gpu_count=2, tensor_parallel_size=2)
    provider = _Inventory((_gpu(), _gpu("GPU-real-2", index=1)))
    runtime = _DelayedRemoval()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_healthy_response)) as client:
        ctl = VLLMReplicaRuntimeController(
            db, runtime, http_client=client, inventory_provider=provider, worker_id="revocation"
        )
        health = ServiceHealthController(db, client, timeout_seconds=2)
        try:
            assert (await ctl.run_once()).ready == 1
            (replica,) = await _replicas(db, service)
            assert replica.execution_id
            async with db.session() as session, session.begin():
                await session.execute(
                    update(ServiceReplica)
                    .where(ServiceReplica.id == replica.id)
                    .values(last_health_at=None)
                )
            (probe,) = await health._claim_probes()
            assert probe.execution_id == replica.execution_id
            # A probe was issued before the loss. Docker still cannot remove the container.
            provider.devices = ()
            assert (await ctl.run_once()).claimed == 0
            assert runtime.handles
            async with db.session() as session, session.begin():
                accepted = await ServiceRepository.record_replica_health(
                    session,
                    replica_id=replica.id,
                    generation=replica.generation,
                    execution_id=replica.execution_id,
                    health=ReplicaHealth.HEALTHY,
                    probe_token=probe.token,
                )
                selected = await ServiceRepository.choose_healthy_endpoint(
                    session, service_id=service, project_id=PROJECT_ID
                )
                assert selected is None
                assert not accepted
                await session.execute(
                    update(ServiceReplica)
                    .where(ServiceReplica.id == replica.id)
                    .values(last_health_at=None)
                )
            # The next regular HTTP health cycle must not resurrect it either.
            await health.run_once()
            async with db.session() as session, session.begin():
                assert (
                    await ServiceRepository.choose_healthy_endpoint(
                        session, service_id=service, project_id=PROJECT_ID
                    )
                    is None
                )
            (after,) = await _replicas(db, service)
            assert after.active_requests == 0
        finally:
            runtime.blocked = False
            await ctl.close()
        assert not runtime.handles
