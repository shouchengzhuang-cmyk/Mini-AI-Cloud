"""Real replica controller with a disposable service database and injected runtime."""

import httpx
from sqlalchemy import select

from api.services.vllm_replica_runtime import VLLMReplicaRuntimeController
from core.database import Database
from models.base import Base
from models.scheduling import GPUDevice
from models.service import ReplicaStatus
from tests.unit.test_vllm_replica_runtime import (
    _create_service,
    _gpu,
    _healthy_response,
    _Inventory,
    _replicas,
    _Runtime,
)
from tests.unit.test_vllm_replica_runtime import (
    vllm_runtime_database as vllm_runtime_database,
)
from worker.vllm_runtime import VLLMContainerHandle, VLLMRuntimeError


class _DelayedRemoval(_Runtime):
    blocked = True

    async def stop(self, handle: VLLMContainerHandle) -> None:
        if self.blocked:
            raise VLLMRuntimeError("injected failure")
        await super().stop(handle)

    async def cleanup(self, handle: VLLMContainerHandle) -> None:
        if self.blocked:
            raise VLLMRuntimeError("injected failure")
        await super().cleanup(handle)


async def test_restart_removal_must_finish_before_new_claims(
    vllm_runtime_database: Database,
) -> None:
    db = vllm_runtime_database
    old_service = await _create_service(db)
    runtime = _DelayedRemoval()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_healthy_response)) as client:

        def new() -> VLLMReplicaRuntimeController:
            return VLLMReplicaRuntimeController(
                db,
                runtime,
                http_client=client,
                inventory_provider=_Inventory((_gpu(),)),
                worker_id="owner",
            )

        old = new()
        assert (await old.run_once()).ready == 1
        await _create_service(db)
        successor = new()
        for _ in range(2):
            assert (await successor.run_once()).claimed == 0
            assert len(runtime.handles) == 1
            assert (await _replicas(db, old_service))[0].status == ReplicaStatus.RUNNING
        runtime.blocked = False
        run = await successor.run_once()
        assert (run.recovered, run.ready) == (1, 1)
        assert (await _replicas(db, old_service))[0].status == ReplicaStatus.LOST
        await successor.close()
        assert not runtime.handles


async def test_hot_removal_and_replacement_inventory(vllm_runtime_database: Database) -> None:
    db = vllm_runtime_database
    # Hot replacement also inspects the batch reservation ledger.
    async with db.engine.begin() as connection:
        await connection.run_sync(Base.metadata.create_all)
    service = await _create_service(db)
    provider = _Inventory((_gpu(),))
    runtime = _Runtime()
    async with httpx.AsyncClient(transport=httpx.MockTransport(_healthy_response)) as client:
        ctl = VLLMReplicaRuntimeController(
            db, runtime, http_client=client, inventory_provider=provider, worker_id="hotplug"
        )
        assert (await ctl.run_once()).ready == 1
        provider.devices = ()
        await _create_service(db)
        run = await ctl.run_once()
        assert run.failed == 1 and run.claimed == 0 and not runtime.handles
        assert (await _replicas(db, service))[0].status == ReplicaStatus.FAILED
        provider.devices = (_gpu("GPU-real-2"),)
        assert (await ctl.run_once()).ready == 1
        async with db.session() as s:
            cards = {d.device_uuid: d.health for d in await s.scalars(select(GPUDevice))}
        assert cards == {"GPU-real-1": "missing", "GPU-real-2": "healthy"}
        await ctl.close()
        assert not runtime.handles
