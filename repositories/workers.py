from __future__ import annotations

import uuid
from datetime import timedelta

from sqlalchemy import and_, or_, select, update
from sqlalchemy.ext.asyncio import AsyncSession

from api.pagination import TextCursorKey
from core.accelerators import kind_for_vendor, vendor_kind_is_compatible
from core.enums import AcceleratorKind, AcceleratorVendor, WorkerStatus
from models.scheduling import GPUDevice, ReservationGPUDevice
from models.service import ModelService, ServiceReplica
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.services import docker_gpu_service


class WorkerRepository:
    @staticmethod
    async def register(
        session: AsyncSession,
        *,
        worker_id: str,
        hostname: str,
        concurrency: int,
        cpu_count: int,
        memory_total_mb: int,
        docker_version: str | None,
        labels: dict[str, str],
        gpu_count: int,
        gpu_model: str | None,
        gpu_memory_mb: int,
        worker_session_id: uuid.UUID | None = None,
        node_name: str | None = None,
        runtime_types: list[str] | None = None,
        taints: list[dict[str, str]] | None = None,
    ) -> Worker:
        worker = await session.get(Worker, worker_id, with_for_update=True, populate_existing=True)
        now = await database_utcnow(session)
        if worker is None:
            session_id = worker_session_id or uuid.uuid4()
            worker = Worker(
                id=worker_id,
                worker_session_id=session_id,
                hostname=hostname,
                node_name=node_name or hostname,
                runtime_types=runtime_types or ["docker"],
                status=WorkerStatus.ONLINE,
                started_at=now,
                last_heartbeat_at=now,
                running_tasks=0,
                concurrency=concurrency,
                reserved_cpu=0.0,
                reserved_memory_mb=0,
                reserved_gpus=0,
                cpu_count=cpu_count,
                cpu_total_millicores=cpu_count * 1000,
                cpu_allocatable_millicores=cpu_count * 1000,
                memory_total_mb=memory_total_mb,
                memory_allocatable_mb=memory_total_mb,
                docker_version=docker_version,
                labels=labels,
                taints=taints or [],
                gpu_count=gpu_count,
                gpu_model=gpu_model,
                gpu_memory_mb=gpu_memory_mb,
                inventory_updated_at=now,
            )
            session.add(worker)
            return worker

        session_id = worker_session_id or uuid.uuid4()
        if worker.worker_session_id != session_id:
            # Replica rows carry a Worker ID but not its session. Fence old GPU
            # leases atomically with takeover, even if both sessions started in
            # the same second. Cleanup remains the controller's responsibility.
            # Match the Gateway's replica lock order within each service. Never
            # lock a service after its replicas or wait for a Worker from a route.
            owned = list(
                await session.scalars(
                    select(ServiceReplica.id)
                    .where(
                        ServiceReplica.worker_id == worker_id,
                        ServiceReplica.service_id.in_(
                            select(ModelService.id).where(docker_gpu_service())
                        ),
                        ServiceReplica.execution_id.is_not(None),
                        ServiceReplica.lease_expires_at > now,
                    )
                    .order_by(
                        ServiceReplica.service_id,
                        ServiceReplica.generation,
                        ServiceReplica.ordinal,
                        ServiceReplica.id,
                    )
                    .with_for_update()
                )
            )
            if owned:
                await session.execute(
                    update(ServiceReplica)
                    .where(ServiceReplica.id.in_(owned))
                    .values(
                        lease_expires_at=now, version=ServiceReplica.version + 1, updated_at=now
                    )
                    .execution_options(synchronize_session="fetch")
                )
        worker.hostname = hostname
        worker.worker_session_id = session_id
        worker.node_name = node_name or hostname
        worker.runtime_types = runtime_types or ["docker"]
        worker.taints = taints or []
        worker.started_at = now
        worker.last_heartbeat_at = now
        worker.concurrency = concurrency
        # Existing execution leases still own their persisted reservations.
        # A process restart that reuses a configured worker ID must not make
        # that capacity available until those executions finish or are
        # recovered by the lease reaper.
        worker.cpu_count = cpu_count
        worker.cpu_total_millicores = cpu_count * 1000
        worker.cpu_allocatable_millicores = cpu_count * 1000
        worker.memory_total_mb = memory_total_mb
        worker.memory_allocatable_mb = memory_total_mb
        worker.docker_version = docker_version
        worker.labels = labels
        worker.gpu_count = gpu_count
        worker.gpu_model = gpu_model
        worker.gpu_memory_mb = gpu_memory_mb
        worker.inventory_generation += 1
        worker.inventory_updated_at = now
        worker.overcommitted = (
            worker.reserved_cpu * 1000 > worker.cpu_allocatable_millicores
            or worker.reserved_memory_mb > worker.memory_allocatable_mb
            or worker.reserved_gpus > worker.gpu_count
        )
        worker.status = WorkerStatus.DRAINING if worker.overcommitted else WorkerStatus.ONLINE
        worker.drain_reason = (
            "inventory capacity is below active reservations" if worker.overcommitted else None
        )
        worker.version += 1
        return worker

    @staticmethod
    async def heartbeat(
        session: AsyncSession,
        worker_id: str,
        running_tasks: int,
        *,
        worker_session_id: uuid.UUID | None = None,
    ) -> Worker | None:
        worker = await session.get(Worker, worker_id, with_for_update=True)
        if worker is None:
            return None
        if worker_session_id is not None and worker.worker_session_id != worker_session_id:
            return None
        if worker.status != WorkerStatus.DRAINING:
            worker.status = WorkerStatus.ONLINE
        worker.last_heartbeat_at = await database_utcnow(session)
        # Claim and terminal transitions own the persisted capacity counters.
        # A heartbeat snapshot can race either transition and must not overwrite
        # their row-locked accounting.
        del running_tasks
        worker.version += 1
        return worker

    @staticmethod
    async def replace_gpu_inventory(
        session: AsyncSession,
        *,
        worker_id: str,
        worker_session_id: uuid.UUID,
        devices: list[dict[str, object]],
    ) -> list[GPUDevice]:
        worker = await session.get(Worker, worker_id, with_for_update=True, populate_existing=True)
        if worker is None or worker.worker_session_id != worker_session_id:
            raise LookupError("worker session is stale")
        existing = {
            device.device_uuid: device
            for device in await session.scalars(
                select(GPUDevice)
                .where(GPUDevice.worker_id == worker_id)
                .with_for_update()
                .execution_options(populate_existing=True)
            )
        }
        now = await database_utcnow(session)
        target_indices: dict[str, int] = {}
        slots: dict[tuple[str, int], str] = {}
        arrivals: list[GPUDevice] = []
        result: list[GPUDevice] = []
        for item in devices:
            device_uuid = item.get("uuid")
            if (
                not isinstance(device_uuid, str)
                or not device_uuid.strip()
                or device_uuid in target_indices
            ):
                raise ValueError("accelerator UUID must be a non-blank unique string")
            device_index = _inventory_integer(item.get("index"), "index", minimum=0)
            memory_total_mb = _inventory_integer(
                item.get("memory_total_mb"), "memory_total_mb", minimum=1
            )
            memory_free_mb = _inventory_integer(
                item.get("memory_free_mb"), "memory_free_mb", minimum=0
            )
            if memory_free_mb > memory_total_mb:
                raise ValueError("accelerator memory_free_mb must not exceed memory_total_mb")
            raw_vendor = str(item.get("vendor", AcceleratorVendor.NVIDIA.value))
            if raw_vendor == "fake" and bool(item.get("fake", False)):
                raw_vendor = AcceleratorVendor.NVIDIA.value
            try:
                vendor = AcceleratorVendor(raw_vendor)
            except ValueError as exc:
                raise ValueError(f"unsupported accelerator vendor: {raw_vendor}") from exc
            raw_kind = str(item.get("accelerator_kind", kind_for_vendor(vendor).value))
            try:
                accelerator_kind = AcceleratorKind(raw_kind)
            except ValueError as exc:
                raise ValueError(f"unsupported accelerator kind: {raw_kind}") from exc
            if not vendor_kind_is_compatible(vendor, accelerator_kind):
                raise ValueError(
                    f"accelerator vendor {vendor.value} is incompatible with kind "
                    f"{accelerator_kind.value}"
                )
            runtime_profile_ids = _inventory_names(
                item.get("runtime_profile_ids", []), "runtime_profile_ids"
            )
            capabilities = _inventory_names(
                item.get("capabilities", item.get("capabilities_json", [])), "capabilities"
            )
            slot = (vendor.value, device_index)
            if slot in slots:
                raise ValueError("accelerator indices must be unique within each vendor")
            slots[slot] = device_uuid
            target_indices[device_uuid] = device_index
            device = existing.get(device_uuid)
            if device is None:
                device = GPUDevice(worker_id=worker_id, device_uuid=device_uuid)
                arrivals.append(device)
            elif device.vendor != vendor.value or device.fake != bool(item.get("fake", False)):
                raise ValueError("accelerator UUID cannot change vendor or inventory source")
            elif device.health in {"missing", "quarantined"}:
                arrivals.append(device)
            device.vendor = vendor.value
            device.accelerator_kind = accelerator_kind.value
            device.model = str(item["model"])
            device.memory_total_mb = memory_total_mb
            device.memory_free_mb = memory_free_mb
            capability = item.get("compute_capability")
            device.compute_capability = str(capability) if capability is not None else None
            compute_arch = item.get("compute_arch", capability)
            device.compute_arch = str(compute_arch) if compute_arch is not None else None
            device.runtime_profile_ids = runtime_profile_ids
            device.capabilities_json = capabilities
            resource_name = item.get("kubernetes_resource_name")
            device.kubernetes_resource_name = (
                str(resource_name).strip() if resource_name is not None else None
            )
            if device.kubernetes_resource_name == "":
                raise ValueError("accelerator kubernetes_resource_name must not be blank")
            node_name = item.get("kubernetes_node_name")
            device.kubernetes_node_name = str(node_name).strip() if node_name is not None else None
            if device.kubernetes_node_name == "":
                raise ValueError("accelerator kubernetes_node_name must not be blank")
            device.health = str(item.get("health", "healthy"))
            device.fake = bool(item.get("fake", False))
            device.inventory_generation = worker.inventory_generation
            device.last_seen_at = now
            result.append(device)
        # Keep the original row and every historical binding. A new UUID cannot
        # inherit a lease from a missing device, even at the same physical slot.
        missing = {device.id for key, device in existing.items() if key not in target_indices}
        if missing and arrivals:
            blocked_vendors = set(
                await session.scalars(
                    select(GPUDevice.vendor)
                    .join(ReservationGPUDevice, ReservationGPUDevice.gpu_device_id == GPUDevice.id)
                    .where(GPUDevice.id.in_(missing), ReservationGPUDevice.released_at.is_(None))
                )
            )
            for device in arrivals:
                if device.vendor in blocked_vendors:
                    device.health = "quarantined"

        # The (Worker, vendor, index) constraint is immediate. Vacate displaced
        # slots before assigning indices, including when two live UUIDs swap.
        # Only missing rows may keep a negative index after commit.
        parking = min((d.device_index for d in existing.values()), default=0)
        displaced = False
        for key, device in existing.items():
            if key not in target_indices:
                device.health = "missing"
            occupant = slots.get((device.vendor, device.device_index))
            if occupant is not None and occupant != key:
                parking = min(0, parking) - 1
                device.device_index = parking
                displaced = True
        if displaced:
            await session.flush()
        for device in result:
            device.device_index = target_indices[device.device_uuid]
        session.add_all(result)
        worker.gpu_count = len(result)
        worker.gpu_model = ",".join(sorted({device.model for device in result})) or None
        worker.gpu_memory_mb = sum(device.memory_total_mb for device in result)
        worker.inventory_updated_at = now
        worker.version += 1
        await session.flush()
        return result

    @staticmethod
    async def drain(session: AsyncSession, worker_id: str, *, reason: str) -> Worker | None:
        worker = await session.get(Worker, worker_id, with_for_update=True)
        if worker is None:
            return None
        worker.status = WorkerStatus.DRAINING
        worker.drain_reason = reason
        worker.version += 1
        return worker

    @staticmethod
    async def set_status(
        session: AsyncSession,
        worker_id: str,
        status: WorkerStatus,
        *,
        worker_session_id: uuid.UUID | None = None,
    ) -> Worker | None:
        worker = await session.get(Worker, worker_id, with_for_update=True)
        if worker is None:
            return None
        if worker_session_id is not None and worker.worker_session_id != worker_session_id:
            return None
        worker.status = status
        worker.last_heartbeat_at = await database_utcnow(session)
        worker.version += 1
        return worker

    @staticmethod
    async def get(session: AsyncSession, worker_id: str) -> Worker | None:
        return await session.get(Worker, worker_id)

    @staticmethod
    async def list_workers(
        session: AsyncSession,
        *,
        limit: int,
        offset: int,
        after: TextCursorKey | None = None,
    ) -> list[Worker]:
        query = select(Worker)
        if after is not None:
            query = query.where(
                or_(
                    Worker.started_at < after.created_at,
                    and_(
                        Worker.started_at == after.created_at,
                        Worker.id < after.item_id,
                    ),
                )
            )
        result = await session.scalars(
            query.order_by(Worker.started_at.desc(), Worker.id.desc()).limit(limit).offset(offset)
        )
        return list(result)

    @staticmethod
    async def mark_stale_offline(
        session: AsyncSession,
        *,
        offline_timeout_seconds: float,
        limit: int | None = None,
    ) -> list[str]:
        if limit is not None and limit < 1:
            raise ValueError("limit must be at least one")
        cutoff = await database_utcnow(session) - timedelta(seconds=offline_timeout_seconds)
        query = (
            select(Worker)
            .where(
                Worker.status == WorkerStatus.ONLINE,
                Worker.last_heartbeat_at < cutoff,
            )
            .order_by(Worker.last_heartbeat_at, Worker.id)
        )
        if limit is not None:
            query = query.limit(limit)
        workers = list(await session.scalars(query.with_for_update(skip_locked=True)))
        for worker in workers:
            worker.status = WorkerStatus.OFFLINE
            # Heartbeat expiry prevents new claims, but it does not revoke
            # task leases. The lease recovery or terminal transition owns the
            # corresponding capacity release under the same worker row lock.
            worker.version += 1
        return [worker.id for worker in workers]


def _inventory_integer(value: object, field: str, *, minimum: int) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ValueError(f"accelerator {field} must be an integer")
    if value < minimum:
        raise ValueError(f"accelerator {field} must be at least {minimum}")
    return value


def _inventory_names(value: object, field: str) -> list[str]:
    if not isinstance(value, (list, tuple)):
        raise ValueError(f"accelerator {field} must be a list")
    names: list[str] = []
    for item in value:
        if not isinstance(item, str) or not item.strip():
            raise ValueError(f"accelerator {field} entries must be non-blank strings")
        names.append(item.strip())
    if len(names) != len(set(names)):
        raise ValueError(f"accelerator {field} entries must be unique")
    return names
