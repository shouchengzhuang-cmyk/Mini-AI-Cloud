"""O6.4: real controller transactions with an injected Docker client and HTTP transport."""

import subprocess
import sys
import time
import uuid
from dataclasses import replace
from datetime import UTC, datetime
from typing import Any

import httpx
import pytest
from docker.errors import DockerException
from sqlalchemy import update
from sqlalchemy.ext.asyncio import AsyncSession

from api.services.vllm_replica_runtime import VLLMReplicaRuntimeController
from core.database import Database
from core.enums import AcceleratorKind, AcceleratorVendor
from models.service import ReplicaHealth, ReplicaStatus, ServiceReplica
from tests.unit.test_vllm_replica_runtime import (
    PROJECT_ID,
    _create_service,
    _gpu,
    _Inventory,
    _replicas,
)
from tests.unit.test_vllm_replica_runtime import (
    vllm_runtime_database as vllm_runtime_database,
)
from tests.unit.test_vllm_runtime import _Container, _Containers, _DockerClient
from worker.vllm_runtime import (
    _CUDA_PROBE,
    DockerVLLMRuntimeAdapter,
    VLLMGpuVerificationError,
    nvidia_uuid_set,
)

A = "GPU-aaaaaaaa-1111-2222-3333-444444444444"
B = "GPU-bbbbbbbb-1111-2222-3333-444444444444"
OTHER = "GPU-cccccccc-1111-2222-3333-444444444444"


def test_isolated_cuda_probe_decodes_driver_bytes() -> None:
    # Execute the actual in-image Python snippet, replacing only hardware APIs.
    setup = """
import ctypes as c, signal, subprocess, uuid
from types import SimpleNamespace

class Driver:
    def cuInit(self, flags):
        return 0
    def cuDeviceGetCount(self, n):
        n._obj.value = 1
        return 0
    def cuDeviceGet(self, dev, index):
        dev._obj.value = index
        return 0
    def cuDeviceGetUuid_v2(self, buf, dev):
        assert dev.value == 0
        buf._obj[:] = uuid.UUID("aaaaaaaa-1111-2222-3333-444444444444").bytes
        return 0

def smi(command, *, timeout, check):
    assert command == ["nvidia-smi", "--query-compute-apps=gpu_uuid,pid,used_gpu_memory",
                       "--format=csv,noheader,nounits"]
    assert 0 < timeout <= 2
    print("GPU-aaaaaaaa-1111-2222-3333-444444444444, 41, 128")
    return SimpleNamespace(returncode=0)

signal.alarm = lambda _: None
c.CDLL = lambda _: Driver()
subprocess.run = smi
"""
    probe = subprocess.run(
        [sys.executable, "-I", "-c", setup + _CUDA_PROBE],
        capture_output=True,
        text=True,
        timeout=10,
        check=True,
    )
    assert probe.stdout.splitlines() == [f"CUDA:{A}", f"{A}, 41, 128"]


class _ProbedContainer(_Container):
    def __init__(self, labels: dict[str, str], fault: str) -> None:
        super().__init__(labels)
        self.fault = fault
        self.calls = 0
        self.removals = 0

    def stop(self, *, timeout: int) -> None:
        if self.fault == "stop_error":
            raise DockerException("private diagnostic")
        super().stop(timeout=timeout)

    def remove(self, *, force: bool, v: bool) -> None:
        self.removals += 1
        if self.fault == "cleanup_error" and self.removals == 1:
            raise DockerException("private diagnostic")
        super().remove(force=force, v=v)

    def start(self) -> None:
        super().start()
        self.attrs["State"]["StartedAt"] = "2026-01-01T00:00:00Z"

    def top(self, *, ps_args: str) -> dict[str, list[list[str]]]:
        assert ps_args == "-eo pid,args"
        second = "99" if self.fault == "process_changed" and self.calls else "42"
        return {
            "Processes": [
                ["41", "/usr/bin/python3 -m vllm.entrypoints.openai.api_server"],
                [second, "VLLM::Worker_TP1"],
                ["43", "python3 unrelated.py"],
            ]
        }

    def exec_run(self, cmd: list[str], *, stderr: bool) -> tuple[int, bytes]:
        self.calls += 1
        assert cmd[:3] == ["python3", "-I", "-c"] and not stderr
        assert "cuDeviceGetUuid_v2" in cmd[3] and "query-compute-apps=" in cmd[3]
        assert A not in cmd[3] and B not in cmd[3]
        if self.fault == "driver":
            return 11, b"private diagnostic"
        if self.fault == "no_gpu":
            return 12, b""
        if self.fault == "smi":
            return 13, b"private diagnostic"
        if self.fault == "timeout":
            time.sleep(0.06)
        if self.fault == "restart":
            self.attrs["State"]["StartedAt"] = "2026-01-01T00:00:01Z"
        if self.fault == "replaced_label":
            self.labels["mini-ai-cloud.execution-id"] = str(uuid.uuid4())
        if self.fault == "unavailable":
            raise RuntimeError("private diagnostic")
        visible = {"wrong_gpu": OTHER, "duplicate": A}.get(self.fault, B)
        payload = f"CUDA:{visible}\nCUDA:{A}\n"
        if self.fault in {"cpu", "stop_error", "cleanup_error"}:
            return 0, payload.encode()
        if self.fault == "missing_device":
            payload = f"CUDA:{A}\n"
        pid = {"foreign": 90, "unrelated": 43}.get(self.fault, 42)
        mib = "0" if self.fault == "zero" else "100"
        payload += f"{A}, 41, 123\n{B}, {pid}, {mib}\n"
        if self.fault == "malformed":
            payload += "private diagnostic\n"
        return 0, payload.encode()


class _ProbedContainers(_Containers):
    def __init__(self, fault: str) -> None:
        super().__init__()
        self.fault = fault

    def create(self, **options: Any) -> _ProbedContainer:
        self.created_options = options
        container = _ProbedContainer(options["labels"], self.fault)
        self.container = container
        return container


@pytest.mark.parametrize(
    ("fault", "error"),
    [
        ("none", None),
        ("cpu", "model_not_on_gpu"),
        ("stop_error", "model_not_on_gpu"),
        ("cleanup_error", "model_not_on_gpu"),
        ("foreign", "model_not_on_gpu"),
        ("unrelated", "model_not_on_gpu"),
        ("process_changed", "model_not_on_gpu"),
        ("zero", "model_not_on_gpu"),
        ("duplicate", "invalid_uuid"),
        ("wrong_gpu", "uuid_mismatch"),
        ("restart", "container_changed"),
        ("replaced_label", "container_changed"),
        ("missing_device", "uuid_mismatch"),
        ("no_gpu", "no_gpu"),
        ("driver", "cuda_unavailable"),
        ("smi", "smi_unavailable"),
        ("unavailable", "probe_unavailable"),
        ("malformed", "malformed_probe"),
        ("timeout", "timeout"),
    ],
)
async def test_gpu_admission_and_teardown(
    vllm_runtime_database: Database,
    fault: str,
    error: str | None,
) -> None:
    db = vllm_runtime_database
    service_id = await _create_service(db, gpu_count=2, tensor_parallel_size=2)
    docker = _DockerClient()
    docker.containers = _ProbedContainers(fault)
    runtime = DockerVLLMRuntimeAdapter(
        cluster_id="local", endpoint_host="127.0.0.1", stop_timeout=7, client=docker
    )
    delayed = fault in {"cpu", "none", "stop_error", "cleanup_error"}
    responses = iter([503, 200] if delayed else [200])
    transport = httpx.MockTransport(lambda _: httpx.Response(next(responses)))
    async with httpx.AsyncClient(transport=transport) as client:
        controller = VLLMReplicaRuntimeController(
            db,
            runtime,
            http_client=client,
            inventory_provider=_Inventory((_gpu(A), _gpu(B, index=1))),
            probe_timeout_seconds=0.01 if fault == "timeout" else 2,
        )
        try:
            result = await controller.run_once()
            container = docker.containers.container
            assert isinstance(container, _ProbedContainer)
            options = docker.containers.created_options
            assert options is not None and options["entrypoint"] == ["python3"]
            assert options["command"][:2] == ["-m", "vllm.entrypoints.openai.api_server"]
            if delayed:
                assert result.launched == 1 and result.ready == 0 and container.calls == 0
                result = await controller.run_once()
            if fault == "cleanup_error":
                assert result.ready == 0 and controller.active_container_count == 1
                assert container.removals == 1
                result = await controller.run_once()
                assert container.removals == 2
            (replica,) = await _replicas(db, service_id)
            assert container.calls == 1
            if error:
                assert (result.failed, result.ready) == (1, 0)
                assert replica.status == ReplicaStatus.FAILED
                assert replica.error_message == f"gpu_evidence:{error}"
                assert replica.endpoint_url is None and replica.ready_at is None
                assert container.removed and (container.stopped or fault == "stop_error")
                assert controller.active_container_count == 0
            else:
                assert result.ready == 1 and replica.status == ReplicaStatus.RUNNING
                assert replica.health == ReplicaHealth.HEALTHY
                assert replica.execution_id is not None
                params: dict[str, Any] = dict(
                    replica_id=replica.id,
                    generation=replica.generation,
                    execution_id=replica.execution_id,
                    project_id=PROJECT_ID,
                )
                evidence = controller.gpu_evidence(**params)
                assert evidence and evidence.device_count == evidence.occupied_device_count == 2
                assert evidence.source == "docker_cuda_vllm" and evidence.verified_at.tzinfo
                for key in ("replica_id", "project_id", "execution_id", "generation"):
                    changed = 999 if key == "generation" else uuid.uuid4()
                    assert controller.gpu_evidence(**{**params, key: changed}) is None
        finally:
            await controller.close()
        assert container.removed and (container.stopped or fault == "stop_error")


@pytest.mark.parametrize("expired_at", ["publish", "renew"])
async def test_lock_wait_cannot_revive_expired_lease(
    vllm_runtime_database: Database,
    monkeypatch: pytest.MonkeyPatch,
    expired_at: str,
) -> None:
    db = vllm_runtime_database
    service_id = await _create_service(db, gpu_count=2, tensor_parallel_size=2)
    docker = _DockerClient()
    docker.containers = _ProbedContainers("none")
    runtime = DockerVLLMRuntimeAdapter(
        cluster_id="local", endpoint_host="127.0.0.1", stop_timeout=7, client=docker
    )

    async def after_lock(_session: AsyncSession) -> datetime:
        return datetime(2099, 1, 1, tzinfo=UTC)

    async with httpx.AsyncClient(
        transport=httpx.MockTransport(lambda _: httpx.Response(200))
    ) as client:
        controller = VLLMReplicaRuntimeController(
            db,
            runtime,
            http_client=client,
            inventory_provider=_Inventory((_gpu(A), _gpu(B, index=1))),
        )
        try:
            if expired_at == "renew":
                assert (await controller.run_once()).ready == 1
            monkeypatch.setattr("api.services.vllm_replica_runtime._lease_clock", after_lock)
            result = await controller.run_once()
            assert result.stale == 1 and result.ready == 0
            (replica,) = await _replicas(db, service_id)
            assert replica.status == ReplicaStatus.LOST and replica.endpoint_url is None
            assert controller.active_container_count == 0
        finally:
            await controller.close()


async def test_expiry_during_probe_rolls_back_ready(vllm_runtime_database: Database) -> None:
    db = vllm_runtime_database
    service_id = await _create_service(db, gpu_count=2, tensor_parallel_size=2)
    docker = _DockerClient()
    docker.containers = _ProbedContainers("none")
    runtime = DockerVLLMRuntimeAdapter(
        cluster_id="local", endpoint_host="127.0.0.1", stop_timeout=7, client=docker
    )

    async def expire(_request: httpx.Request) -> httpx.Response:
        async with db.session() as session, session.begin():
            await session.execute(
                update(ServiceReplica)
                .where(ServiceReplica.service_id == service_id)
                .values(lease_expires_at=datetime(2000, 1, 1, tzinfo=UTC))
            )
        return httpx.Response(200)

    async with httpx.AsyncClient(transport=httpx.MockTransport(expire)) as client:
        controller = VLLMReplicaRuntimeController(
            db,
            runtime,
            http_client=client,
            inventory_provider=_Inventory((_gpu(A), _gpu(B, index=1))),
        )
        try:
            result = await controller.run_once()
            assert result.stale == 1 and result.ready == 0
            (replica,) = await _replicas(db, service_id)
            assert replica.status == ReplicaStatus.LOST and replica.ready_at is None
            assert replica.endpoint_url is None and controller.active_container_count == 0
        finally:
            await controller.close()


@pytest.mark.parametrize("ids", [(), (A, A.lower()), ("0",), ("GPU-short",), ("MIG-" + A,)])
def test_full_physical_gpu_identity_required(ids: tuple[str, ...]) -> None:
    with pytest.raises(VLLMGpuVerificationError, match="invalid_uuid"):
        nvidia_uuid_set(ids)


async def test_real_docker_rejects_fake_and_ascend_inventory(
    vllm_runtime_database: Database,
) -> None:
    for device in (
        replace(_gpu(A), fake=True),
        replace(_gpu(A), vendor=AcceleratorVendor.HUAWEI_ASCEND, kind=AcceleratorKind.NPU),
    ):
        docker = _DockerClient()
        runtime = DockerVLLMRuntimeAdapter(
            cluster_id="local", endpoint_host="127.0.0.1", client=docker
        )
        controller = VLLMReplicaRuntimeController(
            vllm_runtime_database,
            runtime,
            inventory_provider=_Inventory((device,)),
            allow_fake_gpu_inventory=True,
        )
        try:
            with pytest.raises(ValueError, match=r"fake GPU|NVIDIA GPU"):
                await controller.run_once()
            assert docker.containers.container is None
        finally:
            await controller.close()
