"""Public ORBIT research contracts. Only closed policy names can reach the scheduler."""

import hashlib
import json
import uuid
from datetime import UTC, datetime
from typing import Literal

from pydantic import AwareDatetime, Field, FiniteFloat, field_validator

from api.schemas.common import RequestModel, ResponseModel
from core.enums import AcceleratorKind, AcceleratorVendor, RuntimeType, TaskStatus, WorkerStatus

type PolicyName = Literal["binpack", "spread"]
SCOPE = "project.global.batch.single-worker"


class PolicyChange(RequestModel):
    expected_version: int = Field(strict=True, ge=0, lt=2_147_483_647)
    experiment_id: str = Field(pattern=r"^[A-Za-z0-9][A-Za-z0-9_.-]{0,63}$")
    snapshot_digest: str = Field(pattern=r"^[0-9a-f]{64}$")
    request_id: uuid.UUID

    @field_validator("confirm", mode="before", check_fields=False)
    @classmethod
    def require_boolean(cls, value: object) -> bool:
        # Literal[True] alone would also accept the integer 1.
        if not isinstance(value, bool):
            raise ValueError("confirm must be a boolean")
        return value


class PolicyProposal(PolicyChange):
    policy: PolicyName
    confirm: Literal[False]


class PolicyRollback(PolicyChange):
    confirm: Literal[True]


class PolicyApplication(PolicyChange):
    policy: PolicyName
    confirm: Literal[True]


class PolicyRevision(ResponseModel):
    version: int
    policy: PolicyName
    previous_policy: PolicyName
    operation: Literal["apply", "rollback"]
    request_id: uuid.UUID
    experiment_id: str
    snapshot_digest: str
    created_at: datetime

    @field_validator("created_at")
    @classmethod
    def database_utc(cls, value: datetime) -> datetime:
        # SQLite strips offsets from the database_utcnow value.
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)


class PolicyReference(ResponseModel):
    policy: PolicyName
    version: int = Field(ge=0)
    mode: Literal["global", "pull"]
    aging_interval_seconds: int = Field(ge=1)


class PolicyState(PolicyReference):
    scope: str = SCOPE
    writable: bool
    history: list[PolicyRevision]


class PolicyPreview(ResponseModel):
    current: PolicyName
    candidate: PolicyName
    version: int
    scope: str = SCOPE


class ShadowDecision(ResponseModel):
    task_id: str
    current_worker: str | None
    candidate_worker: str | None
    current_gpu_device_ids: list[str]
    candidate_gpu_device_ids: list[str]
    rejected: dict[str, str]


class PolicyShadow(PolicyPreview):
    evidence_kind: Literal["SHADOW"] = "SHADOW"
    decisions: list[ShadowDecision]


class OrbitDevice(ResponseModel):
    id: str
    uuid: str
    vendor: AcceleratorVendor
    kind: AcceleratorKind
    model: str
    memory_total_mb: int = Field(gt=0)
    memory_free_mb: int | None = Field(ge=0)
    health: str
    healthy: bool
    allocated: bool
    fake: bool


class OrbitWorker(ResponseModel):
    id: str
    status: WorkerStatus
    overcommitted: bool
    runtime_types: list[RuntimeType]
    concurrency: int = Field(gt=0)
    running_tasks: int = Field(ge=0)
    cpu_allocatable_millicores: int = Field(ge=0)
    reserved_cpu_millicores: int = Field(ge=0)
    memory_allocatable_mb: int = Field(ge=0)
    reserved_memory_mb: int = Field(ge=0)
    labels: dict[str, str]
    taints: list[dict[str, str]]
    topology: dict[str, str]
    gpu_devices: list[OrbitDevice]


class OrbitTask(ResponseModel):
    id: str
    project_id: str
    status: TaskStatus
    runtime_type: RuntimeType
    cpu_millicores: int = Field(gt=0)
    memory_mb: int = Field(gt=0)
    gpu_count: int = Field(ge=0)
    gpu_memory_mb: int = Field(ge=0)
    gpu_model: str | None
    labels: dict[str, str]
    tolerations: list[dict[str, str]]
    priority: int = Field(ge=0, le=100)
    queue_order: int = Field(ge=0)
    queued_at: AwareDatetime | None
    arrival_time: FiniteFloat = Field(ge=0)
    duration_seconds: FiniteFloat = Field(gt=0)
    duration_source: Literal["demo", "estimate"]
    timeout_seconds: int = Field(gt=0)


class SnapshotQuality(ResponseModel):
    missing: list[str] = Field(default_factory=list)
    filtered: list[str] = Field(default_factory=list)
    approximations: list[str] = Field(default_factory=list)


class SnapshotBody(ResponseModel):
    contract_version: Literal["mini-ai-cloud.gpu-scheduler-lab/v3"] = (
        "mini-ai-cloud.gpu-scheduler-lab/v3"
    )
    snapshot_id: uuid.UUID
    captured_at: AwareDatetime
    producer: str
    source: Literal["MINI", "FAKE_RUNTIME"]
    policy: PolicyReference
    workers: list[OrbitWorker]
    tasks: list[OrbitTask]
    quality: SnapshotQuality

    def content_digest(self) -> str:
        canonical = json.dumps(
            self.model_dump(mode="json", exclude={"digest"}),
            sort_keys=True,
            separators=(",", ":"),
            ensure_ascii=False,
            allow_nan=False,
        )
        return hashlib.sha256(canonical.encode()).hexdigest()


class OrbitSnapshot(SnapshotBody):
    digest: str = Field(pattern=r"^[0-9a-f]{64}$")
