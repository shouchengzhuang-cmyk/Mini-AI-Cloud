import json
from collections.abc import AsyncIterator
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any
from uuid import uuid4

import pytest
from pydantic import ValidationError
from sqlalchemy import select, update

from core.database import Database
from core.enums import RuntimeType, TaskStatus
from core.runtime_profiles import RuntimeProfileCatalog
from models import Base, Project
from models.scheduling import ResourceReservation
from models.task import Task
from models.usage import TaskExecution
from models.worker import Worker
from repositories.podresources import AllocationEvidence
from repositories.reservations import AllocationObservationConflict
from scripts.observe_podresources import ingest, main


@pytest.fixture(scope="module")
def catalog() -> RuntimeProfileCatalog:
    return RuntimeProfileCatalog.from_path(
        Path(__file__).resolve().parents[2] / "runtime_profiles/manifest.json"
    )


@pytest.fixture
async def db() -> AsyncIterator[Database]:
    db = Database("sqlite+aiosqlite:///:memory:")
    try:
        async with db.engine.begin() as connection:
            await connection.run_sync(Base.metadata.create_all)
        yield db
    finally:
        await db.dispose()


async def _seed(
    db: Database, catalog: RuntimeProfileCatalog, vendor: str = "nvidia"
) -> dict[str, Any]:
    entry = next(
        p
        for p in catalog.manifest.profiles
        if p.vendor.value == vendor and p.profile_version == "2.0.0"
    )
    profile = catalog.load_exact(
        profile_id=entry.profile_id,
        profile_version=entry.profile_version,
        semantic_digest=entry.semantic_digest,
    )
    now = datetime.now(UTC)
    started = now - timedelta(seconds=60)
    project, task, execution, worker_session = uuid4(), uuid4(), uuid4(), uuid4()
    snapshot = dict(
        project_id=project,
        task_id=task,
        worker_id="worker",
        worker_session_id=worker_session,
        cpu_millicores=1000,
        memory_mb=512,
        gpu_count=2,
        allocation_authority=profile.allocation_authority.value,
        requested_vendor=vendor,
        requested_kind=profile.kind.value,
        requested_profile_id=profile.id,
        requested_profile_version=profile.version,
        requested_profile_digest=entry.semantic_digest,
    )
    async with db.session() as session, session.begin():
        session.add(Project(id=project, name="test", slug="test"))
        session.add(
            Worker(
                id="worker",
                hostname="worker",
                worker_session_id=worker_session,
                cpu_count=8,
                memory_total_mb=16384,
                runtime_types=["kubernetes"],
            )
        )
        await session.flush()
        session.add(
            Task(
                id=task,
                project_id=project,
                image="test",
                command=["test"],
                worker_id="worker",
                execution_id=execution,
                status=TaskStatus.RUNNING,
                runtime_type=RuntimeType.KUBERNETES,
                started_at=started,
                lease_expires_at=now + timedelta(seconds=90),
                gpu_count=2,
                kubernetes_node_name="node-1",
                selected_model="test",
                selected_vendor=vendor,
                selected_kind=profile.kind.value,
                runtime_profile_id=profile.id,
                runtime_profile_version=profile.version,
                runtime_profile_digest=entry.semantic_digest,
                allocation_authority=profile.allocation_authority.value,
            )
        )
        await session.flush()
        session.add(
            TaskExecution(
                id=execution,
                attempt=1,
                assigned_at=started,
                status=TaskStatus.ASSIGNED.value,
                cpu_price_per_hour=Decimal("1"),
                memory_price_per_gb_hour=Decimal("1"),
                gpu_price_per_hour=Decimal("1"),
                runtime_type=RuntimeType.KUBERNETES.value,
                runtime_namespace="mini",
                runtime_resource_kind="job",
                runtime_resource_name="job",
                runtime_resource_uid="job-uid",
                runtime_spec_hash="a" * 64,
                runtime_worker_session_id=worker_session,
                observed_pod_uid="pod-uid",
                observed_pod_name="pod",
                **snapshot,
            )
        )
        await session.flush()
        session.add(ResourceReservation(execution_id=execution, created_at=started, **snapshot))
    pod = dict(
        namespace="mini",
        name="pod",
        uid="pod-uid",
        node="node-1",
        job_uid="job-uid",
        container_name="task",
        container_id="containerd://abcdef",
    )
    return dict(
        project_id=str(project),
        task_id=str(task),
        execution_id=str(execution),
        worker_id="worker",
        worker_session_id=str(worker_session),
        observed_at=now.isoformat(),
        source_node="node-1",
        before=pod,
        after=pod.copy(),
        pod_resources=dict(
            namespace="mini",
            name="pod",
            containers=[
                dict(
                    name="task",
                    devices=[
                        dict(
                            resourceName=profile.kubernetes.resource_name,
                            deviceIds=["dev-2", "dev-1"],
                        )
                    ],
                )
            ],
        ),
    )


def _parse(payload: dict[str, Any]) -> AllocationEvidence:
    return AllocationEvidence.model_validate_json(json.dumps(payload))


async def _assert_state(db: Database, expected: list[str] | None = None) -> None:
    async with db.session() as session:
        reservation = (await session.scalars(select(ResourceReservation))).one()
        execution = (await session.scalars(select(TaskExecution))).one()
        assert (
            reservation.observed_device_ids_json == execution.observed_device_ids_json == expected
        )
        assert reservation.observed_at == execution.observed_at
        assert (reservation.observed_at is None) == (expected is None)
        assert reservation.observed_vendor == execution.observed_vendor
        from api.observatory_evidence import ReservationEvidence

        public = ReservationEvidence.from_reservation(reservation)
        assert public.plugin_device_count == (len(expected) if expected else None)
        assert (public.plugin_observed_at is None) == (expected is None)
        assert "observed_device_ids" not in public.model_dump_json()
        assert reservation.version == (1 if expected is None else 2)


@pytest.mark.parametrize("vendor", ["nvidia", "huawei-ascend"])
async def test_atomic_observation_and_replay(
    db: Database, catalog: RuntimeProfileCatalog, vendor: str
) -> None:
    payload = await _seed(db, catalog, vendor)
    assert await ingest(db, _parse(payload), catalog) == "would_record"
    await _assert_state(db)
    assert await ingest(db, _parse(payload), catalog, apply=True) == "recorded"
    ids = payload["pod_resources"]["containers"][0]["devices"][0]["deviceIds"]
    ids.reverse()
    assert await ingest(db, _parse(payload), catalog, apply=True) == "unchanged"
    ids[0] = "different"
    with pytest.raises(AllocationObservationConflict):
        await ingest(db, _parse(payload), catalog, apply=True)
    await _assert_state(db, ["dev-1", "dev-2"])


async def test_reject_inconsistent_identity_and_partial_sets(
    db: Database, catalog: RuntimeProfileCatalog
) -> None:
    original = await _seed(db, catalog)
    for field in (
        "project_id",
        "worker_session_id",
        "execution_id",
        "task_id",
        "worker_id",
        "source_node",
    ):
        with pytest.raises(AllocationObservationConflict):
            await ingest(db, _parse({**original, field: str(uuid4())}), catalog, apply=True)
    for field in ("uid", "node", "name", "job_uid", "namespace", "container_name", "container_id"):
        payload = json.loads(json.dumps(original))
        payload["after"][field] = "changed"
        with pytest.raises(AllocationObservationConflict):
            await ingest(db, _parse(payload), catalog, apply=True)
        if field != "container_id":
            payload["before"][field] = "changed"
            if field in ("name", "namespace"):
                payload["pod_resources"][field] = "changed"
            if field == "node":
                payload["source_node"] = "changed"
            with pytest.raises(AllocationObservationConflict):
                await ingest(db, _parse(payload), catalog, apply=True)
    for delta in (-40, 10):
        timestamp = datetime.now(UTC) + timedelta(seconds=delta)
        with pytest.raises(AllocationObservationConflict):
            await ingest(
                db, _parse({**original, "observed_at": timestamp.isoformat()}), catalog, apply=True
            )
    container = original["pod_resources"]["containers"][0]
    device = container["devices"][0]
    for ids in ([], [""], ["dev-1"], ["dev-1", "dev-1"], ["dev-1", "dev-2", "dev-3"]):
        device["deviceIds"] = ids
        with pytest.raises((AllocationObservationConflict, ValidationError)):
            await ingest(db, _parse(original), catalog, apply=True)
    device["deviceIds"] = ["dev-1", "dev-2"]
    device["resourceName"] = "huawei.com/Ascend910"
    with pytest.raises(AllocationObservationConflict):
        await ingest(db, _parse(original), catalog, apply=True)
    device["resourceName"] = "nvidia.com/gpu"
    container["name"] = "sidecar"
    with pytest.raises(AllocationObservationConflict):
        await ingest(db, _parse(original), catalog, apply=True)
    container["name"] = "task"
    container["devices"].append(device)
    with pytest.raises(ValidationError):
        _parse(original)
    await _assert_state(db)


@pytest.mark.parametrize(
    "fault",
    ["expired", "restart", "stale_reservation", "released", "finished", "terminal", "missing_pod"],
)
async def test_revalidate_database_state(
    db: Database, catalog: RuntimeProfileCatalog, fault: str
) -> None:
    evidence = _parse(await _seed(db, catalog))
    past = datetime.now(UTC) - timedelta(seconds=3)
    failures = {
        "expired": update(Task).values(lease_expires_at=past),
        "restart": update(Worker).values(worker_session_id=uuid4()),
        "stale_reservation": update(ResourceReservation).values(worker_session_id=uuid4()),
        "released": update(ResourceReservation).values(
            state="released", released_at=past, release_reason="test"
        ),
        "finished": update(TaskExecution).values(finished_at=past),
        "terminal": update(TaskExecution).values(status=TaskStatus.SUCCEEDED.value),
        "missing_pod": update(TaskExecution).values(observed_pod_uid=None, observed_pod_name=None),
    }
    async with db.session() as session, session.begin():
        await session.execute(failures[fault])
    with pytest.raises(AllocationObservationConflict):
        await ingest(db, evidence, catalog, apply=True)
    await _assert_state(db)


def test_cli_no_fallback_or_input_echo(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str], tmp_path: Path
) -> None:
    path = tmp_path / "invalid.json"
    path.write_text('{"unexpected":"private-value"}', encoding="utf-8")
    monkeypatch.delenv("MINI_PODRESOURCES_DSN", raising=False)
    assert main([str(path)]) == 2
    monkeypatch.setenv("MINI_PODRESOURCES_DSN", "postgresql+asyncpg://invalid/private-dsn")
    assert main([str(path), "--apply"]) == 2
    output = capsys.readouterr().out
    assert "unknown" in output and "private" not in output
