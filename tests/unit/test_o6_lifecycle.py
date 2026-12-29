"""Synthetic inventory changes through the real batch scheduler, reaper and accounting."""

from datetime import timedelta
from unittest.mock import AsyncMock
from uuid import UUID, uuid4

import pytest
from sqlalchemy import select, update

from api.services.reaper import Reaper
from core.database import Database
from core.enums import TaskStatus
from models.scheduling import GPUDevice, ReservationGPUDevice, ResourceReservation
from models.task import Task
from models.usage import ProjectQuotaState, TaskExecution, UsageLedger
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.diagnostics import DiagnosticsRepository
from repositories.scheduling import SchedulingRepository
from repositories.tasks import TaskRepository
from repositories.workers import WorkerRepository
from scripts.observatory_demo import DemoSettings
from tests.unit.test_observatory_evidence import PROJECT, _node, _scheduler
from tests.unit.test_observatory_evidence import db as db
from tests.unit.test_observatory_recovery import _finish, _run


async def _refresh(
    db: Database,
    free: tuple[int, ...],
    *,
    unhealthy: int | None = None,
    identities: tuple[int, ...] | None = None,
) -> None:
    async with db.session() as session, session.begin():
        worker = await session.get(Worker, "a")
        assert worker
        await WorkerRepository.replace_gpu_inventory(
            session,
            worker_id=worker.id,
            worker_session_id=worker.worker_session_id,
            devices=[
                {
                    "uuid": f"private-device-a-{identities[i] if identities else i}",
                    "index": i,
                    "model": "test-model",
                    "memory_total_mb": 8192,
                    "memory_free_mb": memory,
                    "health": "unhealthy" if i == unhealthy else "healthy",
                    "fake": True,
                }
                for i, memory in enumerate(free)
            ],
        )


async def _submit(db: Database, cards: int = 2) -> UUID:
    async with db.session() as session, session.begin():
        task = await TaskRepository.create_queued(
            session,
            project_id=PROJECT,
            image="test",
            command=["test"],
            environment={},
            timeout_seconds=30,
            max_retries=0,
            cpu_limit=1.0,
            memory_limit_mb=256,
            labels={},
            network_enabled=False,
            gpu_count=cards,
            gpu_memory_mb=4096,
            idempotency_key=None,
            request_hash=None,
        )
        return task.id


async def _check(db: Database, active: dict[UUID, int]) -> None:
    async with db.session() as session:
        worker = await session.get(Worker, "a")
        assert worker and worker.reserved_gpus == sum(active.values())
        quota = await session.get(ProjectQuotaState, PROJECT)
        if quota or active:
            assert (
                quota and quota.reserved_gpus == quota.reserved_nvidia_gpus == worker.reserved_gpus
            )
        reservations = (
            await session.scalars(
                select(ResourceReservation).where(ResourceReservation.released_at.is_(None))
            )
        ).all()
        assert len(reservations) == len(active)
        assert {r.task_id: r.gpu_count for r in reservations} == active
        links = (
            await session.scalars(
                select(ReservationGPUDevice).where(ReservationGPUDevice.released_at.is_(None))
            )
        ).all()
        assert len(links) == len({link.gpu_device_id for link in links}) == worker.reserved_gpus
        for r in reservations:
            assert sum(link.reservation_id == r.id for link in links) == r.gpu_count
        snapshot = await DiagnosticsRepository.snapshot(
            session, project_id=PROJECT, worker_offline_timeout_seconds=120, stuck_after_seconds=120
        )
        assert snapshot.consistency.issues_total == 0, snapshot.consistency
        assert {c.name for c in snapshot.consistency.checks if c.status != "clean"} == {
            "orphan_container",
            "orphan_pod",
        }


async def test_overlapping_stale_gang_claim_leaves_free_card_usable(
    db: Database, monkeypatch: pytest.MonkeyPatch
) -> None:
    await _node(db, "a", 2)
    first = await _submit(db, 1)
    scheduler = _scheduler(db, None)
    async with db.session() as session:
        stale = await SchedulingRepository.worker_snapshots(session)
    assert (await scheduler.run_once()).placed
    second = await _submit(db)
    # Interleave two placement rounds deterministically. Only the ranking read is stale.
    with monkeypatch.context() as patch:
        patch.setattr(SchedulingRepository, "worker_snapshots", AsyncMock(return_value=stale))
        result = await scheduler.run_once()
    assert not result.placed and result.reason == "placement_conflict"
    await _check(db, {first: 1})
    async with db.session() as session:
        loser = await session.get(Task, second)
        assert loser and loser.status == TaskStatus.QUEUED and loser.execution_id is None
        assert not loser.gpu_device_ids
        assert (
            await session.scalar(select(TaskExecution.id).where(TaskExecution.task_id == second))
            is None
        )
    third = await _submit(db, 1)
    assert (await scheduler.run_once()).placed_count == 1
    await _check(db, {first: 1, third: 1})


async def test_equal_aggregate_memory_requires_two_healthy_devices(db: Database) -> None:
    await _node(db, "a", 2)
    task = await _submit(db)
    scheduler = _scheduler(db, None)
    await _refresh(db, (6144, 2048))
    result = await scheduler.run_once()
    assert not result.placed and result.reason == "insufficient_gpu_memory"
    await _check(db, {})
    await _refresh(db, (4096, 4096), unhealthy=1)
    assert not (await scheduler.run_once()).placed
    await _check(db, {})
    await _refresh(db, (4096, 4096))
    assert (await scheduler.run_once()).placed
    await _check(db, {task: 2})


async def test_hot_unplug_then_lease_loss_and_rediscovery_settle_once(db: Database) -> None:
    await _node(db, "a", 2)
    task = await _submit(db)
    worker, old = await _run(db, task)
    await _refresh(db, (4096,))
    await _check(db, {task: 2})
    async with db.session() as session, session.begin():
        missing = (
            await session.scalars(select(GPUDevice).where(GPUDevice.health == "missing"))
        ).one()
        device_row = missing.id
        now = await database_utcnow(session)
        await session.execute(
            update(Task).where(Task.id == task).values(lease_expires_at=now - timedelta(seconds=1))
        )
    reaper = Reaper(db, DemoSettings(recovery_cleanup_grace_seconds=0))
    assert await reaper.run_once() == (0, 1, 1)
    await _check(db, {})
    assert not (await _scheduler(db, None).run_once()).placed
    await _refresh(db, (4096, 4096))
    new_worker, new = await _run(db, task)
    assert new_worker == worker and new != old
    assert not await _finish(db, task, worker, old)
    await _check(db, {task: 2})
    assert await _finish(db, task, worker, new)
    assert not await _finish(db, task, worker, new)
    assert await reaper.run_once() == (0, 0, 0)
    await _check(db, {})
    async with db.session() as session:
        card = await session.get(GPUDevice, device_row)
        assert card and card.health == "healthy"
        links = (
            await session.scalars(
                select(ReservationGPUDevice).where(ReservationGPUDevice.gpu_device_id == device_row)
            )
        ).all()
        assert len(links) == 2 and all(link.released_at for link in links)
        bills = (
            await session.scalars(
                select(UsageLedger.execution_id).where(UsageLedger.task_id == task)
            )
        ).all()
        assert len(bills) == 2 and set(bills) == {old, new}


async def _inventory(db: Database) -> dict[str, GPUDevice]:
    async with db.session() as session:
        return {d.device_uuid: d for d in await session.scalars(select(GPUDevice))}


async def test_index_swap_and_same_slot_replacement_preserve_bound_identity(db: Database) -> None:
    await _node(db, "a", 2)
    task = await _submit(db)
    worker, execution = await _run(db, task)
    original = await _inventory(db)
    await _refresh(db, (4096, 4096), identities=(1, 0))
    swapped = await _inventory(db)
    for key, card in original.items():
        assert swapped[key].id == card.id
        assert swapped[key].device_index == 1 - card.device_index
        assert swapped[key].health == "healthy"
    await _check(db, {task: 2})

    # Two refreshes must not undo isolation before settlement.
    for _ in range(2):
        await _refresh(db, (4096, 4096), identities=(1, 2))
        changed = await _inventory(db)
        old = changed["private-device-a-0"]
        replacement = changed["private-device-a-2"]
        assert old.id == original[old.device_uuid].id and old.health == "missing"
        assert old.device_index < 0
        assert replacement.device_index == 1 and replacement.health == "quarantined"
        async with db.session() as session:
            links = await session.scalars(
                select(ReservationGPUDevice.gpu_device_id).where(
                    ReservationGPUDevice.released_at.is_(None)
                )
            )
            assert set(links) == {d.id for d in original.values()}

    waiting = await _submit(db, 1)
    scheduler = _scheduler(db, None)
    assert not (await scheduler.run_once()).placed
    assert await _finish(db, task, worker, execution)
    await _refresh(db, (4096, 4096), identities=(1, 2))
    current = await _inventory(db)
    assert current["private-device-a-2"].health == "healthy"
    assert (await scheduler.run_once()).placed
    await _check(db, {waiting: 1})


async def test_removal_then_replacement_and_reinsert_preserves_history(db: Database) -> None:
    await _node(db, "a", 2)
    original = await _inventory(db)
    await _refresh(db, (4096,))
    await _refresh(db, (4096, 4096), identities=(0, 2))
    changed = await _inventory(db)
    assert changed["private-device-a-1"].health == "missing"
    assert changed["private-device-a-2"].health == "healthy"
    await _refresh(db, (4096, 4096), identities=(0, 1))
    restored = await _inventory(db)
    assert restored["private-device-a-1"].id == original["private-device-a-1"].id
    assert restored["private-device-a-1"].device_index == 1
    assert restored["private-device-a-2"].health == "missing"
    with pytest.raises(ValueError, match="unique"):
        await _refresh(db, (512, 512), identities=(1, 1))
    after = await _inventory(db)
    assert after["private-device-a-1"].memory_free_mb == 4096
    assert after["private-device-a-1"].device_index == 1


async def test_cached_worker_cannot_overwrite_successor_inventory(db: Database) -> None:
    await _node(db, "a", 2)
    async with db.session() as session, session.begin():
        worker = await session.get(Worker, "a")
        assert worker
        previous = worker.worker_session_id
        # Exercise the stale SQLAlchemy identity map without claiming concurrent SQLite locks.
        await session.execute(
            update(Worker)
            .where(Worker.id == "a")
            .values(worker_session_id=uuid4())
            .execution_options(synchronize_session=False)
        )
        assert worker.worker_session_id == previous
        with pytest.raises(LookupError, match="stale"):
            await WorkerRepository.replace_gpu_inventory(
                session, worker_id="a", worker_session_id=previous, devices=[]
            )
    assert [card.health for card in (await _inventory(db)).values()] == ["healthy", "healthy"]
