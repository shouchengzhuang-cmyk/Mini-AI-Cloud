"""Inject one fenced lease timeout in the local Observatory Fake Runtime only."""

import re
import uuid
from datetime import timedelta

from sqlalchemy import select
from sqlalchemy.engine import make_url
from sqlalchemy.ext.asyncio import AsyncSession
from sqlalchemy.pool import AsyncAdaptedQueuePool

from api.observatory_recovery import LeaseCheck
from core.config import Settings
from core.database import Database
from core.enums import ACTIVE_TASK_STATUSES, RuntimeType, TaskStatus
from models.task import Task
from models.usage import TaskExecution
from repositories.clock import database_utcnow
from repositories.tasks import TaskRepository


async def expire_demo_lease(
    db: Database,
    settings: Settings,
    *,
    project_id: uuid.UUID,
    task_id: uuid.UUID,
    execution_id: uuid.UUID,
    checks: dict[tuple[uuid.UUID, uuid.UUID], LeaseCheck] | None = None,
) -> bool:
    """Advance one deadline and recover atomically. Never suspend a worker heartbeat."""
    url = db.engine.url
    if (
        settings.app_env != "test"
        or settings.worker_runtime_types != "fake"
        or settings.accelerator_inventory_providers != "fake"
        or settings.redis_url != "redis://unused.invalid/0"
        or url.drivername != "sqlite+aiosqlite"
        or not re.fullmatch("file:obs-[0-9a-f]{32}", url.database or "")
        or url.query != {"uri": "true", "mode": "memory", "cache": "shared"}
        or make_url(settings.database_url) != url
        or not isinstance(db.engine.pool, AsyncAdaptedQueuePool)
        or db.engine.pool.size() != 1
    ):
        raise RuntimeError("Lease drill requires the isolated Observatory demo")
    # Bind directly to the validated engine. Never use a potentially redirected factory.
    async with AsyncSession(db.engine) as session, session.begin():
        task = await session.scalar(
            select(Task)
            .join(TaskExecution, TaskExecution.id == Task.execution_id)
            .where(
                Task.id == task_id,
                Task.project_id == project_id,
                Task.execution_id == execution_id,
                TaskExecution.task_id == task_id,
                TaskExecution.project_id == project_id,
                TaskExecution.attempt == 1,
                Task.worker_id.in_(("demo-node-1", "demo-node-2")),
                Task.runtime_type == RuntimeType.FAKE,
                Task.status == TaskStatus.RUNNING,
                Task.recovery_count == 0,
                Task.retry_count == 0,
                Task.cancel_requested.is_(False),
                Task.lease_expires_at.is_not(None),
            )
        )
        if task is None or task.command != ["observatory", "lease"]:
            return False
        # renew_lease checks ownership, not the deadline. Commit both steps together
        # so a concurrent renewal cannot mask the fault. Leave unrelated leases alone.
        deadline = await database_utcnow(session) - timedelta(seconds=1)
        earlier = await session.scalar(
            select(Task.id)
            .where(
                Task.id != task_id,
                Task.status.in_(ACTIVE_TASK_STATUSES),
                Task.lease_expires_at <= deadline,
            )
            .limit(1)
        )
        if earlier is not None:
            return False
        owner = task.worker_id
        if owner is None:
            return False
        task.lease_expires_at = deadline
        await session.flush()
        recovered = await TaskRepository.recover_expired(
            session,
            limit=1,
            max_recovery_attempts=settings.max_recovery_attempts,
            recovery_cleanup_grace_seconds=settings.recovery_cleanup_grace_seconds,
        )
        if recovered != [task_id]:
            await session.rollback()
            return False
        if checks is not None:
            # Probe the recovered state before the worker can observe revocation
            # and cancel wait(). Roll back even unexpected successes.
            await session.flush()
            session.expire_all()
            probe = await session.begin_nested()
            renewal = await TaskRepository.renew_lease(
                session,
                task_id=task_id,
                worker_id=owner,
                execution_id=execution_id,
                lease_seconds=30,
            )
            await probe.rollback()
            session.expire_all()
            probe = await session.begin_nested()
            completion = await TaskRepository.finish_execution(
                session,
                task_id=task_id,
                worker_id=owner,
                execution_id=execution_id,
                target=TaskStatus.SUCCEEDED,
                exit_code=0,
                error_message=None,
                retry_max_backoff_seconds=60,
                cpu_price_per_hour=0,
                gpu_price_per_hour=0,
            )
            checked_at = await database_utcnow(session)
            await probe.rollback()
    if checks is not None:
        if len(checks) >= 128:
            checks.pop(next(iter(checks)))
        checks[project_id, task_id] = LeaseCheck(
            execution_id=execution_id,
            checked_at=checked_at,
            renewal_accepted=bool(renewal),
            completion_accepted=completion.accepted,
        )
    return True
