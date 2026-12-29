"""Read-only, project-scoped reconstruction of task ownership and recovery evidence."""

import uuid
from datetime import UTC, datetime
from typing import Annotated, Literal

from fastapi import APIRouter, Depends, FastAPI, Query, Request, Response
from pydantic import AfterValidator
from sqlalchemy import and_, select

from api.dependencies import get_database, require_api_permission
from api.errors import APIError, NotFoundError
from api.schemas.common import ResponseModel
from core.database import Database
from core.enums import ACTIVE_TASK_STATUSES, ErrorCategory, ErrorCode, TaskStatus
from core.rbac import Permission, Principal
from models.outbox import OutboxEvent
from models.scheduling import ResourceReservation
from models.task import Task, TaskEvent
from models.usage import TaskExecution
from repositories.clock import database_utcnow

router = APIRouter(
    prefix="/api/v1/observatory",
    tags=["observatory"],
    dependencies=[Depends(require_api_permission(Permission.TASK_READ))],
)

_EVENTS = {
    *(f"task.{status.value}" for status in TaskStatus),
    "task.created",
    "task.status_changed",
    "task.stop_requested",
    "task.preemption_requested",
    "task.dependencies_satisfied",
    "task.dependency_cancelled",
}
_OUTBOX = {"task.ready", "task.assigned", "task.preemption_requested", "task.terminal"}
_STATUSES = frozenset(TaskStatus)
_CODES = frozenset(ErrorCode)
_CATEGORIES = frozenset(ErrorCategory)
_RELEASES = {*TaskStatus, "doctor_terminal_task", "execution_lease_expired"}


def _utc(timestamp: datetime) -> datetime:
    # The database clock and execution/release timestamps are UTC even when
    # SQLite has discarded the offset.
    return timestamp.replace(tzinfo=UTC) if timestamp.tzinfo is None else timestamp.astimezone(UTC)


Instant = Annotated[datetime, AfterValidator(_utc)]
LeaseState = Literal["active", "expired", "none"]
Fence = Literal["lease_revoked", "superseded", "current", "unobserved"]


class RecoveryAttempt(ResponseModel):
    attempt: int
    execution_id: uuid.UUID
    worker_id: str | None
    status: str
    assigned_at: Instant
    started_at: Instant | None
    finished_at: Instant | None
    error_category: str | None
    error_code: str | None
    lease_expired: bool
    fence: Fence
    reserved_at: Instant | None
    released_at: Instant | None
    release_reason: str | None
    gpu_count: int | None


class RecoveryEvent(ResponseModel):
    sequence: int
    event_type: str
    status: str
    execution_id: uuid.UUID | None
    created_at: Instant


class Delivery(ResponseModel):
    id: uuid.UUID
    event_type: str
    created_at: Instant
    available_at: Instant
    processed_at: Instant | None
    attempts: int


class LeaseCheck(ResponseModel):
    execution_id: uuid.UUID
    checked_at: Instant
    renewal_accepted: bool
    completion_accepted: bool


class TaskRecovery(ResponseModel):
    demo_check: LeaseCheck | None = None
    task_id: uuid.UUID
    observed_at: Instant
    status: TaskStatus
    current_execution_id: uuid.UUID | None
    lease_expires_at: Instant | None
    lease_state: LeaseState
    retry_count: int
    recovery_count: int
    next_attempt_at: Instant | None
    attempts: list[RecoveryAttempt]
    events: list[RecoveryEvent]
    outbox: list[Delivery]
    gaps: list[str]
    truncated: bool


@router.get("/tasks/{task_id}/recovery")
async def task_recovery(
    request: Request,
    task_id: uuid.UUID,
    response: Response,
    principal: Annotated[Principal, Depends(require_api_permission(Permission.WORKER_READ))],
    database: Annotated[Database, Depends(get_database)],
    limit: Annotated[int, Query(ge=1, le=512)] = 128,
) -> TaskRecovery:
    """Newest rows in each stream, ordered oldest first. No raw payloads or error messages."""
    response.headers["Cache-Control"] = "private, no-store"
    project = principal.project_id
    if project is None:
        raise APIError(403, "PROJECT_REQUIRED", "A project-scoped principal is required")
    scoped = select(Task.id).where(Task.id == task_id, Task.project_id == project)
    async with database.session() as session:
        now = await database_utcnow(session)
        task = (
            await session.execute(
                select(
                    Task.status,
                    Task.execution_id,
                    Task.lease_expires_at,
                    Task.next_attempt_at,
                    Task.retry_count,
                    Task.recovery_count,
                    Task.version,
                ).where(Task.id == task_id, Task.project_id == project)
            )
        ).one_or_none()
        if task is None:
            raise NotFoundError("TASK_NOT_FOUND", "Task not found")
        executions = (
            await session.execute(
                select(
                    TaskExecution.id,
                    TaskExecution.worker_id,
                    TaskExecution.attempt,
                    TaskExecution.status,
                    TaskExecution.assigned_at,
                    TaskExecution.started_at,
                    TaskExecution.finished_at,
                    TaskExecution.error_code,
                    TaskExecution.error_category,
                    ResourceReservation.created_at.label("reserved_at"),
                    ResourceReservation.released_at,
                    ResourceReservation.release_reason,
                    ResourceReservation.gpu_count,
                )
                .outerjoin(
                    ResourceReservation,
                    and_(
                        ResourceReservation.task_id == task_id,
                        ResourceReservation.project_id == project,
                        ResourceReservation.execution_id == TaskExecution.id,
                    ),
                )
                .where(TaskExecution.task_id == task_id, TaskExecution.project_id == project)
                .order_by(TaskExecution.attempt.desc(), TaskExecution.id.desc())
                .limit(limit + 1)
            )
        ).all()
        events = (
            await session.execute(
                select(
                    TaskEvent.sequence,
                    TaskEvent.event_type,
                    TaskEvent.status,
                    TaskEvent.created_at,
                    TaskExecution.id.label("execution_id"),
                )
                .select_from(TaskEvent)
                .outerjoin(
                    TaskExecution,
                    and_(
                        TaskExecution.id == TaskEvent.execution_id,
                        TaskExecution.task_id == task_id,
                        TaskExecution.project_id == project,
                    ),
                )
                .where(TaskEvent.project_id == project, TaskEvent.task_id == task_id)
                .order_by(TaskEvent.sequence.desc())
                .limit(limit + 1)
            )
        ).all()
        # Outbox rows have no project column. Reauthorize the aggregate in this statement.
        deliveries = (
            await session.execute(
                select(
                    OutboxEvent.id,
                    OutboxEvent.event_type,
                    OutboxEvent.created_at,
                    OutboxEvent.available_at,
                    OutboxEvent.processed_at,
                    OutboxEvent.attempts,
                )
                .where(
                    OutboxEvent.aggregate_type == "task",
                    OutboxEvent.aggregate_id == scoped.scalar_subquery(),
                    OutboxEvent.event_type.in_(_OUTBOX),
                )
                .order_by(OutboxEvent.created_at.desc(), OutboxEvent.id.desc())
                .limit(limit + 1)
            )
        ).all()
        version = await session.scalar(
            select(Task.version).where(Task.id == task_id, Task.project_id == project)
        )
    if version is None:
        raise NotFoundError("TASK_NOT_FOUND", "Task not found")
    gaps = ["未持久化逐次续租和旧执行写入被拒记录。"]
    if task.version != version:
        gaps.append("读取期间任务状态已变化。请刷新后再核对。")
    truncated = max(len(executions), len(events), len(deliveries)) > limit
    if truncated:
        gaps.append("至少一组记录已截断。仅显示各组最新记录。")
    if not executions:
        gaps.append("尚无可见执行记录。")
    if not events:
        gaps.append("缺少任务事件。")
    if not deliveries:
        gaps.append("未找到可见的任务投递记录。")
    current = task.execution_id if task.status in ACTIVE_TASK_STATUSES else None
    if current is not None and not any(x.id == current for x in executions[:limit]):
        gaps.append("当前执行未在可见记录中匹配。")
        current = None
    lease = _utc(task.lease_expires_at) if task.lease_expires_at is not None else None
    lease_state: LeaseState = "none"
    if lease is not None and current is not None:
        lease_state = "expired" if lease < now else "active"
    elif current is not None:
        gaps.append("当前执行缺少租约截止时间。")
    attempts = []
    for row in reversed(executions[:limit]):
        revoked = row.release_reason == "execution_lease_expired" and row.released_at is not None
        fence: Fence = "unobserved"
        if revoked:
            fence = "lease_revoked"
        elif row.id == current:
            fence = "current"
        elif row.attempt < executions[0].attempt:
            fence = "superseded"
        attempts.append(
            RecoveryAttempt(
                attempt=row.attempt,
                execution_id=row.id,
                worker_id=row.worker_id,
                status=row.status if row.status in _STATUSES else "unknown",
                assigned_at=row.assigned_at,
                started_at=row.started_at,
                finished_at=row.finished_at,
                error_category=row.error_category if row.error_category in _CATEGORIES else None,
                error_code=row.error_code if row.error_code in _CODES else None,
                lease_expired=revoked
                or row.error_code == ErrorCode.LEASE_EXPIRED
                or (current == row.id and lease_state == "expired"),
                fence=fence,
                reserved_at=row.reserved_at,
                released_at=row.released_at,
                release_reason=row.release_reason if row.release_reason in _RELEASES else None,
                gpu_count=row.gpu_count,
            )
        )
    if any(a.reserved_at is None for a in attempts):
        gaps.append("有执行未匹配到同项目的资源预留。")
    if any(a.lease_expired and a.execution_id != current for a in attempts):
        gaps.append("历史执行的原始租约截止时间未保留。释放时间仅表示实际回收时刻。")
    checks = getattr(request.app.state, "demo_lease_checks", {})
    check = checks.get((project, task_id))
    if check and not any(a.execution_id == check.execution_id for a in attempts):
        check = None
    return TaskRecovery(
        demo_check=check,
        task_id=task_id,
        observed_at=now,
        status=task.status,
        current_execution_id=current,
        lease_expires_at=lease if current else None,
        lease_state=lease_state,
        retry_count=task.retry_count,
        recovery_count=task.recovery_count,
        next_attempt_at=task.next_attempt_at,
        attempts=attempts,
        events=[
            RecoveryEvent(
                sequence=e.sequence,
                event_type=e.event_type if e.event_type in _EVENTS else "unknown",
                status=e.status if e.status in _STATUSES else "unknown",
                execution_id=e.execution_id,
                created_at=e.created_at,
            )
            for e in reversed(events[:limit])
        ],
        outbox=[Delivery.model_validate(d) for d in reversed(deliveries[:limit])],
        truncated=truncated,
        gaps=gaps,
    )


def install_recovery(app: FastAPI) -> None:
    app.include_router(router)
