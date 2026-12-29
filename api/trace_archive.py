"""Optional, loss-tolerant SQL sidecar. The inference path never awaits storage."""

import asyncio
import time
from typing import Any
from uuid import UUID

import sqlalchemy as sa
from sqlalchemy.dialects.postgresql import insert as pg_insert
from sqlalchemy.dialects.sqlite import insert as sqlite_insert
from sqlalchemy.ext.asyncio import create_async_engine

metadata = sa.MetaData()
records = sa.Table(
    "observatory_trace_v1",
    metadata,
    sa.Column("project", sa.String(36), primary_key=True),
    sa.Column("rid", sa.String(36), primary_key=True),
    sa.Column("stamp", sa.BigInteger, nullable=False, index=True),
    sa.Column("streamed", sa.Boolean, nullable=False),
    sa.Column("finished", sa.Boolean, nullable=False),
    sa.Column("failed", sa.Boolean, nullable=False),
    sa.Column("search", sa.String(512), nullable=False),
    sa.Column("payload", sa.Text, nullable=False),
)
c = records.c
sa.Index("ix_obs_trace_page", c.project, c.stamp, c.rid)


class TraceArchive:
    def __init__(
        self, url: str, *, capacity: int = 10000, ttl: int = 604800, queue_size: int = 512
    ) -> None:
        if min(capacity, ttl, queue_size) < 1:
            raise ValueError("positive retention required")
        self.capacity = capacity
        self.ttl = ttl
        self.pending: asyncio.Queue[dict[str, Any]] = asyncio.Queue(queue_size)
        self.dropped = 0
        self.degraded = False
        self.ready = False
        self.lock = asyncio.Lock()
        self.writer: asyncio.Task[None] | None = None
        self.sqlite = url.startswith("sqlite+aiosqlite:///")
        if not self.sqlite and not url.startswith("postgresql+asyncpg://"):
            raise ValueError("unsupported archive")
        self.engine = create_async_engine(
            url,
            hide_parameters=True,
            pool_pre_ping=True,
            connect_args={"timeout": 0.5} if self.sqlite else {"timeout": 1, "command_timeout": 2},
            **({} if ":memory:" in url else {"pool_size": 2, "max_overflow": 0, "pool_timeout": 1}),
        )

    async def ensure(self) -> None:
        if self.ready:
            return
        async with self.lock:
            if self.ready:
                return
            for attempt in range(3):
                try:
                    async with self.engine.begin() as conn:
                        if self.sqlite:
                            await conn.exec_driver_sql("PRAGMA journal_mode=WAL")
                            # sqlite3 legacy mode does not BEGIN for schema probes or DDL.
                            # Reserve the writer before create_all checks table existence.
                            await conn.exec_driver_sql("BEGIN IMMEDIATE")
                        else:
                            await conn.exec_driver_sql("SELECT pg_advisory_xact_lock(47632041)")
                        await conn.run_sync(metadata.create_all)
                except sa.exc.OperationalError as exc:
                    if not self.sqlite or attempt == 2 or "locked" not in str(exc.orig).lower():
                        raise
                    await asyncio.sleep(0.05 * (attempt + 1))
                else:
                    self.ready = True
                    return

    def offer(self, project: UUID, trace: Any) -> None:
        try:
            if self.pending.full():
                self.pending.get_nowait()
                self.pending.task_done()
                self.dropped += 1
            self.pending.put_nowait(
                dict(
                    project=str(project),
                    rid=str(trace.request_id),
                    stamp=int(trace.started_at.timestamp() * 1000000),
                    streamed=trace.streamed,
                    finished=trace.duration_ms is not None,
                    failed=bool(trace.error_code or (trace.status_code or 0) >= 400),
                    search=" ".join(
                        str(x).lower()
                        for x in (
                            trace.request_id,
                            trace.service_id,
                            trace.replica_id,
                            trace.logical_model_id,
                            trace.error_code,
                            trace.path,
                            trace.outcome,
                            trace.runtime,
                        )
                        if x
                    )[:512],
                    payload=trace.model_dump_json(),
                )
            )
            if self.writer is None or self.writer.done():
                self.writer = asyncio.create_task(self.run())
        except Exception:
            self.degraded = True
            self.dropped += 1

    def cutoff(self) -> int:
        return int((time.time() - self.ttl) * 1000000)

    async def store(self, batch: list[dict[str, Any]]) -> None:
        await self.ensure()
        # PostgreSQL cannot update the same key twice in one INSERT.
        latest = {}
        for row in batch:
            key = (row["project"], row["rid"])
            if key not in latest or row["finished"]:
                latest[key] = row
        async with self.engine.begin() as conn:
            if not self.sqlite:
                await conn.exec_driver_sql("SELECT pg_advisory_xact_lock(47632042)")
            if latest:
                ins = (sqlite_insert(records) if self.sqlite else pg_insert(records)).values(
                    list(latest.values())
                )
                await conn.execute(
                    ins.on_conflict_do_update(
                        index_elements=[c.project, c.rid],
                        set_={
                            k: ins.excluded[k] for k in ("finished", "failed", "search", "payload")
                        },
                        where=sa.and_(c.finished.is_(False), ins.excluded.finished.is_(True)),
                    )
                )
            await conn.execute(records.delete().where(c.stamp < self.cutoff()))
            # Enforce retention independently. Traffic in one project cannot
            # evict another project's history before its TTL.
            for project in sorted({key[0] for key in latest}):
                overflow = (
                    sa.select(c.rid)
                    .where(c.project == project)
                    .order_by(c.stamp.desc(), c.rid.desc())
                    .offset(self.capacity)
                )
                await conn.execute(
                    records.delete().where(c.project == project, c.rid.in_(overflow))
                )

    async def run(self) -> None:
        while True:
            batch = []
            try:
                batch.append(await asyncio.wait_for(self.pending.get(), 60))
                await asyncio.sleep(0.025)
                while not self.pending.empty() and len(batch) < 64:
                    batch.append(self.pending.get_nowait())
            except TimeoutError:
                pass
            try:
                async with asyncio.timeout(3):
                    await self.store(batch)
                self.degraded = False
            except Exception:
                self.degraded = True
                self.dropped += len(batch)
                await asyncio.sleep(0.5)
            finally:
                for _ in batch:
                    self.pending.task_done()

    async def read(
        self,
        project: UUID,
        limit: int,
        query: str = "",
        errors: bool = False,
        since: int = 0,
        until: int | None = None,
        before: str | None = None,
        stream: bool = False,
    ) -> tuple[list[str], str | None]:
        await self.ensure()
        stmt = sa.select(c.payload, c.stamp, c.rid).where(
            c.project == str(project), c.stamp >= max(self.cutoff(), since)
        )
        if query:
            stmt = stmt.where(c.search.contains(query.lower(), autoescape=True))
        if errors:
            stmt = stmt.where(c.failed.is_(True))
        if stream:
            stmt = stmt.where(c.streamed.is_(True))
        if until is not None:
            stmt = stmt.where(c.stamp < until)
        if before:
            stamp, rid = before.split(":", 1)
            stmt = stmt.where(sa.tuple_(c.stamp, c.rid) < (int(stamp), str(UUID(rid))))
        async with self.engine.connect() as conn:
            rows = (
                await conn.execute(stmt.order_by(c.stamp.desc(), c.rid.desc()).limit(limit + 1))
            ).all()
        cursor = f"{rows[limit - 1].stamp}:{rows[limit - 1].rid}" if len(rows) > limit else None
        return [row.payload for row in rows[:limit]], cursor

    async def close(self) -> None:
        if self.writer:
            try:
                await asyncio.wait_for(self.pending.join(), 4)
            except TimeoutError:
                self.degraded = True
            self.writer.cancel()
            await asyncio.gather(self.writer, return_exceptions=True)
        await self.engine.dispose()
