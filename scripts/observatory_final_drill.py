"""Disposable Docker-only release checks. Run via observatory_drill.sh incident or partition."""

import asyncio
import os
import sys
import time
import uuid
from datetime import datetime
from pathlib import Path

from sqlalchemy import func, select

from api.services.outbox import OutboxDispatcher
from core.redis import EVENT_STREAM, READY_STREAM, RedisQueue
from models.outbox import OutboxEvent
from models.usage import UsageLedger
from scripts.observatory_evidence_drill import (
    DATABASE,
    REDIS,
    Database,
    DecisionRecorder,
    _publish,
    client,
    isolated,
    scheduler,
    submit,
)
from scripts.review_orphans import review


async def orphan(db: Database) -> None:
    from scripts.observatory_evidence_drill import initialize

    await initialize(db)
    ids = []
    async with db.session() as s, s.begin():
        for ts in ("2026-12-29T06:13:29.861094+00:00", "2026-12-29T06:13:30.234917+00:00"):
            sid = uuid.uuid4()
            eid = uuid.uuid4()
            ids.append(str(eid))
            s.add(
                OutboxEvent(
                    id=eid,
                    aggregate_type="service",
                    aggregate_id=sid,
                    event_type="service.reconcile",
                    created_at=datetime.fromisoformat(ts),
                    payload={
                        "reason": "created",
                        "generation": 1,
                        "service_id": str(sid),
                        "project_id": str(uuid.uuid4()),
                    },
                )
            )
    q = RedisQueue(REDIS)
    d = OutboxDispatcher(db, q)
    for action in ("inspect", "quarantine", "restore"):
        assert (
            await review(
                "postgresql://postgres@drill-db:5432/drill", action, Path("/tmp/incident.json")
            )
            == 2
        )
        if action == "quarantine":
            assert await d.dispatch_once() == 0
            assert await q.client.xlen(EVENT_STREAM) == 0
    assert await d.dispatch_once() == 2
    assert await d.dispatch_once() == 0
    assert await q.client.xlen(READY_STREAM) == 0
    assert sorted(e["event_id"] for _, e in await q.client.xrange(EVENT_STREAM)) == sorted(ids)
    async with db.session() as s:
        assert not await s.scalar(select(func.count()).select_from(UsageLedger))
        assert all(
            x.processed_at and not x.attempts and not x.last_error
            for x in (await s.scalars(select(OutboxEvent))).all()
        )
    await q.client.aclose()
    print("incident restore verified, dispatch 2 then 0, ready=0 ledger=0")


async def run(role: str) -> None:
    isolated()
    db = Database(DATABASE)
    if role == "init":
        await orphan(db)
        await db.dispose()
        return
    if role == "seed":
        await _publish(db)
        await db.dispose()
        return
    rec = DecisionRecorder(redis_url=REDIS)
    engine = scheduler(db, role, rec)
    samples = []
    for i in range(33 if role == "partition" else 1):
        task = await submit(db)
        start = time.perf_counter()
        assert (await engine.run_once()).placed
        if role == "abort":
            print(task, flush=True)
            os._exit(23)
        if i >= 3:
            samples.append(1000 * (time.perf_counter() - start))
    if role == "partition":
        from scripts.observatory_metrics import report

        report("partition", samples)
    rec.close()
    if role == "return":
        reader = DecisionRecorder(redis_url=REDIS)
        async with client(db, reader) as api:
            for t, available in ((uuid.UUID(sys.argv[2]), False), (task, True)):
                r = await api.get(f"/api/v1/observatory/tasks/{t}/decisions")
                assert (r.json()["items"][0]["snapshot"] is not None) == available
        reader.close()
        print("Committed attempt retained after process exit, snapshot gap honest, restored")
    await db.dispose()


if __name__ == "__main__":
    asyncio.run(run(sys.argv[1]))
