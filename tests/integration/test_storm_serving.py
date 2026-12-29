"""PostgreSQL fences between STORM placement, lease recovery and Gateway release."""

import asyncio
from datetime import timedelta
from uuid import uuid4

import httpx
import pytest
from sqlalchemy import delete, select

from api.observatory_gateway import GatewayTrace
from api.services.gateway import GatewayForwardResult, GatewayMetrics, GatewayService
from core.database import Database
from models.identity import Project
from models.outbox import OutboxEvent
from models.service import ModelService, ReplicaHealth, ReplicaStatus, ServiceReplica
from models.usage import ServingRequestUsage
from models.worker import Worker
from repositories.clock import database_utcnow
from repositories.quotas import QuotaRepository
from repositories.services import ServiceRepository
from storm.bridge_store import TTL, Claim, Owner, RunDatabase

pytestmark = [pytest.mark.integration, pytest.mark.live]


class _PostgresRun(RunDatabase):
    """Borrow the migrated live fixture, leaving all engine lifecycle to that fixture."""

    def __init__(self, database: Database) -> None:
        self.engine = database.engine
        self.session_factory = database.session_factory
        self.project = uuid4()


async def _open_stream(
    gateway: GatewayService, run: _PostgresRun, trace: GatewayTrace
) -> GatewayForwardResult:
    async def connected() -> bool:
        return False

    result = await gateway.forward(
        project_id=run.project,
        public_model="r1",
        path=trace.path,
        payload={"model": "r1", "stream": True, "messages": [{"role": "user", "content": "sim"}]},
        request_headers={},
        stream_requested=True,
        client_disconnected=connected,
        trace=trace,
    )
    assert result.stream is not None and result.status_code == 200
    return result


async def _replace(run: _PostgresRun, old: Claim) -> Owner:
    worker = old.owner["worker_id"]
    async with run.session() as session, session.begin():
        assert await ServiceRepository.renew_replica_lease(
            session,
            **old.owner,
            lease_expires_at=await database_utcnow(session) + timedelta(milliseconds=10),
        )
    # PostgreSQL CURRENT_TIMESTAMP advances on the next transaction.
    await asyncio.sleep(0.05)
    async with run.session() as session, session.begin():
        recovery = await ServiceRepository.recover_expired_leases(session, limit=1)
        assert recovery.replicas_lost == 1
        previous = await session.get(ServiceReplica, old.owner["replica_id"])
        assert previous and previous.status == ReplicaStatus.LOST and previous.active_requests == 0
        token = await run.register(session, worker)
        service = await ServiceRepository.get(
            session, old.service, project_id=run.project, for_update=True
        )
        assert service
        await ServiceRepository.reconcile_locked(session, service)
        rows = await ServiceRepository.list_replicas(session, service.id)
        (replacement,) = [r for r in rows if r.status == ReplicaStatus.PENDING]

    # Both contenders have real open transactions before either takes the worker lock.
    ready = asyncio.Barrier(2)

    async def contend() -> Owner | None:
        owner = Owner(
            worker_id=worker,
            worker_session_id=token,
            generation=replacement.generation,
            replica_id=replacement.id,
            execution_id=uuid4(),
        )
        async with run.session() as session, session.begin():
            expires = await database_utcnow(session) + TTL
            await ready.wait()
            accepted = await ServiceRepository.bind_replica_execution(
                session, **owner, lease_expires_at=expires
            )
            return owner if accepted else None

    async with asyncio.timeout(10):
        results = await asyncio.gather(contend(), contend())
    (winner,) = [owner for owner in results if owner]
    assert winner["execution_id"] != old.owner["execution_id"]
    async with run.session() as session, session.begin():
        expires = await database_utcnow(session) + TTL
        stale = winner.copy()
        stale["worker_session_id"] = old.owner["worker_session_id"]
        assert not await ServiceRepository.renew_replica_lease(
            session, **stale, lease_expires_at=expires
        )
        assert await ServiceRepository.renew_replica_lease(
            session, **winner, lease_expires_at=expires
        )
        assert await ServiceRepository.mark_replica_running(session, **winner, endpoint_url=old.url)
        assert await ServiceRepository.record_replica_health(
            session, **winner, health=ReplicaHealth.HEALTHY
        )
    return winner


async def test_late_gateway_cleanup_after_contended_lease_recovery(live_database: Database) -> None:
    run = _PostgresRun(live_database)
    worker = f"storm-{run.project.hex}"
    old = GatewayTrace(path="/v1/chat/completions", streamed=True, runtime="fake")
    new = GatewayTrace(path=old.path, streamed=True, runtime="fake")

    def upstream(request: httpx.Request) -> httpx.Response:
        assert request.url.host == "storm.invalid"
        return httpx.Response(
            200,
            headers={"content-type": "text/event-stream"},
            content=(
                b'data: {"choices":[{"delta":{"content":"sim"}}]}\n\n'
                b'data: {"choices":[],"usage":{"prompt_tokens":1,'
                b'"completion_tokens":1,"total_tokens":2}}\n\n'
                b"data: [DONE]\n\n"
            ),
        )

    try:
        async with run.session() as session, session.begin():
            session.add(Project(id=run.project, name="STORM concurrency", slug=worker))
            await session.flush()
            await QuotaRepository.initialize(session, project_id=run.project)
            token = await run.register(session, worker)
            claim = await run.place(session, "r1", "http://storm.invalid:8000", worker, token)

        async with httpx.AsyncClient(
            transport=httpx.MockTransport(upstream), trust_env=False
        ) as client:
            gateway = GatewayService(
                run,
                client,
                GatewayMetrics(),
                request_timeout=30,
                endpoint_host_allowlist=("storm.invalid",),
                fallback_attempts=0,
            )
            first = await _open_stream(gateway, run, old)
            assert old.replica_id == claim.owner["replica_id"] and first.cleanup
            winner = await _replace(run, claim)
            second = await _open_stream(gateway, run, new)
            assert new.replica_id == winner["replica_id"] and second.stream
            # A duplicate disconnect callback from the old stream must leave the new owner alone.
            await asyncio.gather(first.cleanup(), first.cleanup())
            assert any(e.stage == "release" and e.detail == "fence_rejected" for e in old.events)
            async with run.session() as session:
                current = await session.get(ServiceReplica, new.replica_id)
                assert current and current.active_requests == 1
            assert b"[DONE]" in b"".join([chunk async for chunk in second.stream])
        async with run.session() as session:
            current = await session.get(ServiceReplica, new.replica_id)
            assert current and current.active_requests == 0
            entries = list(
                await session.scalars(
                    select(ServingRequestUsage).where(ServingRequestUsage.project_id == run.project)
                )
            )
            assert len(entries) == 2
            usage = {e.request_id: e for e in entries}
            assert usage[old.request_id].replica_id == old.replica_id
            assert usage[old.request_id].outcome == "client_disconnect"
            assert usage[old.request_id].total_tokens is None
            assert usage[new.request_id].replica_id == new.replica_id
            assert usage[new.request_id].outcome == "success"
            assert usage[new.request_id].total_tokens == 2
    finally:
        async with run.session() as session, session.begin():
            services = select(ModelService.id).where(ModelService.project_id == run.project)
            replicas = select(ServiceReplica.id).where(ServiceReplica.service_id.in_(services))
            await session.execute(
                delete(OutboxEvent).where(
                    OutboxEvent.aggregate_id.in_(services.union_all(replicas))
                )
            )
            await session.execute(
                delete(ServingRequestUsage).where(ServingRequestUsage.project_id == run.project)
            )
            await session.execute(
                delete(ModelService).where(ModelService.project_id == run.project)
            )
            await session.execute(delete(Project).where(Project.id == run.project))
            await session.execute(delete(Worker).where(Worker.id == worker))
