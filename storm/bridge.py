"""A private Mini scheduling and gateway context for one STORM run."""

import asyncio
import re
import time
from collections.abc import AsyncGenerator, Callable
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import TracebackType
from typing import Any, Self
from uuid import UUID, uuid4

import httpx

from api.errors import APIError
from api.observatory_gateway import GatewayTrace
from api.services.gateway import GatewayMetrics, GatewayService
from core.enums import WorkerStatus
from models.service import ReplicaStatus, ServiceReplica
from repositories.clock import database_utcnow
from repositories.services import ServiceRepository
from repositories.workers import WorkerRepository
from storm.bridge_store import TTL, Claim, RunDatabase, valid
from storm.bridge_stream import StreamError, observe

CHAT = "/v1/chat/completions"


class MiniBridge:
    def __init__(
        self, workspace: Path, emit: Callable[[str, dict[str, Any]], None], *, nodes: int = 2
    ) -> None:
        if type(nodes) is not int or nodes < 1:
            raise ValueError("positive node count required")
        self.workspace = workspace
        self._nodes = nodes
        self._emit = emit
        self._urls: dict[str, str] = {}
        self._active: dict[str, Claim] = {}
        self._isolated: dict[str, Claim] = {}
        self._offline: set[str] = set()
        self._sessions: dict[str, UUID] = {}
        self._draining: set[str] = set()
        self._inflight: dict[str, set[asyncio.Event]] = {}
        self._lock = asyncio.Lock()
        self._stop = asyncio.Event()
        self._used = False

    async def __aenter__(self) -> Self:
        if self._used:
            raise RuntimeError("each bridge owns exactly one run")
        self._used = True
        self._db = RunDatabase()
        self._client = httpx.AsyncClient(trust_env=False, follow_redirects=False)
        try:
            await self._db.initialize()
            self._gateway = GatewayService(
                self._db,
                self._client,
                GatewayMetrics(),
                request_timeout=60,
                connect_timeout=2,
                fallback_attempts=0,
            )
            self._ticker = asyncio.create_task(self._maintain())
        except BaseException:
            await self._client.aclose()
            await self._db.dispose()
            raise
        return self

    async def __aexit__(
        self,
        exc_type: type[BaseException] | None,
        exc: BaseException | None,
        tb: TracebackType | None,
    ) -> None:
        self._stop.set()
        try:
            try:
                await self._ticker
            finally:
                await self.sync({})
        finally:
            await self._client.aclose()
            await self._db.dispose()

    def _worker(self, name: str) -> str:
        if not re.fullmatch(r"r[1-9][0-9]{0,7}", name):
            raise ValueError("invalid replica id")
        return f"w{(int(name[1:]) - 1) % self._nodes + 1}"

    async def _probe(self, url: str) -> None:
        async with self._client.stream("GET", url + "/health", timeout=2) as response:
            if response.status_code != 200:
                raise RuntimeError("simulation endpoint not healthy")

    async def sync(self, endpoints: dict[str, str]) -> None:
        desired = endpoints.copy()
        for name, url in desired.items():
            self._worker(name)
            origin = re.fullmatch(r"http://127\.0\.0\.1:([1-9][0-9]{3,4})", url)
            if not origin or not 1024 <= int(origin[1]) <= 65535:
                raise ValueError("only explicit IPv4 loopback origins are allowed")
        if len(set(desired.values())) != len(desired):
            raise ValueError("each replica requires its own endpoint")
        async with self._lock:
            # Close admission first. Never hold a DB transaction while SSE drains.
            self._draining = {k for k, c in self._active.items() if desired.get(k) != c.url}
            try:
                pending = [event for k in self._draining for event in self._inflight.get(k, ())]
                for event in pending:
                    await event.wait()
                await self._apply(desired, set())
            finally:
                self._draining.clear()

    async def _apply(self, desired: dict[str, str], recovering: set[str]) -> None:
        recovered = self._isolated.keys() & recovering
        isolated = {k: v for k, v in self._isolated.items() if k in desired and k not in recovering}
        offline = self._offline - {self._worker(k) for k in recovering}
        eligible = {k for k in desired if k not in isolated and self._worker(k) not in offline}
        retained = {k: v for k, v in self._active.items() if k in eligible and desired[k] == v.url}
        removed = [v for k, v in self._active.items() if k not in retained]
        new = sorted(eligible - retained.keys())
        for name in new:
            await self._probe(desired[name])
        workers = {self._worker(k) for k in desired} - offline
        sessions = {k: v for k, v in self._sessions.items() if k in workers}
        async with self._db.session() as db, db.begin():
            for claim in removed:
                await self._db.retire(db, claim)
            for worker in self._sessions.keys() - workers:
                await WorkerRepository.set_status(
                    db, worker, WorkerStatus.OFFLINE, worker_session_id=self._sessions[worker]
                )
            for worker in sorted(workers - sessions.keys()):
                sessions[worker] = await self._db.register(db, worker)
            for name in new:
                worker = self._worker(name)
                retained[name] = await self._db.place(
                    db, name, desired[name], worker, sessions[worker]
                )
                previous = self._isolated.get(name)
                if previous and await ServiceRepository.renew_replica_lease(
                    db, **previous.owner, lease_expires_at=await database_utcnow(db) + TTL
                ):
                    raise RuntimeError("stale execution renewed after recovery")
        self._urls = desired
        self._sessions = sessions
        self._isolated = isolated
        self._offline = offline & {self._worker(k) for k in desired}
        self._active = retained
        for claim in removed:
            self._emit("lease", {**claim.evidence(), "action": "released"})
        for name in new:
            details = retained[name].evidence()
            self._emit(
                "placement", {**details, "synthetic_slot": f"sim-{name}", "policy": "pinned"}
            )
            self._emit(
                "lease", {**details, "action": "acquired", "starting_conflict_rejected": True}
            )
            if name in recovered:
                self._emit(
                    "lease", {**details, "action": "recovered", "old_renewal_rejected": True}
                )

    async def _maintain(self) -> None:
        while not self._stop.is_set():
            try:
                await asyncio.wait_for(self._stop.wait(), 5)
                return
            except TimeoutError:
                pass
            async with self._lock:
                async with self._db.session() as db, db.begin():
                    for worker, token in self._sessions.items():
                        if not await WorkerRepository.heartbeat(
                            db, worker, 0, worker_session_id=token
                        ):
                            raise RuntimeError("worker fenced")
                    for claim in self._active.values():
                        row = await db.get(ServiceReplica, claim.owner["replica_id"])
                        now = await database_utcnow(db)
                        if (
                            not row
                            or not valid(row, now)
                            or not await ServiceRepository.renew_replica_lease(
                                db, **claim.owner, lease_expires_at=now + TTL
                            )
                        ):
                            raise RuntimeError("execution no longer owns a current lease")

    async def fault(self, replica_id: str, kind: str) -> None:
        if kind not in {"heartbeat", "lease"}:
            raise ValueError("unsupported fault")
        # Do not strand a compressed lease between its commit and the reaper transaction.
        transition = asyncio.create_task(self._expire(replica_id, kind))
        try:
            await asyncio.shield(transition)
        except asyncio.CancelledError:
            await transition
            raise

    async def _expire(self, replica_id: str, kind: str) -> None:
        worker = self._worker(replica_id)
        async with self._lock:
            if replica_id not in self._active:
                return
            victims = {
                name: c
                for name, c in self._active.items()
                if name == replica_id or (kind == "heartbeat" and self._worker(name) == worker)
            }
            async with self._db.session() as db, db.begin():
                now = await database_utcnow(db)
                deadline = now
                for claim in victims.values():
                    rival = claim.owner.copy()
                    rival["execution_id"] = uuid4()
                    if await ServiceRepository.bind_replica_execution(
                        db, **rival, lease_expires_at=now + TTL
                    ):
                        raise RuntimeError("duplicate ownership accepted")
                    # A DB second may roll over between the read and renew calls. The private
                    # SQLite database shares this host clock. Only the DB reaper decides expiry.
                    deadline = max(deadline, datetime.now(UTC) + timedelta(milliseconds=150))
                    if not await ServiceRepository.renew_replica_lease(
                        db, **claim.owner, lease_expires_at=deadline
                    ):
                        raise RuntimeError("fault target lost ownership")
            for name in victims:
                del self._active[name]
            self._isolated.update(victims)
            if kind == "heartbeat":
                self._offline.add(worker)
                del self._sessions[worker]
            # SQLite CURRENT_TIMESTAMP has whole-second precision.
            async with asyncio.timeout(4):
                while True:
                    await asyncio.sleep(0.06)
                    async with self._db.session() as db, db.begin():
                        if await database_utcnow(db) <= deadline:
                            continue
                        if kind == "heartbeat":
                            for peer, token in self._sessions.items():
                                await WorkerRepository.heartbeat(
                                    db, peer, 0, worker_session_id=token
                                )
                            down = await WorkerRepository.mark_stale_offline(
                                db, offline_timeout_seconds=0.5
                            )
                            if worker not in down:
                                raise RuntimeError("unexpected heartbeat expiration")
                            # The cutoff may cross a second during the heartbeat batch.
                            for peer in set(down) - {worker}:
                                if not await WorkerRepository.heartbeat(
                                    db, peer, 0, worker_session_id=self._sessions[peer]
                                ):
                                    raise RuntimeError("peer session fenced")
                        await ServiceRepository.recover_expired_leases(db, limit=len(self._urls))
                        for claim in victims.values():
                            row = await db.get(ServiceReplica, claim.owner["replica_id"])
                            if not row or row.status != ReplicaStatus.LOST:
                                raise RuntimeError("lease was not recovered")
                            await self._db.retire(db, claim)
                        break
            for claim in victims.values():
                self._emit(
                    "lease",
                    {
                        **claim.evidence(),
                        "action": "expired",
                        "fault": kind,
                        "competing_claim_rejected": True,
                    },
                )

    async def recover(self, replica_id: str) -> None:
        worker = self._worker(replica_id)
        async with self._lock:
            names = (
                {k for k in self._urls if self._worker(k) == worker}
                if worker in self._offline
                else {replica_id}
            )
            await self._apply(self._urls, names)

    async def audit(self) -> dict[str, Any]:
        async with self._lock:
            report = await self._db.audit(self._active)
            report["isolated"] = len(self._isolated)
            report["ok"] = report["ok"] and not self._ticker.done()
            return report

    async def request(
        self, replica_id: str, payload: dict[str, Any], request_id: str, tenant: str
    ) -> dict[str, Any]:
        if not re.fullmatch(r"req-[0-9]{1,16}", request_id) or not re.fullmatch(
            r"tenant-[0-9]{1,16}", tenant
        ):
            raise ValueError("invalid synthetic request identifiers")
        worker = self._worker(replica_id)
        streamed = payload["stream"]
        trace = GatewayTrace(path=CHAT, streamed=streamed, runtime="fake")
        report: dict[str, Any] = {
            "status": 503,
            "ttft_ms": None,
            "itl_ms": [],
            "tokens": 0,
            "error": None,
            "trace_id": str(trace.request_id),
        }
        claim = self._active.get(replica_id)
        started = time.perf_counter()
        completed = asyncio.Event()
        admitted = self._inflight.setdefault(replica_id, set())

        async def revoked() -> bool:
            return self._active.get(replica_id) is not claim

        try:
            if (
                not claim
                or replica_id in self._draining
                or not await self._db.routable(claim)
                or self._active.get(replica_id) is not claim
                or replica_id in self._draining
            ):
                # Safe to re-route only here, before the Gateway was called.
                report.update(error="unavailable", not_forwarded=True)
                return report
            admitted.add(completed)
            body = {k: payload[k] for k in ("model", "messages", "max_tokens", "stream")}
            if streamed:
                body["stream_options"] = {"include_usage": True}
            result = await self._gateway.forward(
                project_id=self._db.project,
                public_model=replica_id,
                path=CHAT,
                payload=body,
                request_headers={"X-Storm-Request": request_id},
                stream_requested=streamed,
                client_disconnected=revoked,
                trace=trace,
            )
            try:
                await observe(result, report, started, streamed)
                if trace.error_code and result.stream is not None:
                    report.update(status=502, error=trace.error_code)
            finally:
                if isinstance(result.stream, AsyncGenerator):
                    await result.stream.aclose()
                if result.cleanup and trace.outcome == "pending":
                    await result.cleanup()
        except APIError as error:
            report.update(status=error.status_code, error=error.code)
        except StreamError as error:
            # Early parser rejection closes the iterator like a client disconnect.
            cause = trace.error_code if trace.outcome != "client_disconnect" else None
            report.update(status=502, error=cause or str(error))
        except asyncio.CancelledError:
            report.update(status=499, error="cancelled")
            raise
        finally:
            if (
                claim
                and completed in admitted
                and self._active.get(replica_id) is not claim
                and report["status"] != 499
            ):
                report.update(status=503, error="execution_revoked")
            admitted.discard(completed)
            completed.set()
            self._emit(
                "gateway",
                {
                    "replica_id": replica_id,
                    "worker_id": worker,
                    "request_id": request_id,
                    "tenant": tenant,
                    "trace_id": report["trace_id"],
                    "status": report["status"],
                    "error": report["error"],
                    "mini_replica_id": str(trace.replica_id) if trace.replica_id else None,
                    "execution_id": str(claim.owner["execution_id"]) if claim else None,
                    "usage": next((e.detail for e in trace.events if e.stage == "usage"), None),
                    "first_chunk_ms": trace.first_chunk_ms,
                    "first_text_ms": trace.first_token_ms,
                },
            )
        return report
