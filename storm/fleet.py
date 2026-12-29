"""The only mutation boundary for experiment-owned workers, proxies and leases."""

from __future__ import annotations

import asyncio
import time
from pathlib import Path
from typing import Any

import httpx

from storm.bridge import MiniBridge
from storm.config import NETWORK, Config, Fault
from storm.network import Network
from storm.replica import Emit, Replica


class Fleet:
    def __init__(
        self, config: Config, bridge: MiniBridge, network: Network, llmd: Path | None, emit: Emit
    ):
        self.config = config
        self.bridge = bridge
        self.network = network
        self.llmd = llmd
        self.emit = emit
        self.members: dict[str, Replica] = {}
        self.lock = asyncio.Lock()
        self.retired_errors = 0
        self.recoveries = 0
        self.pending_health: dict[str, list[tuple[dict[str, Any], float, float]]] = {}
        self.injected = 0

    def endpoints(self) -> dict[str, str]:
        return {r.rid: r.url for r in self.members.values() if r.url}

    def samples(self) -> list[dict[str, Any]]:
        return [r.sample() for r in self.members.values()]

    async def _open(self, r: Replica) -> None:
        port = await r.start(self.llmd)
        r.url = await self.network.attach(r.rid, port)

    async def scale(self, replicas: int) -> None:
        total = self.config.nodes * replicas
        async with self.lock:
            previous = len(self.members)
            if not 1 <= replicas <= 3 or total > 12:
                raise ValueError("最多 12 个副本")
            if any(r.faults for r in self.members.values()):
                raise ValueError("请等待故障恢复后扩缩容")
            if total == previous:
                return
            if total < previous:
                drop = list(self.members.values())[total:]
                for r in drop:
                    r.status = "offline"
                await self.bridge.sync({r.rid: r.url for r in list(self.members.values())[:total]})
                for r in drop:
                    await self.network.detach(r.rid)
                    await r.stop()
                    self.retired_errors += r.telemetry_errors
                    self.members.pop(r.rid)
            else:
                additions = []
                for n in range(previous + 1, total + 1):
                    worker = (n - 1) % self.config.nodes + 1
                    profile = self.config.profile
                    if profile == "mixed":
                        profile = "balanced" if worker % 2 else "fast"
                    r = Replica(
                        f"r{n}",
                        f"w{worker}",
                        profile,
                        self.config.slots,
                        self.config.seed + n,
                        self.emit,
                    )
                    self.members[r.rid] = r
                    additions.append(r)

                # Keep new workers out of the routing table until their leases commit.
                async def prepare(item: Replica) -> None:
                    item.faults["provision"] = "node"
                    await self._open(item)

                async with asyncio.TaskGroup() as tasks:
                    for r in additions:
                        tasks.create_task(prepare(r))
                await self.bridge.sync(self.endpoints())
                for r in additions:
                    r.faults.pop("provision")
            self.emit("scale", dict(previous=previous, replicas=replicas, total=total))

    def targets(self, spec: Fault) -> list[Replica]:
        target = self.members.get(spec.replica_id)
        if not target:
            raise ValueError("目标副本已下线")
        affected = [target]
        if spec.kind in ("heartbeat", "node"):
            affected = [r for r in self.members.values() if r.worker == target.worker]
        for r in affected:
            if r.status != "ready" or (
                r.faults and (spec.kind not in NETWORK or not set(r.faults.values()) <= NETWORK)
            ):
                raise ValueError("该目标正在恢复或已有互斥故障")
        return affected

    async def inject(
        self, spec: Fault, fid: str, targets: list[Replica], before: list[dict[str, Any]]
    ) -> None:
        started = time.perf_counter()
        async with self.lock:
            target = self.members[spec.replica_id]
            detail = dict(
                fault_id=fid,
                kind=spec.kind,
                replica_id=target.rid,
                worker_id=target.worker,
                affected=[r.rid for r in targets],
            )
            self.emit("baseline", dict(**detail, audit=await self.bridge.audit(), replicas=before))
            self.emit(
                "fault",
                dict(
                    **detail,
                    duration_ms=spec.duration_ms,
                    backend=self.network.backend if spec.kind in NETWORK else "local",
                ),
            )
            self.injected += 1
            if spec.kind in NETWORK:
                await self.network.inject(target.rid, fid, spec.kind)
            elif spec.kind in ("heartbeat", "lease"):
                await self.bridge.fault(target.rid, spec.kind)
            else:
                # Admission was closed by marking the affected replicas. Crash really kills
                # the child. Node loss tears down every listener on the worker.
                for r in targets:
                    await self.network.detach(r.rid)
                    await r.stop(crash=True)
                await self.bridge.sync(self.endpoints())
        await asyncio.sleep(spec.duration_ms / 1000)
        recovery = time.perf_counter()
        async with self.lock:
            if spec.kind in NETWORK:
                await self.network.heal(target.rid, fid)
            elif spec.kind in ("heartbeat", "lease"):
                await self.bridge.recover(target.rid)
            else:
                for r in targets:
                    await self._open(r)
                await self.bridge.sync(self.endpoints())
            verified = True
            for r in targets:
                if len(r.faults) == 1:
                    async with httpx.AsyncClient(trust_env=False, timeout=3) as client:
                        response = await client.get(r.url + "/health")
                        response.raise_for_status()
                else:
                    verified = False
                r.faults.pop(fid)
            audit = await self.bridge.audit()
            if not verified or not audit["ok"]:
                # Another network fault still owns this route. Removing one
                # impairment is observable, but does not establish recovery.
                if not audit["ok"]:
                    # A failed ownership audit ends this group. A later fault
                    # must never confirm a different generation's recovery.
                    self.pending_health.pop(target.rid, None)
                else:
                    self.pending_health.setdefault(target.rid, []).append(
                        (detail, started, recovery)
                    )
                self.emit("heal", dict(**detail, verified=False, audit=audit))
                return

            pending = self.pending_health.pop(target.rid, [])
            pending.append((detail, started, recovery))
            confirmed_at = time.perf_counter()
            for original, began, released in pending:
                self.recoveries += 1
                self.emit(
                    "recovery",
                    dict(
                        **original,
                        verified=True,
                        confirmed=[original["fault_id"]],
                        recovery_ms=round((confirmed_at - released) * 1000, 3),
                        impact_ms=round((confirmed_at - began) * 1000, 3),
                        audit=audit,
                    ),
                )

    async def close(self) -> dict[str, Any]:
        """Attempt every cleanup path, even after a failed start or failed sidecar."""
        errors = []
        final: dict[str, Any] = {}
        try:
            await self.bridge.sync({})
            final = await self.bridge.audit()
        except Exception as exc:
            errors.append(type(exc).__name__)
        for r in self.members.values():
            try:
                await self.network.detach(r.rid)
            except Exception as exc:
                errors.append(type(exc).__name__)
        results = await asyncio.gather(
            *(r.stop() for r in self.members.values()), return_exceptions=True
        )
        errors.extend(
            type(result).__name__ for result in results if isinstance(result, BaseException)
        )
        loss = self.retired_errors + sum(r.telemetry_errors for r in self.members.values())
        return dict(
            released=final,
            cleanup_errors=errors,
            telemetry_errors=loss,
            live_processes=sum(r.process is not None for r in self.members.values()),
            injected=self.injected,
            recovered=self.recoveries,
        )
