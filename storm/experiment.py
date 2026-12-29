"""One active run, one immutable load plan and one single-writer event sequence."""

from __future__ import annotations

import asyncio
import heapq
import sqlite3
import time
from datetime import UTC, datetime
from pathlib import Path
from uuid import uuid4

from core.event_journal import Event
from storm.archive import FORMAT, MAX_EVENTS, Archive, Record, digest, environment
from storm.atlas import load_jobs, replay, sanitized_csv
from storm.bridge import MiniBridge
from storm.config import WATCHDOG, Action, Config, Fault
from storm.fleet import Fleet
from storm.metrics import summarize
from storm.network import Network
from storm.router import choose
from storm.traffic import payload, plan


class Experiment:
    def __init__(
        self, config: Config, store: Archive, llmd: Path | None = None, toxi: Path | None = None
    ):
        self.store = store
        self.llmd = llmd
        self.toxi = toxi
        atlas = None
        if config.pattern == "atlas":
            jobs = load_jobs(config.atlas_csv)
            atlas = replay(
                jobs,
                nodes=config.nodes,
                slots=config.slots,
                speed=config.speed,
                policy=config.policy,
                limit=config.count,
            )
            if config.atlas_csv:
                config = config.model_copy(update={"atlas_csv": sanitized_csv(jobs)})
        self.config = config
        self.items = plan(config.model_dump(), atlas["jobs"] if atlas else None)
        if not self.items or self.items[-1]["arrival_ms"] > 120000:
            raise ValueError("请将到达计划控制在 120 秒以内, 可调高速率或回放倍速")
        self.run_id = uuid4().hex
        self.events: list[Record] = []
        self.batch: list[Event] = []
        self.rows: list[Record] = []
        self.fleet: Fleet | None = None
        self.started = 0.0
        self.paused_at = 0.0
        self.paused_duration = 0.0
        self.end: float | None = None
        self.observed_end: float | None = None
        self.status = "starting"
        self.error: str | None = None
        self.consistency: Record | None = None
        self.waiting: list[tuple[int, int, Record, float]] = []
        self.pending: set[asyncio.Task[None]] = set()
        self.controls: set[asyncio.Task[None]] = set()
        self.stop = asyncio.Event()
        self.changed = asyncio.Event()
        self.fault_no = 0
        self.truncated = False
        self.scaling: asyncio.Task[None] | None = None
        self.unapplied = 0
        self.scales = 0
        self.engine_receipts: dict[str, Record] = {}
        self.metadata: Record = dict(
            format=FORMAT,
            run_id=self.run_id,
            created_at=datetime.now(UTC).isoformat(),
            preset=config.preset,
            policy=config.policy,
            config=config.model_dump(),
            atlas=atlas,
            load_hash=digest(self.items),
            experiment_id=digest(self.items)[:20],
            environment=environment(),
            engine="llm-d" if llmd else "native",
            network="toxiproxy" if toxi else "native",
        )

    def elapsed(self) -> float:
        if self.end is not None:
            return self.end
        if not self.started:
            return 0.0
        return round(
            ((self.paused_at or time.perf_counter()) - self.started - self.paused_duration) * 1000,
            3,
        )

    def observation_ms(self) -> float:
        # Pausing stops new arrivals, not requests already inside the Gateway.
        if self.observed_end is not None:
            return self.observed_end
        return round((time.perf_counter() - self.started) * 1000, 3) if self.started else 0.0

    def freeze_clock(self) -> None:
        self.end = self.elapsed()
        self.observed_end = self.observation_ms()

    def emit(self, kind: str, detail: Record) -> None:
        if len(self.events) >= MAX_EVENTS:
            self.truncated = True
            self.stop.set()
            return
        seq = len(self.events) + 1
        at = datetime.now(UTC)
        observation = dict(
            seq=seq, at_ms=self.elapsed(), kind=kind, detail=detail, observed_at=at.isoformat()
        )
        if kind == "engine":
            self.engine_receipts[detail["request_id"]] = detail
        self.events.append(observation)
        self.batch.append(Event(self.run_id, kind, str(seq), at, observation))

    def sample(self) -> Record:
        elapsed = self.elapsed()
        observed = self.observation_ms()
        # stdout telemetry may follow the HTTP response. Join without mutating
        # the original request event, which may already have been committed.
        rows = [
            {
                **row,
                "engine_queue_ms": self.engine_receipts[row["request_id"]].get("engine_queue_ms"),
            }
            if row.get("request_id") in self.engine_receipts
            else row
            for row in self.rows
        ]
        return dict(
            elapsed_ms=elapsed,
            observation_ms=observed,
            replicas=self.fleet.samples() if self.fleet else [],
            waiting=len(self.waiting),
            inflight=len(self.pending),
            metrics=summarize(rows, observed, self.config.sla_ms),
        )

    def state(self) -> Record:
        sample = self.sample()
        return dict(
            **self.metadata,
            status=self.status,
            elapsed_ms=sample["elapsed_ms"],
            observation_ms=sample["observation_ms"],
            metrics=sample["metrics"],
            sample=sample,
            error=self.error,
            consistency=self.consistency,
            watermark=len(self.events),
        )

    async def flush(self) -> None:
        batch = self.batch[:]
        state = self.state()
        await asyncio.to_thread(self.store.flush, state, batch)
        del self.batch[: len(batch)]

    def _inject(self, spec: Fault) -> None:
        assert self.fleet
        if self.scaling and not self.scaling.done():
            raise ValueError("正在变更容量")
        targets = self.fleet.targets(spec)
        if self.fault_no >= 32:
            raise ValueError("故障次数达到本轮上限")
        self.fault_no += 1
        fid = f"fault-{self.fault_no}"
        before = self.fleet.samples()
        for replica in targets:
            replica.faults[fid] = spec.kind
        self.controls.add(asyncio.create_task(self.fleet.inject(spec, fid, targets, before)))

    def action(self, act: Action) -> None:
        if act.action == "stop" and self.status in ("starting", "running", "paused", "stopping"):
            if self.paused_at:
                self.paused_duration += time.perf_counter() - self.paused_at
                self.paused_at = 0
            self.status = "stopping"
            self.stop.set()
        elif act.action == "pause" and self.status == "running":
            self.paused_at = time.perf_counter()
            self.status = "paused"
        elif act.action == "resume" and self.status == "paused":
            self.paused_duration += time.perf_counter() - self.paused_at
            self.paused_at = 0
            self.status = "running"
        elif act.action == "inject" and self.status == "running" and act.kind and act.replica_id:
            self._inject(
                Fault(kind=act.kind, replica_id=act.replica_id, duration_ms=act.duration_ms)
            )
        elif act.action == "scale" and self.status == "running" and act.replicas and self.fleet:
            if (
                self.config.nodes * act.replicas > 12
                or self.controls
                or self.scales >= 10
                or any(r.faults for r in self.fleet.members.values())
            ):
                raise ValueError("请检查总副本上限及进行中的操作")
            self.scales += 1
            self.scaling = asyncio.create_task(self.fleet.scale(act.replicas))
            self.controls.add(self.scaling)
        else:
            raise ValueError("当前状态或参数不允许此操作")
        self.emit("action", act.model_dump(exclude_none=True))
        self.changed.set()

    async def _send(self, item: Record, arrived: float) -> None:
        assert self.fleet
        key = item["request_id"]
        stamp = time.perf_counter()
        dispatch_ms = self.elapsed()
        queue_ms = dispatch_ms - arrived
        link = {k: item[k] for k in ("request_id", "job_id", "tenant", "priority")}
        cancelled = False
        excluded = None
        for attempt in (1, 2):
            result: Record = dict(
                status=429, error="queue_full", tokens=0, ttft_ms=None, itl_ms=[], trace_id=None
            )
            samples = [r for r in self.fleet.samples() if r["replica_id"] != excluded]
            rid, candidates, reason = choose(samples, self.config.policy)
            replica = self.fleet.members.get(rid) if rid else None
            link.update(replica_id=rid, worker_id=replica.worker if replica else None)
            self.emit(
                "route",
                dict(
                    **link,
                    candidates=candidates,
                    policy=self.config.policy,
                    reason=reason,
                    actor="storm",
                    attempt=attempt,
                    excluded=excluded,
                ),
            )
            if not rid or not replica:
                if not any(r["status"] == "ready" for r in samples):
                    result.update(status=503, error="no_route")
                break
            replica.busy += 1
            try:
                remaining = self.config.timeout_ms / 1000 - (time.perf_counter() - stamp)
                if remaining <= 0:
                    raise TimeoutError
                async with asyncio.timeout(remaining):
                    result = await self.fleet.bridge.request(
                        rid, payload(item), key, item["tenant"]
                    )
            except TimeoutError:
                result.update(status=504, error="timeout")
                break
            except asyncio.CancelledError:
                result.update(status=499, error="cancelled")
                cancelled = True
                break
            finally:
                replica.busy -= 1
                if result["status"] == 200 and not result["error"]:
                    replica.completed += 1
            if attempt == 2 or not result.get("not_forwarded"):
                break
            excluded = rid
            self.emit("retry", dict(**link, reason="before_forward", trace_id=result["trace_id"]))
        elapsed = queue_ms + (time.perf_counter() - stamp) * 1000
        intervals = result["itl_ms"]
        tpot = sum(intervals) / len(intervals) if intervals else None
        receipt = self.engine_receipts.get(key, {})
        row = {
            **link,
            **result,
            "attempts": attempt,
            "queue_ms": round(queue_ms, 3),
            "e2e_ms": round(elapsed, 3),
            "tpot_ms": tpot,
            "engine_queue_ms": receipt.get("engine_queue_ms"),
            "planned_ms": item["arrival_ms"],
            "client_started_ms": dispatch_ms,
        }
        self.rows.append(row)
        self.emit("request", row)
        self.changed.set()
        if cancelled:
            raise asyncio.CancelledError

    def drain_done(self) -> None:
        for group in (self.pending, self.controls):
            for task in list(group):
                if task.done():
                    group.remove(task)
                    task.result()

    async def _drive(self) -> None:
        assert self.fleet
        await self.fleet.scale(self.config.replicas)
        if self.stop.is_set():
            return
        self.started = time.perf_counter()
        self.status = "running"
        self.emit("run", {"status": self.status})
        faults = sorted(self.config.faults, key=lambda f: f.at_ms)
        i = j = 0
        next_sample = 0.0
        while not self.stop.is_set():
            self.changed.clear()
            self.drain_done()
            now = self.elapsed()
            if not self.paused_at:
                while i < len(self.items) and self.items[i]["arrival_ms"] <= now:
                    item = self.items[i]
                    heapq.heappush(self.waiting, (-item["priority"], i, item, now))
                    self.emit(
                        "arrival", dict(item, dispatch_lag_ms=round(now - item["arrival_ms"], 3))
                    )
                    i += 1
                while j < len(faults) and faults[j].at_ms <= now:
                    try:
                        self._inject(faults[j])
                    except ValueError as exc:
                        self.unapplied += 1
                        self.emit("fault_rejected", dict(**faults[j].model_dump(), reason=str(exc)))
                    j += 1
                while self.waiting and len(self.pending) < self.config.concurrency:
                    _, _, item, observed = heapq.heappop(self.waiting)
                    self.pending.add(asyncio.create_task(self._send(item, observed)))
                if (
                    i == len(self.items)
                    and j == len(faults)
                    and not self.pending
                    and not self.controls
                    and not self.waiting
                ):
                    return
            if time.perf_counter() >= next_sample:
                self.emit("sample", self.sample())
                await self.flush()
                next_sample = time.perf_counter() + 0.4
            try:
                delay = 0.05
                if not self.paused_at and i < len(self.items):
                    delay = min(
                        delay, max(0.001, (self.items[i]["arrival_ms"] - self.elapsed()) / 1000)
                    )
                await asyncio.wait_for(self.changed.wait(), timeout=delay)
            except TimeoutError:
                pass

    async def _finish(self) -> None:
        assert self.fleet
        tasks = self.controls | self.pending
        for task in tasks:
            task.cancel()
        await asyncio.gather(*tasks, return_exceptions=True)
        self.controls.clear()
        self.pending.clear()
        abandoned = [item["request_id"] for _, _, item, _ in self.waiting]
        self.waiting.clear()
        checked: Record = {}
        try:
            if abandoned:
                self.emit("abandoned", dict(request_ids=abandoned, count=len(abandoned)))
            self.emit("sample", self.sample())
            checked = await self.fleet.bridge.audit()
        finally:
            cleanup = await self.fleet.close()
            self.consistency = {"final": checked, **cleanup}
        keys = {row["request_id"] for row in self.rows}
        released = cleanup["released"]
        cleared = (
            released.get("ok")
            and not released["active_leases"]
            and not released.get("active_requests")
            and not cleanup["cleanup_errors"]
            and not cleanup["live_processes"]
        )
        ok = (
            cleared
            and not self.truncated
            and not self.unapplied
            and checked.get("ok")
            and not checked["active_requests"]
            and checked["active_leases"] == len(self.fleet.members)
            and not cleanup["telemetry_errors"]
            and cleanup["injected"] == cleanup["recovered"]
            and len(keys) == len(self.items) == len(self.rows)
        )
        self.consistency.update(
            ok=bool(ok),
            cleared=bool(cleared),
            rejected_faults=self.unapplied,
            truncated=self.truncated,
            abandoned=len(abandoned),
            unique_requests=len(keys),
            planned=len(self.items),
        )
        self.emit("consistency", self.consistency)

    async def execute(self) -> None:
        try:
            async with (
                Network(self.toxi, seed=self.config.seed) as network,
                MiniBridge(
                    self.store.root / self.run_id, self.emit, nodes=self.config.nodes
                ) as bridge,
            ):
                self.fleet = Fleet(self.config, bridge, network, self.llmd, self.emit)
                try:
                    async with asyncio.timeout(WATCHDOG):
                        await self._drive()
                finally:
                    self.freeze_clock()
                    self.status = "stopping"
                    await self._finish()
            if self.truncated:
                self.status = "failed"
                self.error = "事件容量已满, 仅保留截止前的观测"
            elif self.stop.is_set() and self.consistency and self.consistency["cleared"]:
                self.status = "stopped"
            elif self.consistency and self.consistency["ok"]:
                self.status = "completed"
            else:
                self.status = "failed"
                self.error = "最终一致性检查未通过"
        except asyncio.CancelledError:
            self.status = "interrupted"
            self.error = "进程关闭"
            raise
        except Exception as exc:
            self.status = "failed"
            self.error = (
                "实验超过 180 秒限制"
                if isinstance(exc, TimeoutError)
                else f"实验中止 ({type(exc).__name__})"
            )
        finally:
            self.freeze_clock()
            if len(self.events) < MAX_EVENTS:
                self.emit("run", dict(status=self.status, error=self.error))
            try:
                await self.flush()
            except (OSError, ValueError, sqlite3.Error):
                # Keep other histories available. A restart can only recover the
                # previous committed checkpoint and must mark it interrupted.
                self.status = "failed"
                self.error = "归档写入失败。本次结果未封存。请检查磁盘空间及权限。"
                self.store.quarantine(self.run_id)
                self.emit("run", dict(status=self.status, error=self.error))
