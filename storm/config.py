"""Limits apply to interactive edits, scheduled actions and replay alike."""

from __future__ import annotations

from typing import Any, Literal, Self, get_args

from pydantic import BaseModel, ConfigDict, Field, model_validator

FaultKind = Literal[
    "latency",
    "jitter",
    "bandwidth",
    "disconnect",
    "timeout",
    "reset",
    "crash",
    "heartbeat",
    "node",
    "lease",
]
NETWORK = frozenset(get_args(FaultKind)[:6])
WATCHDOG = 180


class Strict(BaseModel):
    model_config = ConfigDict(extra="forbid", strict=True, allow_inf_nan=False)


class Fault(Strict):
    at_ms: int = Field(default=0, ge=0, le=100_000)
    kind: FaultKind
    replica_id: str = Field(pattern=r"^r([1-9]|1[0-2])$")
    duration_ms: int = Field(default=2000, ge=200, le=15_000)


class Config(Strict):
    preset: str = Field(default="01", pattern=r"^(0[1-9]|10)$")
    seed: int = Field(default=42, ge=0, le=2**31 - 1)
    nodes: int = Field(default=2, ge=1, le=6)
    replicas: int = Field(default=1, ge=1, le=3)
    slots: int = Field(default=2, ge=1, le=8)
    profile: Literal["balanced", "fast", "mixed"] = "mixed"
    policy: Literal["pack", "spread"] = "spread"
    pattern: Literal["constant", "poisson", "burst", "step", "mixed", "atlas"] = "constant"
    count: int = Field(default=32, ge=1, le=200)
    rate: float = Field(default=4, ge=0.5, le=50)
    concurrency: int = Field(default=8, ge=1, le=32)
    input_tokens: int = Field(default=64, ge=1, le=2048)
    output_tokens: int = Field(default=20, ge=1, le=256)
    tenants: int = Field(default=1, ge=1, le=4)
    stream: bool = True
    sla_ms: int = Field(default=800, ge=50, le=30_000)
    timeout_ms: int = Field(default=3000, ge=100, le=30_000)
    speed: float = Field(default=128, ge=0.1, le=1_000_000)
    faults: list[Fault] = Field(default_factory=list, max_length=16)
    atlas_csv: str | None = Field(default=None, max_length=131072)

    @model_validator(mode="after")
    def consistent(self) -> Self:
        if self.nodes * self.replicas > 12:
            raise ValueError("每个实验最多 12 个副本")
        if self.atlas_csv is not None and (
            self.pattern != "atlas"
            or not self.atlas_csv.strip()
            or len(self.atlas_csv.encode("utf8")) > 131072
        ):
            raise ValueError("自定义 PAI 数据应为不超过 128 KiB 的非空 CSV")
        for fault in self.faults:
            if int(fault.replica_id[1:]) > self.nodes * self.replicas:
                raise ValueError("故障目标不在初始集群")
        reservations: dict[int, list[Fault]] = {}
        for f in sorted(self.faults, key=lambda x: x.at_ms):
            rid = int(f.replica_id[1:]) - 1
            targets = (
                range(rid % self.nodes, self.nodes * self.replicas, self.nodes)
                if (f.kind in ("node", "heartbeat"))
                else (rid,)
            )
            for target in targets:
                previous = reservations.setdefault(target, [])
                if any(
                    g.at_ms + g.duration_ms > f.at_ms
                    and (g.kind not in NETWORK or f.kind not in NETWORK)
                    for g in previous
                ):
                    raise ValueError("同一副本存在互斥故障时间窗")
                previous.append(f)
        return self


class Action(Strict):
    action: Literal["pause", "resume", "stop", "inject", "scale"]
    kind: FaultKind | None = None
    replica_id: str | None = Field(default=None, pattern=r"^r([1-9]|1[0-2])$")
    duration_ms: int = Field(default=2000, ge=200, le=15000)
    replicas: int | None = Field(default=None, ge=1, le=3)


def presets() -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []

    def scenario(name: str, description: str, **updates: Any) -> None:
        key = f"{len(entries) + 1:02}"
        entries.append(
            dict(
                id=key,
                name=name,
                description=description,
                config=Config(preset=key, **updates).model_dump(),
            )
        )

    def event(kind: FaultKind, at: int, duration: int = 2200, replica: str = "r1") -> Fault:
        return Fault(kind=kind, at_ms=at, duration_ms=duration, replica_id=replica)

    scenario("平稳运行", "两台虚拟节点轮流接收请求, 建立延迟与吞吐基线。")
    scenario(
        "突发流量冲击",
        "观察短时入队、满载拒绝与队列消退。",
        pattern="burst",
        count=80,
        rate=10,
        concurrency=24,
        slots=1,
    )
    scenario(
        "长短请求混合竞争",
        "同一队列交替处理两种长度的请求。",
        pattern="mixed",
        output_tokens=48,
        input_tokens=160,
        count=48,
        rate=6,
    )
    scenario(
        "单节点故障与恢复",
        "撤出节点上全部副本, 恢复后重新参与选址。",
        faults=[event("node", 2100, 2500)],
    )
    scenario(
        "网络退化与路由切换",
        "降低首副本响应速度, 再断开链路并恢复。",
        faults=[event("latency", 1500), event("disconnect", 3900, 1700)],
    )
    scenario(
        "多租户资源争夺",
        "四个合成租户按优先级共享并发预算。",
        pattern="poisson",
        tenants=4,
        count=64,
        rate=10,
        concurrency=3,
    )
    scenario(
        "调度策略 A/B",
        "固定到达计划和长度, 依次运行紧凑与分散选址。",
        policy="pack",
        pattern="step",
        count=42,
        rate=6,
    )
    scenario(
        "Alibaba 负载回放",
        "PAI 作业重建资源需求, 另按到达时刻生成合成推理请求。",
        pattern="atlas",
        count=24,
        slots=2,
        speed=128,
    )
    scenario(
        "连续复合故障",
        "链路抖动、另一副本退出与租约过期依次叠加。",
        nodes=3,
        count=56,
        rate=5,
        faults=[
            event("jitter", 1500, 3000),
            event("crash", 2700, 1600, "r2"),
            event("lease", 6000, 1800, "r3"),
        ],
    )
    scenario(
        "恢复一致性验收",
        "中断心跳再竞争租约, 核对执行权、发布与回收。",
        count=52,
        rate=4,
        faults=[event("heartbeat", 1600, 2100), event("lease", 6400, 2000, "r2")],
    )
    return entries
