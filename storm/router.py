"""STORM v2 确定性副本路由算法模块。

提供纯函数 `choose(replicas, policy)`, 用于依据 `Sample.replicas` 快照选择目标副本:
- 仅 `status == "ready"`、容量有效 (`capacity > 0`)且未满载的副本可用。
- 排队长度按 `queued = max(0, busy - capacity)` 计算, 单副本队列上限为 `2 * capacity`。
- 两阶段优先级: 存在空闲执行槽 (`busy < capacity`)时, 绝不选择需排队副本 /
  仅当全部可用副本均无空槽时, 才从可排队副本 (`queued < 2 * capacity`)中选择。
- `pack` 策略: 空槽阶段优先压紧活跃副本与活跃 Worker 的剩余空槽 /
  排队阶段优先队列相对占用更低的副本以降低满载溢出风险。
- `spread` 策略: 按 Worker 聚合相对利用率均衡负载, 其次按副本相对利用率、
  较少完成量 (`completed`)和稳定 `replica_id` 字典序打破平局。

复杂度 (设副本数为 N, Worker 数为 W <= N):
- 时间复杂度: O(N log N)
- 空间复杂度: O(N)
"""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any, Final

VALID_POLICIES: Final[frozenset[str]] = frozenset({"pack", "spread"})
QUEUE_CAPACITY_FACTOR: Final[int] = 2

_STATUS_REASON: Final[dict[str, str]] = {
    "offline": "副本离线",
    "fault": "副本故障",
    "starting": "副本启动中",
}


@dataclass(frozen=True, slots=True)
class _ParsedReplica:
    replica_id: str
    worker_id: str
    status: str
    busy: int
    capacity: int
    queued: int
    completed: int
    valid_capacity: bool
    valid_busy: bool


@dataclass(frozen=True, slots=True)
class _EvaluatedCandidate:
    replica_id: str
    worker_id: str
    eligible: bool
    score: float | None
    reason: str
    sort_key: tuple[int, int, float, float, float, int, str]
    tier: int
    free_slots: int
    capacity: int
    queued: int
    max_queue: int
    worker_util: float


def _as_str(value: Any, default: str = "") -> str:
    if isinstance(value, str):
        return value
    return default


def _as_int(value: Any) -> int | None:
    if isinstance(value, bool):
        return None
    if isinstance(value, int):
        return value
    return None


def _parse_replica(raw: dict[str, Any]) -> _ParsedReplica:
    replica_id = _as_str(raw.get("replica_id")).strip()
    worker_id = _as_str(raw.get("worker_id")).strip()
    status = _as_str(raw.get("status")).strip()

    capacity_raw = _as_int(raw.get("capacity"))
    valid_capacity = capacity_raw is not None and capacity_raw > 0
    capacity = capacity_raw if capacity_raw is not None else 0

    busy_raw = _as_int(raw.get("busy"))
    valid_busy = busy_raw is not None and busy_raw >= 0
    busy = busy_raw if (busy_raw is not None and busy_raw >= 0) else 0

    completed_raw = _as_int(raw.get("completed"))
    completed = completed_raw if (completed_raw is not None and completed_raw >= 0) else 0

    queued = max(0, busy - capacity) if valid_capacity else 0

    valid_busy = (
        valid_busy
        and bool(replica_id and worker_id)
        and _as_int(raw.get("queued", queued)) == queued
    )
    return _ParsedReplica(
        replica_id=replica_id,
        worker_id=worker_id,
        status=status,
        busy=busy,
        capacity=capacity,
        queued=queued,
        completed=completed,
        valid_capacity=valid_capacity,
        valid_busy=valid_busy,
    )


def _aggregate_workers(
    parsed: list[_ParsedReplica],
) -> dict[str, tuple[int, int]]:
    """聚合各 Worker 上可用 (ready 且容量有效)副本的 (busy_sum, capacity_sum)。"""
    totals: dict[str, list[int]] = {}
    for item in parsed:
        if item.status != "ready" or not item.valid_capacity or not item.valid_busy:
            continue
        bucket = totals.get(item.worker_id)
        if bucket is None:
            totals[item.worker_id] = [item.busy, item.capacity]
        else:
            bucket[0] += item.busy
            bucket[1] += item.capacity
    return {wid: (pair[0], pair[1]) for wid, pair in totals.items()}


def _ineligible_reason(item: _ParsedReplica) -> str | None:
    if not item.worker_id:
        return "节点标识缺失"
    if not item.replica_id:
        return "副本标识缺失"
    if item.status != "ready":
        return _STATUS_REASON.get(item.status, f"副本状态不可用 ({item.status or '未知'})")
    if not item.valid_capacity:
        return "副本容量无效 (capacity<=0)"
    if not item.valid_busy:
        return "副本占用或排队数不一致"
    max_queue = QUEUE_CAPACITY_FACTOR * item.capacity
    if item.queued >= max_queue:
        return f"副本满载 (等待队列已满 {item.queued}/{max_queue})"
    return None


def _evaluate_replica(
    item: _ParsedReplica,
    policy: str,
    worker_totals: dict[str, tuple[int, int]],
    has_any_free_slot: bool,
) -> _EvaluatedCandidate:
    ineligible = _ineligible_reason(item)
    if ineligible is not None:
        return _EvaluatedCandidate(
            replica_id=item.replica_id,
            worker_id=item.worker_id,
            eligible=False,
            score=None,
            reason=ineligible,
            sort_key=(2, 0, 0.0, 0.0, 0.0, 0, item.replica_id),
            tier=2,
            free_slots=0,
            capacity=item.capacity,
            queued=item.queued,
            max_queue=max(0, QUEUE_CAPACITY_FACTOR * item.capacity),
            worker_util=0.0,
        )

    w_busy, w_cap = worker_totals[item.worker_id]
    worker_util = w_busy / w_cap
    replica_util = item.busy / item.capacity
    max_queue = QUEUE_CAPACITY_FACTOR * item.capacity
    free_slots = max(0, item.capacity - item.busy)
    tier = 0 if free_slots > 0 else 1

    if policy == "pack":
        if tier == 0:
            if item.busy > 0:
                active_rank = 0
                active_bonus = 2.0
                stage_desc = f"活跃副本可压紧, 剩余空槽 {free_slots}/{item.capacity}"
            elif w_busy > 0:
                active_rank = 1
                active_bonus = 1.0
                stage_desc = f"活跃节点空闲副本, 剩余空槽 {free_slots}/{item.capacity}"
            else:
                active_rank = 2
                active_bonus = 0.0
                stage_desc = f"空闲节点副本, 剩余空槽 {free_slots}/{item.capacity}"
            score = round(1.0 + active_bonus + 1.0 / (free_slots + 1.0), 6)
            sort_key = (
                0,
                active_rank,
                float(free_slots),
                -replica_util,
                -worker_util,
                item.completed,
                item.replica_id,
            )
            reason = stage_desc
        else:
            queue_ratio = item.queued / max_queue
            score = round(1.0 - queue_ratio, 6)
            sort_key = (
                1,
                0,
                queue_ratio,
                float(item.queued),
                worker_util,
                item.completed,
                item.replica_id,
            )
            suffix = " (当前存在空槽副本, 优先空槽)" if has_any_free_slot else ""
            reason = f"无空槽可排队 (排队 {item.queued}/{max_queue}){suffix}"
    else:
        max_util = float(QUEUE_CAPACITY_FACTOR + 1)
        base_score = (max_util - worker_util) / max_util
        if tier == 0:
            score = round(1.0 + base_score, 6)
            reason = (
                f"可用空槽 {free_slots}/{item.capacity}, "
                f"节点利用率 {worker_util:.1%}, 副本利用率 {replica_util:.1%}"
            )
        else:
            score = round(base_score, 6)
            suffix = " (当前存在空槽副本, 优先空槽)" if has_any_free_slot else ""
            reason = (
                f"无空槽可排队 (排队 {item.queued}/{max_queue}, "
                f"节点利用率 {worker_util:.1%}){suffix}"
            )
        sort_key = (
            tier,
            0,
            worker_util,
            replica_util,
            float(item.queued),
            item.completed,
            item.replica_id,
        )

    return _EvaluatedCandidate(
        replica_id=item.replica_id,
        worker_id=item.worker_id,
        eligible=True,
        score=score,
        reason=reason,
        sort_key=sort_key,
        tier=tier,
        free_slots=free_slots,
        capacity=item.capacity,
        queued=item.queued,
        max_queue=max_queue,
        worker_util=worker_util,
    )


def choose(
    replicas: list[dict[str, Any]],
    policy: str,
) -> tuple[str | None, list[dict[str, Any]], str]:
    """依据策略从副本快照中选择目标副本并返回完整候选评估。

    Args:
        replicas: Sample.replicas 列表 (只读, 不修改输入)。
        policy: 路由策略, 仅支持 `"pack"` 或 `"spread"`。

    Returns:
        `(selected_replica_id, candidates, summary_reason)` 三元组。

    Raises:
        ValueError: 当 `policy` 不受支持时抛出。
    """
    normalized_policy = policy.strip().lower()
    if normalized_policy not in VALID_POLICIES:
        raise ValueError(f"unsupported routing policy: {policy!r}")

    if not replicas:
        return None, [], "无可用副本: 副本列表为空"

    parsed = [_parse_replica(raw) for raw in replicas]
    worker_totals = _aggregate_workers(parsed)
    has_any_free_slot = any(
        _ineligible_reason(item) is None and item.busy < item.capacity for item in parsed
    )

    evaluated = [
        _evaluate_replica(item, normalized_policy, worker_totals, has_any_free_slot)
        for item in parsed
    ]
    evaluated.sort(key=lambda c: c.sort_key)

    candidates: list[dict[str, Any]] = [
        {
            "replica_id": cand.replica_id,
            "worker_id": cand.worker_id,
            "score": cand.score,
            "reason": cand.reason,
            "eligible": cand.eligible,
        }
        for cand in evaluated
    ]

    best = evaluated[0] if evaluated and evaluated[0].eligible else None
    if best is None:
        return None, candidates, "无可用副本: 所有副本均不可用或等待队列已满"

    if best.tier == 0:
        if normalized_policy == "pack":
            summary = (
                f"pack 策略选中 {best.replica_id} (节点 {best.worker_id}, "
                f"剩余空槽 {best.free_slots}/{best.capacity})"
            )
        else:
            summary = (
                f"spread 策略选中 {best.replica_id} (节点 {best.worker_id}, "
                f"节点利用率 {best.worker_util:.1%})"
            )
    else:
        summary = (
            f"{normalized_policy} 策略无空闲槽位, 降级排队选中 {best.replica_id}"
            f" (节点 {best.worker_id}, 当前排队 {best.queued}/{best.max_queue})"
        )

    return best.replica_id, candidates, summary
