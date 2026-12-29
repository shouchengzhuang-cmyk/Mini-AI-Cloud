# Observatory 的设备与调度证据

## 启用与关闭

Mini 仅在 `MINI_OBSERVATORY_ENABLED=1` 且安装的前端构建通过校验时注册这两条只读路由。既有 Workbench、任务聚合解释及 API 鉴权流程保持原样。完整排序另需在**运行全局调度器的同一个进程**显式注入观察器。

```python
from api.main import create_app
from scheduler.evidence import DecisionRecorder

app = create_app(decision_recorder=DecisionRecorder())
```

[隔离演示](observatory-demo.md)已经注入观察器。仅启动独立 API 副本不会获得另一个调度进程的内存快照。去掉参数并重启即可停止采集。若还要停用门户和扩展接口，取消环境开关再重启。无需修改表或迁移。

## 读取约束

两个接口同时要求项目身份、`worker.read` 和 `task.read`。项目成员、查看者无权访问全局节点明细，可继续使用原项目任务接口。扩展成功响应标记 `Cache-Control: private, no-store`。查询之间的状态可能演进。

- `GET /api/v1/observatory/workers/{worker_id}/devices` 返回当前代次、库存采样时间和按厂商及设备序号排列的设备。limit 默认 128，范围 1–256。仅列本代且未被标为 missing 的项。空列表仍有 Worker 的库存时间，未找到 Worker 返回 404。fake 来自采集记录，显存余量来自上报样本。reserved 仅表示具体设备存在未释放的 ReservationGPUDevice，不能推断 Kubernetes 插件的实际占用或硬件利用率。当前预留由每设备唯一部分索引约束，历史释放记录不会参与关联。仅当预留和所属任务都匹配当前项目时返回 task_id，其他项目仅可见设备是否被预留，永不返回设备 UUID。
- `GET /api/v1/observatory/tasks/{task_id}/decisions` 返回该项目任务最新的 PlacementAttempt 与 ResourceReservation，两列表分别按时间和 ID 倒序，limit 各默认 25，范围 1–100。任一列表超限时 truncated 为 true。跨项目与未找到均返回 404。预留通过 execution_id 关联原任务时间线，包含分配权限来源、资源量、创建与释放时间。尝试行没有 execution_id，不能按相近时间伪造一一关联。detail 可能含其他项目受害者标识，始终不选取；未知拒绝和释放原因代码统一输出 redacted。
- 时间以记录字段为准。现有调度器四个 record_attempt 调用都经本地带偏移时间写入。带偏移的数据库值转为 UTC，timestamp_source 为 database_offset。SQLite 丢失偏移，尝试时间按 API 主机本地时区还原后转 UTC，标记 assumed_host_local，跨时区迁移时不能保证还原正确。snapshot.captured_at 独立记录选择时的 UTC 时间。库存与预留遵循 Mini 原有数据库 UTC 约定。

### 怎样判断设备被占用

`reserved` 指调度器是否因设备预留而排除该卡。[worker_snapshots 和 place](../repositories/scheduling.py) 都以 `ReservationGPUDevice.released_at IS NULL` 拦截已绑定设备。若父预约已释放但设备绑定残留，调度器仍将其视为已占，因此返回 `reserved=true`、`task_id=null`。该组合也可能表示其他项目占用，不能据此区分异常或归属。任务关联另要求父预约未释放、位于该 Worker，且父预约与任务均属于当前项目。

[迁移 0004](../migrations/versions/0004_runtime_scheduling.py) 在 PostgreSQL 创建部分唯一索引 `uq_reservation_gpu_active`，以 `gpu_device_id` 为键且仅包含未释放的绑定。[ORM 模型](../models/scheduling.py) 同样为 SQLite 测试库定义该条件。因此一个设备最多匹配一条有效绑定，父预约和任务均按主键连接，释放后反复预留不会重复设备行或改变截断判断。此保证以数据库已应用相应约束为前提。

## 决策可解释范围

观察器读取普通 `choose_placement` 的既有排序和 `evaluate_snapshot` 的首个失败原因，不重复运行决策。并发、运行时、CPU、内存、标签、污点、卡型、显存或设备不足可导致筛除。snapshot.request 是当次请求，gpu_available 表示调度器输入中健康、未分配的 NVIDIA GPU 总数，尚未应用请求卡型与显存阈值。可用 CPU 和内存按可分配量减已预留量计算。只列本轮调度器实际看到的在线 Worker。当前设备接口的读数不能替代历史快照。

`mini.choose_placement/v1` 为本轮排序规则版本。以放置后 CPU、内存和 GPU 占比最大值为 d，CPU 和内存占比分别为 c、m。纯 CPU 任务使用带 GPU 的节点时惩罚 p=1，其他情形 p=0。Binpack 排序键为 (p, −d, −c, −m)，Spread 为 (d, p, 已运行任务数)。按元组升序，再按 Worker ID 和候选设备 ID 元组破平，排名从 1 开始。排序第一仍可能在最终配额校验、并发抢占或落库时失败，最终结果以尝试行的 outcome 为准。未形成数据库行的锁竞争不会在这里补造记录。

观察器仅监听当前会话，外层 flush 获取确切尝试 ID，外层提交成功才发布，回滚不发布。不发送额外 SQL。按项目、任务与尝试三元键关联，缺失时保留数据库结果并返回 snapshot=null。未注入时 snapshot_gap 为 observer_unavailable；未采集、进程不同、重启、过期、容量淘汰及 Kubernetes 专属准入路径统一为 not_captured_or_expired，无法进一步区分。

默认每进程按提交顺序保留 256 条，最多 1,024 条；默认 900 秒可读，最多 3,600 秒，下次存取清理过期项。每条最多 64 个候选，优先保留排名靠前的可行节点，再取被拒节点。worker_count 和内层 truncated 指示原始规模和截断。额外扫描与节点数呈线性关系，最多汇总 64 个节点的卡清单，不保留标签、环境、设备 ID、命令或日志。

## 验证

在 Mini 根目录使用已同步的开发环境运行：

```powershell
uv run --locked pytest -q tests/unit/test_observatory_evidence.py tests/unit/test_scheduler_policies.py tests/integration/test_global_scheduler_batch.py tests/integration/test_global_preemption.py tests/integration/test_gpu_claim_security.py
```

新增测试使用隔离 SQLite、真实调度事务和 ASGI 接口，注入测试 principal。覆盖授权、跨项目隐藏、拒绝后成功、同分排名、预留释放重订、空库存、过期代次、旁路失败、回滚、容量与时间淘汰、65 节点截断和未知自由文本。另经两个独立 Python 进程读取同一临时 SQLite 复核，新进程能读取已放置结果，未取得其他进程的候选快照。此处没有实测外部集群或真实 GPU。
