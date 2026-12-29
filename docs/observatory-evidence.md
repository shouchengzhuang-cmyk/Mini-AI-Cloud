# Observatory 的设备与调度证据

## 启用与关闭

Mini 仅在 `MINI_OBSERVATORY_ENABLED=1` 且安装的前端构建通过校验时注册这两条只读路由。既有 Workbench、任务聚合解释及 API 鉴权流程保持原样。要保留候选排序，需在全局调度器注入观察器。调度器与 API 同进程时可共享内存实例。

```python
from api.main import create_app
from scheduler.evidence import DecisionRecorder

app = create_app(decision_recorder=DecisionRecorder())
```

[隔离演示](observatory-demo.md)已经注入观察器。显式传入的 `decision_recorder` 优先。未传入实例时，[create_app](../api/main.py) 仅在 `MINI_OBSERVATORY_ENABLED=1` 且显式设置 `MINI_OBSERVATORY_EVIDENCE_DIR` 为本机绝对路径时自动创建共享观察器，相对路径会被忽略并记录警告。要停止采集，去掉注入的实例、取消目录变量并重启相关进程。若还要停用门户和扩展接口，取消启用开关再重启。无需修改表或迁移。

### 同机独立进程

调度进程和 API 进程可分别创建以下对象，作为各自的 `decision_recorder` 参数。两个进程须使用同一服务账号、相同的本地绝对路径与保留参数，每套部署独享一个目录。

```python
from pathlib import Path
from scheduler.evidence import DecisionRecorder

recorder = DecisionRecorder(directory=Path.home() / ".mini-observatory")
```

选择只有服务账号可修改的可信父目录，避免网络盘、同步盘、公开静态资源目录及容器间不支持本地锁的共享卷。观察器首次读写时创建私有子目录 `observatory-decisions-v1`。POSIX 要求所有者匹配且组和其他用户无权限，Windows 通过已有 pywin32 检查所有者及 ACL，仅允许当前用户、所有者、系统和本机管理员。请使用支持 `mkdir(0700)` 权限设置的 Python 补丁版本。权限不满足时跳过存取。文件为明文，校验只检测意外损坏，拥有该账号权限的人可改写数据。

发布者在外层事务提交后持有本机文件锁，将每条快照写到同目录临时文件，再原子替换。进程退出会释放锁。每页查询在工作线程获取一次锁，按数据库授权后返回的尝试 ID 批量查找。等锁预算 100 毫秒，磁盘 I/O 另计。超时、文件系统异常时仅缺失旁路证据，损坏或错配的快照单独跳过。进程在提交后发布前崩溃仍会留下缺口，缓存不保证掉电后持久性。

同目录共享容量与 TTL，默认 256 条、900 秒。按写入时主机时钟计龄，重启不续期，读写双方采用较短 TTL，时钟回拨到写入之前丢弃对应项。每次存取扫描目录、按时间排序并清理过期及超额记录，单条上限 128 KiB。停止读写后文件留在磁盘，直至下次访问或管理员清理专属目录。需要纯内存时省略 `directory`，旧文件不会自动导入。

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

观察器仅监听当前会话，外层 flush 获取确切尝试 ID，外层提交成功才发布，回滚不发布。不发送额外 SQL。按项目、任务与尝试三元键关联，缺失时保留数据库结果并返回 snapshot=null。未注入时 snapshot_gap 为 observer_unavailable。未采集、纯内存跨进程或重启、过期、容量淘汰、文件不可用及 Kubernetes 专属准入路径统一为 not_captured_or_expired，无法进一步区分。

内存模式默认每进程按提交顺序保留 256 条，最多 1,024 条；默认 900 秒可读，最多 3,600 秒，下次存取清理过期项。每条最多 64 个候选，优先保留排名靠前的可行节点，再取被拒节点。worker_count 和内层 truncated 指示原始规模和截断。额外扫描与节点数呈线性关系，最多汇总 64 个节点的卡清单，不保留标签、环境、设备 ID、命令或日志。

## 本机共享缓存耗时

在 Windows 11 10.0.26300、Intel Core i5-13500H、约 16 GiB 内存、WD PC SN740 SSD 的系统临时目录上使用 Python 3.14.4 实测。单进程中读写各用独立实例，默认 TTL，预填 256 条合成快照。每种规模先预热 10 轮，再以 `perf_counter_ns` 计时 100 轮。表中各项为第 50 / 第 95 个升序样本，单位毫秒。

| 每条候选数与 JSON 字节数 | 满容量新增并淘汰一条 | 紧接着读新增项 | 再读最近 25 条 | 停止写入后重复读单条 | 停止写入后重复读 25 条 |
|---|---:|---:|---:|---:|---:|
| 2 个，651 B | 8.35 / 11.33 | 7.34 / 8.88 | 15.62 / 20.80 | 5.22 / 6.22 | 13.70 / 15.91 |
| 64 个，12,673 B | 8.04 / 10.11 | 19.33 / 23.27 | 22.22 / 29.76 | 5.93 / 6.99 | 21.06 / 25.35 |

前三列按表头顺序串行执行。后两列另起预填目录，固定读取最新一项及最近 25 条。每轮核对单条内容与批量命中数量，结束时确认仍为 256 条。计时覆盖 `_store`、`get`、`get_many` 各自的权限检查、锁、扫描排序、文件操作和编解码，不含候选生成、数据库、HTTP 或其他进程争锁。写操作在提交回调中同步执行，会增加调度耗时。批量查询共用一次目录扫描，不能按单条耗时乘以页长估算。数据仅反映该机器当次运行。

## 验证

在 Mini 根目录使用已同步的开发环境运行以下回归命令。另在 Ubuntu 24.04 WSL2 的已有 Python 3.12.3 环境单跑 `tests/unit/test_observatory_evidence.py`，15 项全部通过。测试临时目录位于 Linux 的 `/tmp`，覆盖 POSIX 文件锁、并发写入和重启后读取。

```powershell
uv run --locked pytest -q tests/unit/test_observatory_evidence.py tests/unit/test_scheduler_policies.py tests/integration/test_global_scheduler_batch.py tests/integration/test_global_preemption.py tests/integration/test_gpu_claim_security.py
```

新增测试使用隔离 SQLite、真实调度事务和 ASGI 接口，注入测试 principal。覆盖授权、跨项目隐藏、拒绝后成功、同分排名、预留释放重订、空库存、过期代次、旁路失败、回滚、容量与时间淘汰、65 节点截断和未知自由文本。共享模式测试启动两个独立 Python 调度进程，各用独立临时 SQLite，向同一缓存并发写入。两进程退出后，第三个进程重新打开两套数据库并通过 API 读取原始排名，另测坏文件、锁超时及目录异常。此处没有实测外部集群或真实 GPU。
