# 项目级批任务调度与回滚

配套 Mini 0.9.0、GPU Scheduler Lab 0.5.0、Observatory 0.5.0。[联合包与工作台](https://github.com/shouchengzhuang-cmyk/Observatory/releases/tag/v0.5.0) 提供 `ORBIT.cmd demo` 和 `bash orbit.sh demo`。默认使用私有 SQLite、内存队列和 Fake Runtime，运行真实的调度、预留及执行状态机。无需数据库地址、云账户或加速卡。独立控制面 wheel 不含课程脚本。

## 升级和恢复

已有环境先做可恢复的全库备份，记录当前版本、策略与生效项目，暂停调度写入。核实迁移目标后按原有部署方式执行 `uv run --locked alembic upgrade head`，确认 `alembic current` 为 `0019_scheduler_policy_revisions`。所有控制器应使用同一版本、全局模式和相同的默认策略。升级前的控制器不会读取项目覆盖值。读取策略表失败时停止本轮决策，禁止静默回到默认策略。

**优先业务回滚。** 工作台的“回滚策略”从 Mini 读取生效版本，显式确认后让旧策略以新版本生效。即使 Lab 不可用，仍能通过当前历史恢复。运行中的任务、既有资源预留和租约继续有效。服务端只支持恢复当前行的上一策略，重复同一请求不重复创建行。不要删除或改写历史来回退。

如需回到 Mini 0.8.0 和 Observatory 0.4.0，先恢复到原策略，停止所有新版进程并备份完整库及策略历史。旧版不读取新增表，可以保留该表。如果确需还原旧结构，先在备份副本验证 `alembic downgrade 0018_k8s_batch_node_placement`。此降级会删除整个项目策略历史表。切回旧版前检查旧配置与各项目预期策略的差异。没有生产部署或真实硬件验收记录。

## 采集与决策

配置合法的本机 API 端点及项目凭据后，可执行 `mini-cloud orbit policy` 或 `mini-cloud orbit snapshot --output snapshot.json`。文件须为新路径。`--fake` 只对测试模式下显式注册的隔离演示有效。物理入口拒绝混合或伪造库存，离线文件无回写授权。凭据使用原有客户端配置，禁止写入实验 JSON、命令历史或日志。

所有请求位于 `/api/v1/orbit`，必须使用当前项目 API Key，通过 Worker 与任务读取权限检查。策略预演、影子和提交要求 Owner。生产模式禁止写入，pull 模式不能切换，STORM、副本、Kubernetes 设备准入与其他项目不受影响。

| 方法与路径 | 行为 |
| --- | --- |
| `GET /snapshot`、`GET /snapshot/fake` | v3 一致性快照。PostgreSQL 只读可重复读，SQLite 显式读事务。只采本项目任务，保留全局资源预留总量，隐藏其他项目任务。|
| `GET /policy` | 项目当前策略、版本号、是否可写、老化间隔及最近 100 条变更。无变更时版本 0 使用控制器默认值。|
| `POST /policy/preview` | 校验版本和枚举，返回前后策略。|
| `POST /policy/shadow` | 逐项对同一个只读视图计算当前和候选落点、设备及拒绝原因。每项独立，不累计假设的预留。|
| `POST /policy/apply` | 项目行锁下复核用户、成员、密钥和版本。新版本与审计事件在同一事务提交。|
| `POST /policy/rollback` | 检查预期版本、实验和摘要匹配，追加反向变更。|

提交字段为 `expected_version`、`experiment_id`、`snapshot_digest`、`request_id`、`confirm` 和 `policy`。回滚省略 `policy`。预演和影子传布尔值 `false`，实际切换或回滚传 `true`。请求号是 UUID。同一操作者用同一请求号重试必须带相同内容，冲突为 HTTP 409。失去响应时先查策略历史，再按原请求重试。Mini 直接接口校验权限、可执行枚举与版本，摘要用于关联证据。工作台额外核验在线来源、结果、评价门槛、影子及提交前的状态变化。

## 模型与证据

快照按原始标识排序后用局部别名代替主机、任务和设备标识。标签按匹配关系映射，保留必要的设备型号与资源参数。摘要使用去掉 `digest` 的对象按键排序、紧凑 UTF-8 JSON 的 SHA-256。原样保存，避免中间工具把 `0.0` 改为 `0`。快照内 `quality` 记录缺失、过滤和近似。已占用资源保留到仿真结束。所有存量排队任务均从零点就绪，`queued_at` 只影响优先级老化。缺少运行估计使用标明来源的 60 秒，超时上限不代表运行时长。

全局调度器只在为符合条件的批任务选择落点时读取项目版本。已经开始的决策沿用当次读到的版本。成功或失败尝试记录实际策略，O6 决策追踪可查看生效版本。`mini-spread` 与 `mini-binpack` 对齐 Mini 单次候选过滤与排序。共享集群竞争、配额、控制器时延与未来资源释放会造成实际结果差异。

源码入口为 `api/routes/orbit.py`、`api/services/orbit_snapshot.py`、`repositories/scheduler_policy.py`、`scheduler/global_scheduler.py` 和 `scripts/orbit_demo.py`。验证用 `uv run --locked pytest tests/unit/test_orbit_contract.py tests/unit/test_orbit_demo.py tests/integration/test_orbit_api.py -m "not live"`。PostgreSQL 检查用仓库的 `bash scripts/test_live_isolated.sh tests/integration/test_orbit_api.py`，只在独立的 Docker 测试环境执行。
