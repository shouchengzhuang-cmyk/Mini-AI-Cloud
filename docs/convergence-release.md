# Mini 0.7.0 · Convergence II 联合交付

对应 Observatory 0.3.0。两仓分别按 `convergence-ii/v0.7.0` 和 `convergence-ii/v0.3.0` 定位。适用范围为单机 CPU 推理、Fake GPU 调度、隔离容器与临时单节点 Kind。生产发布仍受 [发布规则](release-policy.md) 约束。v0.6 文档和早期演练数据仅供追溯。

[联合架构与八张技术图](https://github.com/shouchengzhuang-cmyk/Observatory/blob/convergence-ii/v0.3.0/docs/architecture.md) · [安装、测试与回退](https://github.com/shouchengzhuang-cmyk/Observatory/blob/convergence-ii/v0.3.0/docs/release.md) · [性能原始数据与解读](https://github.com/shouchengzhuang-cmyk/Observatory/blob/convergence-ii/v0.3.0/docs/benchmark.md)

## 设计决策与调度

Kubernetes 管 Pod 绑定和重建，Mini 先做项目配额、优先级老化、任务生命周期和逻辑资源预留。Worker 的资源快照可能过时，选中候选不能直接开工。`scheduler/policies.py` 先排除标签、污点、资源与设备条件不满足的节点。比较元组时取最小值，Spread 依次看主导利用率、稀缺 GPU 惩罚、运行任务数。Binpack 优先避开稀缺卡，再倾向较大主导利用率、CPU 和内存占比。平手按 Worker 与设备 ID 决定。实验室同构卡模型有自己的目标函数，不可用实验室胜负推断线上表现。

`scheduler/global_scheduler.py` 在 PostgreSQL 锁保护下复核状态、配额和设备，争抢失败者放弃失效决策。成功事务产生执行尝试、资源占用和业务事件。Lease 限制执行权持续时间，Fencing 校验当前尝试的身份，防止旧 Worker 恢复后覆盖新结果。排查时按 task → attempt → allocation → ledger 对账，勿按重投消息条数计费。kill 与 pause 演练中旧写均被拒，两份设备占用均释放。

## 投递、残留与恢复

`api/services/outbox.py` 成功发布后才标记已处理。发布后进程崩溃可能重复投递，失败按退避重试，持续断网可持续重试。只有 `task.ready` 进入就绪路径。`service.reconcile` 发往事件流，`api/services/service_reconciler.py` 从数据库扫描服务。缺失对象不会因这条事件自动创建、计费或触发 Worker。外部新增订阅方需另行核查。

原环境在只读事务下查到两条 created 事件，关联服务和项目均不存在，尝试数为零，未锁定、未处理、无错误。保留原状。隔离 PostgreSQL 复现时，隔离后派发 0，恢复后派发 2 再 0，就绪队列与账本均为 0。Redis 可用且分发器运行时可自然收敛。

`scripts/review_orphans.py` 从显式 `OUTBOX_REVIEW_DSN` 读取连接，默认只读，禁止把连接字符串放入日志。仅在另行批准且暂停分发后，按脚本限定的两条记录、时间及关联条件复核。`--action quarantine --backup <受限目录中的新文件>` 先独占写入并同步完整备份，再加隔离标记。`--action restore --backup <原文件>` 校验隔离后状态并恢复。任何不匹配应停下调查。备份含业务字段，不进仓库。

## 观测可靠性

[Redis 证据](observatory-redis-evidence.md) 在提交后入有界队列，慢 Redis 不占用调度事务。AOF 只能恢复已持久化的数据。暂停 1800 ms 时调度 146.55 ms，本轮快照缺失，其他轮次有迟到写入。断开专用容器网络及调度进程骤停后，已提交尝试仍存在，缺失快照如实显示。重复、乱序、过期、损坏、未来时间戳及跨项目淘汰均已检查。阻塞发送时 12 条仅保留 2 条。全局上限会让活跃项目挤出其他项目的证据。

SQLite 冷启动先取得写锁再建表，避免多进程同时初始化失败。归档可丢弃积压，重复写受键约束，查询需校验项目。SQLite 和 PostgreSQL 双写者、重启读取均取回 16/16。强退仅恢复落库的未完成记录，不能补造排队中的请求。Windows CPU 演示用 Job Object 约束子进程，见 [CPU 操作](observatory-cpu.md)。

## 隔离与部署

独立 Kind v1.32.2 使用 kindnet 和 [SIG Network 策略执行器](https://github.com/kubernetes-sigs/kube-network-policies) v1.2.0，linux/amd64 摘要 `sha256:50276ec73c86393f11e564b73d8238d569d0cbd52eceb70fb78ea28893101945`。网络专项只从 Chart 提取 Role、RoleBinding 与 NetworkPolicy。用普通 Pod 和带禁网标签的 Pod 分别与同命名空间、跨命名空间的监听 Pod 双向建立 TCP 连接，并查询集群 DNS。

|实际探测|普通|禁网|额外允许策略覆盖禁网 Pod|
|---|---|---|---|
|同空间入 / 出|通 / 通|阻 / 阻|未单列|
|跨空间入 / 出|通 / 通|阻 / 阻|通 / 通|
|DNS|通|阻|通|

删除重叠策略恢复阻断。排空旧任务后进行 Helm upgrade 和 rollback，再测十项符合预期。Worker 只可读取指定策略，不能 list、watch、create、update、patch 或 delete 策略。策略缺失、删除中或异常由对象级测试验证拒绝启动。Kubernetes 放行规则会叠加，应用自身无法消除其他策略授权。

上线前先确认 kubeconfig 和命名空间，在专用环境执行 `kubectl get networkpolicy -n "$NS" -o yaml`，逐条比对选择器与允许范围，尤其检查空选择器。执行双向探测，任一越权即停。暂停提交，等待旧 Job 和 Pod 排空，记录 `helm history` 与旧 values，备份数据库。升级后验证迁移、API 和 Worker，重测网络。回退用 `helm rollback "$RELEASE" "$REV" -n "$NS" --wait`，独立检查数据库兼容性。卸载用 `helm uninstall "$RELEASE" -n "$NS"`，保留外置数据库与密钥。全 Chart 另用 `bash scripts/helm_kind_smoke.sh` 在空白环境验证安装、升级、回退和卸载。不得在共享环境复用测试集群名。

## 依赖与安全合并

[逐项映射](security-alerts.csv) 按 12 月 29 日 GitHub 编号和受影响版本区间比对。main 9ef5dbf 的 81 条全部命中，严重 1、高 24、中 27、低 29。候选锁文件命中 0。另将开发传递依赖 virtualenv 从 21.14.9 升至 21.19.0，覆盖 PYSEC-2026-4372、PYSEC-2026-4402、GHSA-cx6f-vjhg-g3cc、GHSA-4f8h-vr72-p32c。uv audit 检查 91 项。源码和构建镜像按既有 Trivy 阈值验证，未修复项不在该结论内。

合并前核对 lock、Dockerfile、Actions 工具版本、迁移与最小权限差异，要求 PR 门禁和负责人审核。合并后重新读取默认分支告警，逐项复核新增和未关闭项，重建镜像复扫，保留上个镜像与成对源版本。此流程不授予生产发布权限。

