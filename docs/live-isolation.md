# Live 集成测试隔离

> 早期实测按原版本保留。当前边界见 [联合验收](convergence-release.md)。

## 本地运行

在 Linux 或 WSL 的 Mini 根目录运行。需要 Python 3.12、uv、Bash 和本地 Unix socket 上的 Docker Engine。首次运行需要获取锁定的依赖及 PostgreSQL 16、Redis 7.4 Alpine 镜像。不要连接已有部署。

```bash
export UV_PROJECT_ENVIRONMENT="$(mktemp -d)/venv"
bash scripts/test_live_isolated.sh                 # 完整 integration 组
bash scripts/test_live_isolated.sh -m live -q      # 仅外部服务用例
bash scripts/test_live_isolated.sh -q              # 全套 pytest
```

脚本每次启动两个独立的临时容器，绑定回环地址随机端口，不挂接已有数据目录。脚本覆盖 DATABASE_URL、REDIS_URL、LIVE_DATABASE_URL、LIVE_REDIS_URL，等待服务可用后，仅对临时数据库执行 Alembic 迁移。正常退出、测试失败及收到 INT/TERM 时均按本次容器 ID 停止并自动回收。强制杀死进程或 Docker 失联时不能保证自动回收。全套测试中真实 Kind 等用例还有各自的运行前提。

CI 的 integration 作业已有独立服务，明确传入四个地址并执行迁移及整个 integration 组。发布门禁使用上面的全套隔离命令。自行指定后端时，两个 LIVE 变量都必须显式设置，包括协议、主机、端口。只使用可丢弃的专用实例。测试会写入数据，测试框架无法从 URL 判断实例是否属于当前项目。缺少变量、地址不符合要求或后端连接失败都会报错。

## 首轮验证影响记录

2026-12-29，S0 首轮全测使用 51b4fb5 的独立源码副本和 Python 环境，但未显式设置 LIVE 变量。旧测试回退到 WSL 回环端口 5432 和 6379，两个端口已有服务。发现后中止全测，未对原服务运行迁移或额外清理，也未重新连接核查。以下为首轮 pytest 进度与同快照收集顺序的对照。

| 测试文件 | 通过 | 失败 |
| --- | ---: | ---: |
| test_gateway_routing_concurrency.py | 2 | 1 |
| test_global_scheduler_candidate_concurrency.py | 0 | 5 |
| test_kubernetes_serving_postgresql.py | 4 | 0 |
| test_live_backends.py | 1（Redis） | 3 |
| test_service_quota_concurrency.py | 1 | 0 |
| test_service_reconcile_concurrency.py | 2 | 0 |

19 个 live 用例在中止前已结束。首轮日志未保存失败栈，无法确认失败发生在写入、断言或清理阶段。代码审查确认 Redis 仅操作本次 UUID 命名的 stream，数据库清理按项目、任务、服务、Worker 等标识限定范围，未发现无条件清库、清表或全库 Redis 清空。部分调度测试使用旧版默认项目及其配额，存在全局候选扫描。无法排除已提交测试数据残留或调度状态变化。

修复后分别验证缺少两个变量及只传数据库变量均在建立连接前报错。新脚本在独立临时容器上运行 19 个 live 用例全部通过。该结果仅证明隔离环境下的行为。

## 后续只读核查

对照原服务日志、PostgreSQL 只读事务中的元数据和 Redis 测试前缀，确认测试时段有持久化影响。九条 PostgreSQL 错误均是旧版 tasks 或 gpu_devices 缺少 kubernetes_node_name。同期留有两条原因是 created 的 service.reconcile 事件，均未处理，关联服务与项目均已不存在。未执行清理、重放、迁移或补偿。后续启动原环境事件分发器时可能消费这些事件。

未发现同期新增任务、调度尝试、任务事件或计费记录。现存项目的排队配额逐项与实际排队任务数一致，配额状态最近更新时间早于本次测试。未发现存留测试 Worker 或测试前缀 Redis 流。没有事前快照或完整写入审计，不能排除已经回滚、被清理或恢复的临时变化。独立回归不再连接该环境。
