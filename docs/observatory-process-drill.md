# O3+ 真实 Worker 进程故障演练

在仓库根目录运行下列命令。两次运行各自创建独立的 Docker 内部网络、PostgreSQL、Redis 和 Mini 应用容器，使用[共享证据演练](observatory-redis-evidence.md)相同的本地镜像和退出清理方式，无须启动部署环境。

```powershell
wsl.exe -- bash scripts/observatory_drill.sh kill
wsl.exe -- bash scripts/observatory_drill.sh pause
```

| 场景 | 实际行为 | 验证边界 |
| --- | --- | --- |
| kill | 原 Worker 进入 running 后，演练进程对自己启动的子进程执行 SIGKILL，核对实际退出码 | 进程非正常退出，无清理回调 |
| pause | SIGSTOP 暂停原 Worker，待替代执行运行后 SIGCONT 恢复 | 同一个进程、原会话和原执行 ID 尝试续租及提交，均应被拒绝 |
| [本地丢租按钮](observatory-recovery.md) | 仅在展示进程的命名内存库提前单次截止时间 | 人工注入，独立于前两项测试 |

本演练通过真实 WorkerService 和全局调度器处理 Fake Runtime 单卡任务。两台 Worker 是同一应用容器中的独立 Linux 进程。暂停会冻结整个进程，包括心跳与队列读取；未执行物理断网或多机网络分区试验。调度器每轮用新进程执行一次调度，FastAPI 使用新进程和 ASGI 请求读取历史，权限主体在测试内注入。这样可以检验进程更替后的持久状态，未测试正在处理 HTTP 请求时的服务器崩溃。

## 验收依据

1. 停止前检查任务运行、租约有效，保留原执行 ID。进程停止后确认 Worker 心跳时间未变，等待数据库中的租约自然过期，保持任务和租约字段不变。此时 API 应显示 running 与 expired，尚未回收的执行仍标记 current。
2. 两个 Reaper 同时执行，合计仅回收一次。再次扫描回收数为 0。恢复记录展示 WORKER_LOST、lease_revoked、失败和重新排队。恢复后计数为 recovery_count=1、retry_count=0。
3. 两个 OutboxDispatcher 并发发送，显式重投同一个 task.ready 事件。新调度进程把任务分配给 replacement。暂停场景额外在原 Worker 进程内使用原会话及执行标识调用续租和结果写回，检查两个返回值及新执行的所有权。
4. 终态需成功，并同时核对两条不同执行 ID 的用量账目，两笔 GPU 绑定均已释放，所有节点的运行计数、CPU、内存、GPU 占用归零，项目预留归零。两次启动的执行各有一条用量账目，禁止按重复消息另行计费。
5. 核对数据库 5 个已处理的任务 Outbox 事件，其中 ready 和 assigned 各 2 个，terminal 1 个。Redis 应确认 6 次写入，额外一次对应原 ready 事件。Worker 的 acknowledge_ready 在同一管道发出 XACK 和 XDEL，因此以 Redis 返回的消息 ID 核验写入次数，另确认就绪流已消费、普通事件流匹配投递记录。

旧执行的拒绝结果属于演练进程的直接观测，API 未虚构持久化的拒绝事件。完整的运行与恢复顺序可以在终端输出中复核。演练完成后全部临时数据随容器清理。

## 本轮实测

两组命令均以 0 退出。以下为同机 Docker 运行时记录的容器内 PID，重跑时会变化。

| 场景 | 原 Worker | 前后调度进程 | 运行、排队与成功阶段的 API 进程 | 旧执行结果 |
| --- | --- | --- | --- | --- |
| kill | 21 | 23 → 37 | 26 → 33 → 40 | SIGKILL 退出，不能恢复该进程 |
| pause | 20 | 22 → 36 | 25 → 32 → 39 | 原进程恢复，renew=False、finish=False，执行器同时记录 stale execution discarded |

两组均在过期时确认心跳时间冻结，回收后任务由 replacement 接管。并发回收及重复扫描合计一次恢复、零次业务重试。每组核对 5 条 Outbox 记录、6 次消息写入、2 个不同执行 ID 的账目和 2 条已释放的 GPU 绑定。两组任务最终均成功。
