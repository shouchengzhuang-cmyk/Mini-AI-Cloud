# 任务租约与恢复证据

## 本地演练

按 [隔离演示说明](observatory-demo.md) 启动。控制面连接成功后，向同源的 `POST /observatory-demo/submit` 提交 `{"scenario":"lease"}`。该场景只接受场景名，目标是刚创建的单卡 Fake 任务。已有批次占满两台节点时任务会先排队。选中返回的任务，查看下面的过程。

1. 首次分配产生执行 ID 和资源预留。进入运行态后，DemoRuntime 等待至多两秒，调用 `scripts/observatory_lease.py`。
2. 帮助函数校验测试配置、命名 SQLite 内存库、Fake 运行时与资源、项目、节点、任务命令、执行 ID 及首次运行条件。只在目标仍运行且未取消时提前其截止时间。已有更早到期的其他任务时跳过注入。只在同一事务的 `recover_expired(limit=1)` 返回唯一目标任务时提交，否则回滚。
3. Mini 释放预留并撤销旧执行所有权，记录失败和恢复等待。Reaper 到期放行，全局调度器重新分配，第二次执行正常结束。此时 `recovery_count=1`、`retry_count=0`，两次执行 ID 不同，两个预留都有释放时间。另用 `{"scenario":"retry"}` 对照进程失败后的普通重试。

演练通过注入截止时间复现失租。Mini 只按所有权校验续租，若过期与回收分开提交，中途的心跳可能恢复租约。两步原子执行保证无需停掉整台 Worker 的心跳，因此演示轮询通常直接从运行切到恢复等待，不能据此要求捕获瞬时过期态。该入口不操作现有部署、物理设备或其他任务。真实过期扫描和孤儿任务改派由下方独立测试验证。

## 只读接口

`GET /api/v1/observatory/tasks/{task_id}/recovery?limit=128` 要求项目身份同时具备 `TASK_READ` 与 `WORKER_READ`。跨项目与未知任务都返回 404。该接口沿用 Observatory 门户的启用条件。返回时间采用 UTC。每组取最近 1 至 512 条，再按各自顺序正排。若任意一组省略了旧记录，`truncated` 为真。遇到读取期间任务版本变化，检查 `gaps` 并刷新。

| 字段 | 解释 |
| --- | --- |
| `status`、`current_execution_id`、`lease_state` | 当前任务状态、仍有所有权的可见执行、租约状态。数据库时钟超过截止时间即为 expired，尚待回收时所有权仍可能为 current。 |
| `attempts[]` | 按执行序号排列的 TaskExecution 与同项目同任务同执行的 ResourceReservation。执行表在结算前可保留 assigned，运行阶段以任务状态及事件为准。 |
| `fence` | current 是当前归属，lease_revoked 有过期回收的释放记录，superseded 表示已存在后续尝试，unobserved 表示凭现有记录无法证明。 |
| `events[]` | TaskEvent 的 sequence 顺序。续租也会更新版本，序号可以有间隔。回收清除执行 ID 后产生的事件保留空关联。 |
| `outbox[]` | 通过项目内任务 ID 筛选任务级投递记录。processed_at 是投递器的处理标记，attempts 统计投递失败次数。相同时间戳用 ID 稳定排序，不能推断因果。 |

接口不返回命令、环境、事件详情、投递载荷、原始异常或凭据。历史原始租约截止时间、逐次续租和拒绝旧写入的明细没有持久化。释放时刻只证实回收发生，不代表精确超时点。隔离演示在回收事务内用旧执行 ID 实际调用续租与完成接口，各自回滚保存点。提交后按项目和任务保存最近 128 份探测结果，只有响应包含对应执行时才返回 demo_check。重启后清空。正式实例不注入故障、不做探测。

## 复验

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/unit/test_observatory_recovery.py
```

测试使用独立内存库。两组调度演练分别保持原 Worker 在线或让其心跳过期，直接运行 Reaper、重新调度、尝试旧执行续租和回写，核验新执行可正常结算。其他用例覆盖项目和权限边界、脱敏、限量、非演示环境阻断，以及通过 ASGI 在同一个演示进程提交丢租任务和普通任务，确认普通任务只执行一次、两者最终释放资源。
