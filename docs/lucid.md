# Mini-AI-Cloud · 从问题找到代码

在 Mini 仓库根目录用 Python 3.12 和 uv 准备隔离环境。教学测试用临时 SQLite、模拟设备和测试替身，不需要运行 Docker、访问真实数据库或启动硬件。先预测再运行，按案例字母定位同名测试。案例 D 控制两个调度器的交错顺序，不能证明数据库所有隔离级别。

~~~sh
uv sync --locked --python 3.12
uv run --locked pytest -qs tests/integration/test_lucid.py
~~~

第一遍只看 A、C、F。分别找任务从哪一刻算运行、两卡任务占了哪台机器、旧结果为何不能覆盖新尝试。箭头标出建议阅读顺序，包含跨事务的步骤与并列对照的入口。其余路径按问题查。[ORBIT](orbit.md) 与 [STORM](storm.md) 是两个独立实验。

## 请求怎样变成一行任务

[`create_task`](../api/routes/tasks.py) → [`TaskCreate`](../api/schemas/tasks.py) → [`TaskService.create`](../api/services/tasks.py) → [`TaskRepository.create_queued`](../repositories/tasks.py)

提交一个空命令试试。路由以 TASK_CREATE 校验权限，TaskCreate 约束字段，服务层处理项目、超时和请求摘要，再在事务中建任务及排队记录。201 给出编号和状态，完成时间要等执行尝试写回。

空命令应在入口就被拒。把错误推给执行端会占用排队位置。演示预置队列与普通用户提交走不同入口。

案例 A · 对照 [`test_task_create_rejects_invalid_command`](../tests/unit/test_task_schema.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 重发请求会不会排两次

[`TaskService.create`](../api/services/tasks.py) → [`_resolve_existing`](../api/services/tasks.py)

响应途中断线。带上同一项目下原来的 Idempotency-Key 和相同规范化内容，服务按请求摘要复用原任务。写入竞争失败时还会回查原记录。

同键改命令应当冲突。去掉键再发一次，不能指望事务自动识别两次业务意图相同。

案例 G · 对照 [`test_api_idempotency_reuses_task_and_rejects_changed_payload`](../tests/integration/test_tasks_api.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 先排任务，再排机器

[`GlobalScheduler.run_once`](../scheduler/global_scheduler.py) → [`SchedulingRepository.choose_candidates`](../repositories/scheduling.py) → [`effective_priority`](../scheduler/policies.py)

从有界候选池挑任务。依次比较是否已有不可调度原因、负有效优先级、项目主导份额、排队序号和标识。等待老化最多加到 100。每次尝试结束另开事务重新取候选，避免整批拿着旧资源。

首项没地方放，其他任务仍可能推进。项目占全局资源的份额与单节点试放占比是两个量。

案例 B · 对照 [`test_unschedulable_high_priority_task_does_not_block_viable_task`](../tests/integration/test_global_scheduler_batch.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 哪里装得下

[`evaluate_snapshot`](../scheduler/policies.py) → [`_available_gpu_memory_mb`](../scheduler/policies.py)

一台 Worker 一次检查。在线、未超额、并发、运行时、CPU、内存、标签、污点都要过关。只考虑健康未分配的卡，再看型号、每卡显存和数量。按空闲显存、总显存、UUID 升序取足，缺空闲读数才用总量。

记录的是最先触发的拒因。到显存筛选时合格卡数不够，可能先前就缺空卡。不能相加两张卡的显存来通过单卡门槛。

案例 C · 对照 [`test_global_scheduler_gpu_best_fit_orders_by_free_memory`](../tests/unit/test_scheduler_policies.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 负数为什么能胜出

[`choose_placement`](../scheduler/policies.py) → [`DecisionRecorder.observe`](../scheduler/evidence.py)

放后 CPU、内存、卡占比分别为 c、m、g。取 d=max(c,m,g)，纯 CPU 任务遇有卡机时 p=1，否则为 0。Spread 比 (d,p,运行数)，Binpack 比 (p,−d,−c,−m)，均升序，再用 Worker 和设备标识序列破平。卡分母含清单中已占和不健康的卡。

快照输出落点建议与拒因。可选证据在提交后才发布，上限 64 个节点。看到候选第一名也要看落账结果。

案例 C · 对照 [`test_c_policy`](../tests/integration/test_lucid.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 两个人同时看见最后一张卡

[`SchedulingRepository.place`](../repositories/scheduling.py) → [`ResourceReservation`](../models/scheduling.py) → [`ReservationGPUDevice`](../models/scheduling.py)

调度器带着候选、任务及设备标识进入放置事务，重读任务、配额、Worker 和设备，记录执行代次、预留、绑定与待发事件。精确绑定路径下同卡只能有一条未释放关联。

若只读一次快照，两名调度者都可能选中它。看第二次复核的冲突及仅一条活动绑定。SQLite 复现交错，PostgreSQL 行锁另验。

案例 D · 对照 [`test_d_race`](../tests/integration/test_lucid.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 设备插件何时接管

[`GlobalScheduler.run_once`](../scheduler/global_scheduler.py) → [`AdmissionRepository.admit_batch_task`](../repositories/admission.py) → [`TaskRepository.take_global_assignment`](../repositories/tasks.py)

Kubernetes 带卡任务先按去掉设备需求的视图筛主机，再按厂商、类型、配置与池容量准入。插件路径延后指定物理设备。模拟 Ascend 测试断言预留 2 个 NPU、0 条具体卡绑定。

继续读领取条件。带卡时它要求有效绑定数等于需求。此夹具在准入后直接尝试领取会得到空，不能据准入测试宣称已执行。这里不需要物理设备。

案例 A · 对照 [`test_ascend_batch_uses_typed_quota_without_database_device_binding`](../tests/integration/test_global_scheduler_batch.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 谁领取和运行

[`Scheduler.claim_for_worker`](../scheduler/scheduler.py) → [`TaskRepository.take_global_assignment`](../repositories/tasks.py) → [`TaskExecutor.execute`](../worker/executor.py)

global 模式按 Worker 与会话找已分配任务，复核预留并进入 preparing。执行器准备环境、启动运行时、收日志、等待并提交结果。另一种领取模式优先试消息里的编号并允许有界扫描。

只看到 assigned 不能说已经在执行。Fake 路径能查状态、日志和账本，不能说明容器真的启动。

案例 A · 对照 [`test_a_lifecycle`](../tests/integration/test_lucid.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 什么状态能接在运行之后

[`ALLOWED_TRANSITIONS`](../core/state_machine.py) → [`ensure_transition`](../core/state_machine.py) → [`TaskStatus`](../core/enums.py)

用当前状态查目标集合。常规成功从 running 到 succeeded。失败、超时、被抢占有可选重试边，重试到点再排队。状态图约束合法方向，业务代码还要检查归属与重试条件。

queued 不能直接跳到 succeeded。续租也能增加版本，不能要求时间线事件编号毫无间隙。

案例 A · 对照 [`test_illegal_task_transitions_are_rejected`](../tests/unit/test_state_machine.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 两种存活信号

[`Heartbeat.beat_once`](../worker/heartbeat.py) → [`TaskRepository.renew_lease`](../repositories/tasks.py) → [`Reaper.run_once`](../api/services/reaper.py)

先逐尝试续租，再更新 Worker 心跳。续租失败可设置 ownership_lost。回收循环在不同事务中处理陈旧节点、过期执行、到期重试。

只让心跳过期，任务仍可能运行且保留一张卡。若按离线标记立即再分配，就会同时承诺同一份容量。

案例 E · 对照 [`test_e_recovery`](../tests/integration/test_lucid.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 回收后还要等什么

[`TaskRepository.recover_expired`](../repositories/tasks.py) → [`TaskRepository.release_due_retries`](../repositories/tasks.py)

以数据库时间查活动且租约已过期的任务，锁定、处理旧尝试并按取消、抢占、恢复次数等条件分流。可重试且到点才回 queued，重新产生 task.ready。

单看节点恢复上线无法推断旧任务结果。已经取消或次数耗尽不能承诺再排一次。

案例 E · 对照 [`test_reaper_marks_worker_offline_and_requeues_expired_lease`](../tests/integration/test_recovery_and_outbox.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 迟到的结果该给谁

[`TaskRepository.finish_execution`](../repositories/tasks.py) → [`TaskRepository._session_owns_execution`](../repositories/tasks.py) → [`TaskRepository._owned_task`](../repositories/tasks.py)

完成路径在锁内核对当前 Worker、execution_id 和活动状态。传入会话时再核对注册代次。新的执行已接手后，旧完成返回 accepted=False。并列对照 _owned_task，另一些受保护写路径会抛 StaleExecutionError。

租约到点只使任务可以被回收。若完成先拿到锁且条件仍成立，不能仅凭时间断言拒绝。围栏也不能撤回已经发生的外部副作用。

案例 F · 对照 [`test_f_fencing`](../tests/integration/test_lucid.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 什么时候能再分配

[`ReservationRepository.release_and_settle`](../repositories/reservations.py) → [`UsageLedger`](../models/usage.py)

按执行号找活动预留，锁定后扣回 Worker 计数、释放具体关联与项目额度。已开始的执行有对应的用量记录。已无活动记录时返回 False。

按任务号而非执行号结算可能误扣重试的额度。一个任务一次成功也可能有两次已开始的尝试。

案例 A · 对照 [`test_a_lifecycle`](../tests/integration/test_lucid.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 消息发送前后各有一次提交

[`OutboxRepository.add`](../repositories/outbox.py) → [`OutboxDispatcher.dispatch_once`](../api/services/outbox.py) → [`OutboxRepository.mark_processed`](../repositories/outbox.py)

任务变化与待发事件共同提交。派发器另行认领并发布，再按持有者标记完成。发不出去时记录失败供重试。

发布后、标记前退出，同一 event_id 可能送达两次。消费者需要能识别重复。它与提交接口的幂等键作用于不同位置。

案例 H · 对照 [`test_outbox_dispatch_is_at_least_once_after_publish_before_mark`](../tests/integration/test_recovery_and_outbox.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 谁负责转发与收尾

[`GatewayService.forward`](../api/services/gateway.py) → [`GatewayService._forward_route`](../api/services/gateway.py) → [`GatewayService._stream_response`](../api/services/gateway.py) → [`GatewayService._close_upstream_and_finalize`](../api/services/gateway.py) → [`GatewayService._finalize_request_inner`](../api/services/gateway.py) → [`GatewayService._persist_request_finalization`](../api/services/gateway.py) → [`GatewayService._release_request_attempt_inner`](../api/services/gateway.py)

模型请求由 Gateway 选可用上游，再按普通响应或 SSE 事件流处理。连接、首个内容和整体有不同时间预算。下游断开也要关上游、记录结果和释放在途占用。

流中断走 finally，关闭上游后在收尾路径调用 _release_request_attempt_inner。另一个名字相近的 _release_request_attempt 用在转发前失败并准备回退时。两条路径都要释放本次占用，已发出的内容不能靠换副本重播。

网关 · 对照 [`test_gateway_downstream_send_failure_closes_upstream_and_releases_request`](../tests/unit/test_gateway.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 外部创建成功，本地写失败

[`KubernetesRuntime.prepare`](../worker/kubernetes_runtime.py) → [`KubernetesRuntime.start`](../worker/kubernetes_runtime.py) → [`TaskExecutor.execute`](../worker/executor.py)

先准备暂停的 Job，存下能核验身份的运行句柄，再放行。保存失败需要补偿。后续操作还要检查对象身份以及 Pod 受谁控制。

误删同名替换对象会影响新任务。已有持久句柄且要交接的运行对象也不能一律清理。

容器 · 对照 [`test_handle_persistence_failure_compensates_suspended_job`](../tests/unit/test_executor_kubernetes_lifecycle.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 撤掉故障后怎样才算恢复

[`Experiment._inject`](../storm/experiment.py) → [`MiniBridge.fault`](../storm/bridge.py) → [`choose`](../storm/router.py) → [`MiniBridge.recover`](../storm/bridge.py)

预设与流量计划交给演练器，故障落在指定副本、节点或网络等对象，路由根据当次候选选副本。用同一请求和故障标识查事件及恢复核验。

取消注入只说明动作撤销。重叠故障可能仍遮住目标，恢复要核对健康证据。请求路由和批任务评分分开讲。

演练 · 对照 [`test_overlapping_network_faults_delay_individual_health_confirmation`](../tests/unit/test_storm_lifecycle.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 能否直接把建议写回

[`begin_read_view`](../api/services/orbit_snapshot.py) → [`render_snapshot`](../api/services/orbit_snapshot.py) → [`shadow_decisions`](../api/services/orbit_snapshot.py) → [`change_policy`](../repositories/scheduler_policy.py)

快照从一致视图脱敏导出。影子对同一视图独立试放，不累计预留。写入按项目串行，复核身份、Owner、请求与预期版本，回滚追加新版本。

版本 0 和 2 即便同名也不能互换。已有尝试与租约沿原路径完成，离线导入不授予控制权。

案例 J · 对照 [`test_apply_and_rollback_reach_two_controllers_and_preserve_active_lease`](../tests/integration/test_orbit_api.py)。在文件内搜索链接文字，先读输入和最后一条断言。

## 复验到底执行了哪些事

[`Batch.replay`](../scripts/orbit_runtime.py) → [`Batch._take`](../scripts/orbit_runtime.py) → [`Batch._execute`](../scripts/orbit_runtime.py) → [`Batch.reset_queue`](../scripts/orbit_runtime.py)

演示释放固定队列，调度器、领取、模拟执行、结算在隔离程序里运行。检查完成集、活动预留与策略，收尾重建队列。

这会改变隔离库。教学只读回放绝不调用此方法。它也没有覆盖独立 Worker 进程、真实加速器或全部外部运行时。

案例 I · 对照 [`test_fake_control_plane_replay_restart_and_rollback`](../tests/unit/test_orbit_demo.py)。在文件内搜索链接文字，先读输入和最后一条断言。
