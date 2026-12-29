# STORM 与 Mini 的边界

`async with MiniBridge(workspace, emit, nodes=2) as bridge` 创建一次独立实验。桥直接调用 Mini 的 `GatewayService.forward`，在到模拟器的链路上走真实 HTTP。没有启动外部控制面、Redis、Docker、GPU 或 CPU 模型。这里测得的时间包含 Mini 路由和本地 HTTP 开销，不含 Web 前端或公网往返。

每次运行在独立 SQLite 内存库创建 Mini 表、Project 和配额。单连接池串行处理事务，另保留一个连接避免查询取消时数据库消失。不同请求可以并行转发。workspace 留给编排器保存实验记录，桥退出即释放内存库。这里不验证 PostgreSQL 跨进程锁竞争。tenant 是同一实验内的合成负载标签，不提供租户鉴权。

## 计时口径

STORM 请求 E2E、首文本、ITL、排队、暂停和故障恢复均用 Python 的高分辨率单调时钟 `time.perf_counter()`。记录中的 `environment.clock_scope=storm_observer` 只描述这组观测。`gateway` 事件的原始 `first_chunk_ms`、`first_text_ms` 沿用 Mini 自身的 `time.monotonic()`，不参与实验的 TTFT 汇总。二者起点、精度可能不同。单次分块含多个 token 时，仅保留可观测的分块时间。

## 数据和控制路径

1. 编排器持有模拟进程，调用 `sync({replica_id: base_url, ...})` 更新全量副本。仅可信的进程内调用方可传入自有回环端口；严格限定 `http://127.0.0.1:端口`，不允许代理、重定向或 URL 凭据。新端点必须先通过 GET /health。已存在且未变化的端点不重复探测。健康变化由编排器撤出或发起故障。
2. rN 固定映射到 w((N−1) mod nodes + 1)。每个端点提供一个合成槽位，`scheduler.serving.choose_single_node_gang_placement` 仅在绑定的节点验证单槽放置，`allow_fake=True`。真实 Mini Worker 记录、会话和心跳由实验控制器维护，不起批任务 WorkerService。硬件库存保持零卡。该步骤没有做跨节点优化，选择哪个 rN 接收请求由 STORM 路由器负责。
3. 每个 rN 对应一个单副本 Fake 服务。Mini 仓库执行 reconcile、bind、loading、running、health 和续租。STARTING 时提交第二个 execution 的竞争申请并确认拒绝。默认租约 90 秒，每 5 秒续租，保留完整请求和探测的等待空间。audit 查询真实服务、执行、Worker、租约、在途数与账本数量。稳定时应有 `ok=true`；完成全部请求并 `sync({})` 后还应核验 active_leases、active_requests、online_workers 均为 0。
4. `request(rN, payload, "req-1", "tenant-1")` 通过项目和服务名取得 Mini 副本占用，Gateway 将模型改写为 storm-sim，发送 POST /v1/chat/completions。只传受限数字请求标识 X-Storm-Request。流式请求显式开启 include_usage。关闭 Mini 跨厂重试。仅当桥在 Gateway 转发前明确拒绝时，编排器才会在同一超时预算内排除原副本并重新选址一次。每次选址写 route，两次之间写 retry。超时、断流、撤销和转发后的 HTTP 错误不重发。后续新请求按实时状态选址。用 trace_id 关联 Mini request_id 与实际用量。emit 只写标识、状态、计时和释放/记账结果，不写正文、密钥或端点。
5. 缩容先关闭新请求准入，等待原流正常结束或取消，再退役旧 execution。故障则立即隔离。lease 仅针对目标执行，heartbeat 影响同 Worker 所有在用副本。实验控制器尝试竞争绑定，压短最后一份租约并停止续租，等待 SQLite 秒级时钟跨过截止时间，再运行 Mini 心跳摘除和过期回收。此时长是故障注入窗口，不能解释成生产超时。recover 重新探测、发布新执行并实际尝试旧执行续租，旧执行若成功则回滚。心跳恢复还会更换 Worker session。已撤销执行的迟到流不会作为成功结果发布，回收已清空在途数时，Mini 可能拒绝旧请求的释放和记账；查看 gateway 事件的 usage 字段。

## 读数

TTFT 从桥收到请求至解析出第一条非空文本 delta，ITL 为相邻非空文本事件的到达间隔。原生模拟器每个文本事件发一个合成 token。其他上游可能把多个 token 合入一个事件，此时仅保存分块间隔 `chunk_intervals_ms`，逐 token ITL 和 TPOT 缺失。Gateway 的 first_chunk_ms 可以包括角色空帧。非流式 TTFT 为 null、ITL 为空。成功响应按上游 completion_tokens 计数。错误流的 tokens 仅表示已观察的文本事件数，不能用于计费。单帧必须小于 1,000,000 字节，缺失 DONE、缺失 usage 或中途断链均不作为成功返回。

## 验证

在集成后的 Mini 仓库使用已有开发环境运行 `python -m pytest -q tests/unit/test_storm_bridge.py tests/unit/test_serving_scheduler.py`。测试用随机回环端口和独立内存库，覆盖并发转发、UTF-8 拆包、非流式用量、429、错误帧、断链、不重复入账、取消时排空、租约及心跳隔离、恢复和旧流迟到。这里不依赖已启动的服务。
