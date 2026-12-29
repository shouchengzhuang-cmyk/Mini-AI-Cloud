# Observatory 网关请求追踪

Mini 同源控制台在 `MINI_OBSERVATORY_ENABLED=1` 且前端构建通过挂载检查后，调用 `install_gateway_traces(app)` 开启采集。默认关闭。无需修改数据库、转发目标或推理客户端。

## 如何定位一次推理

1. 在同一 Mini 进程向 /v1/chat/completions 或 /v1/completions 发起正常请求。通过身份鉴别、模型读取权限和请求校验后，网关才开始计时。
2. 读取响应头 x-observatory-request-id。这是服务端生成的 UUID，与对应的 ServingRequestUsage.request_id 一致。未通过路由检查的请求也可能有追踪，但没有用量行。
3. 用同项目的 API Key 访问 GET /api/v1/observatory/gateway/traces?limit=50。要求同时具备 MODEL_READ 和 USAGE_READ 权限。响应为 {"items": [...]}，按请求开始时间倒序，默认 50 条，可取 1–100 条。项目来自当前身份，查询参数不能扩大范围。
4. 按 request_id 匹配。先看 outcome，再读 events 中的 stage、elapsed_ms 和 detail。流式响应已发送 HTTP 200 后仍可能断开。pending 表示网关尚未确定结果，duration_ms 为空时收尾可能还在进行。

## 读懂时间线

- authenticated 为鉴权后的采集起点。started_at 是 UTC 时间，事件偏移使用单调时钟，单位为毫秒。duration_ms 包含网关收尾工作，不包含客户端渲染。
- route_selected、replica_acquired 在选路事务提交后记录服务和副本 UUID，同一事务内的两步没有独立耗时测量。dispatch 表示发起上游请求，headers 表示收到上游响应头。触发 fallback 时会保留多轮事件，顶层服务、副本、厂商和变体字段指向最近一次选中的路由。
- streamed 记录用户是否请求流式响应。first_chunk_ms 是网关读到首个非空数据块的时间。普通 JSON 响应经过缓冲，可能在结束时才取得该块。first_token_ms 只记录首个含非空 choices[].delta.content 或 choices[].text 的完整 SSE 事件。它是网关看到文本的时间，不能测量加速器生成单个 token 的时刻。角色声明、心跳、工具调用与用量帧不算文本。没有可识别文本或现有 SSE 观察器超过 1 MiB 保护上限时可能为空。原网关超时和用量计时仍沿用原有首块语义。
- response、stream_end、client_disconnect、error 描述网关处理结果。错误只保留受控错误码。stream_end 表示上游迭代正常结束，不保证模型输出完整或客户端已接收全部内容。
- release 的 released 表示成功释放副本请求计数。fence_rejected 表示代次或执行标识校验未通过，未修改该副本计数，原流程仍可登记用量。failed 表示释放事务失败，本轮跳过登记。没有选中副本时没有释放步骤。
- usage 的 recorded、already_recorded、failed、skipped_release_failed 分别表示用量行已提交、已存在、登记失败、因释放失败跳过。只有在上游返回有效用量且登记结果可用时才展示 total_tokens。缺失值保留为空。用量登记不代表发生资金扣款。

## 采集边界与验证

每个应用实例在内存中跨项目合计保留最近 256 个请求，每条最多 48 个事件。高并发时进行中的请求也可能被淘汰。实时窗口随进程重启清空。可选归档独立保留。查询返回当前项目的独立快照并禁止缓存。追踪不保存请求或响应正文、模型输入名、异常消息、凭据、上游地址或请求头。

用 python -m pytest -q tests/unit/test_observatory_gateway.py 运行隔离回归。测试经过实际 FastAPI 路由、网关和 SQLite 仓库，使用 HTTPX 测试上游注入流式分片、断连和回退，另覆盖释放与用量故障。此测试不访问真实模型服务，也不测量硬件性能。

## O4+ 独立归档

在需要共享的进程设置 MINI_OBSERVATORY_TRACE_URL，指向专用 postgresql+asyncpg 数据库。单机可用 sqlite+aiosqlite 绝对路径，CPU 演示自动使用资源目录内的 traces.db。未配置时保持原有响应和 256 条内存窗口。不要让测试指向现有部署。保持目录、数据库及连接配置仅服务账户可访问。

- 版本 v1 的建表定义在 api/trace_archive.py。首次访问在独立事务内创建 observatory_trace_v1 表、项目与请求复合主键、时间索引和分页索引。PostgreSQL 用事务级 advisory lock 串行建表和批量写入。此为新增旁路库，不变更 Mini 业务表或 Alembic 版本。回退时取消变量并重启，保留独立归档库。迁移到新结构前应先备份，再使用新版本表。
- 原接口附加 history=1，返回 archive、items、next_cursor 与 dropped。q 检索 UUID、错误码、路径、运行方式或结果，errors=1 选异常，stream=1 选流式。since、until 为 Unix 毫秒，左闭右开。before 原样传回上一页的 next_cursor。所有读取仍要求同一项目的模型和用量读权限。每页最多 100 条。按 UTC 开始时间与请求 ID 降序，跨主机先同步时钟。单次请求耗时使用该进程的单调时钟。
- 以服务端 request_id 同时关联 trace 与 usage。鉴权后入队一份开始记录，结束后再入队一次，保留异常、断开和释放结果。没有逐 token 写入。未收尾只说明缺少终态，不能据此认定请求还在运行。队列满 512 时丢最早写入，批次最多 64 条，等待 25 ms 合并。存储超时或异常时计入丢失并退避，实时采样独立可用。dropped 是该 API 进程的写入丢失次数，不等于请求数。进程崩溃会丢失未刷盘的队尾。终态优先，迟到的开始事件不会覆盖终态。
- 每项目上限 10000 条，7 天 TTL。查询立即过滤过期项，写入时清理，写入器空闲时每分钟再清理。数据库没有常驻清理进程时，过期行可留到下次清理。仅存结构化元数据，无用户文本、响应全文、凭据及原始错误。服务名来自当期服务列表，历史服务 ID 在临时项目重建后可能没有对应名称。
- 复验用 python -m scripts.observatory_archive_check，默认临时 SQLite。仅当明确指定专用临时 PostgreSQL 时才加 --disposable-pg。两个独立写进程结束后，两个新读进程分别读回同一项目的 16 条终态，其他项目为空。此项测试使用本机 Docker PostgreSQL 16 和 Windows 进程，直接验证追踪记录器及存储。网关鉴权、SSE 与断开另由 API 测试和 CPU 实机验证。

### 本机开销样本

同一脚本使用真实 ASGI Gateway、临时 SQLite 业务库、HTTPX 测试上游。每组 3 次预热、30 次串行普通请求。SQL 组归档为独立 SQLite，统计不含关机排空。宿主同时运行其他测试，本表不能推算并发上限或真实模型吞吐。

|模式|中位 ms|P95 ms|请求/秒|
|---|---:|---:|---:|
|关闭|49.12|68.12|19.41|
|进程内|53.37|71.15|18.08|
|进程内与 SQL|59.81|84.40|15.86|
