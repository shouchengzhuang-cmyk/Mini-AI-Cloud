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

每个应用实例在内存中跨项目合计保留最近 256 个请求，每条最多 48 个事件。高并发时进行中的请求也可能被淘汰。没有跨进程汇总或持久化，重启后清空。查询返回当前项目的独立快照并禁止缓存。追踪不保存请求或响应正文、模型输入名、异常消息、凭据、上游地址或请求头。

用 python -m pytest -q tests/unit/test_observatory_gateway.py 运行隔离回归。测试经过实际 FastAPI 路由、网关和 SQLite 仓库，使用 HTTPX 测试上游注入流式分片、断连和回退，另覆盖释放与用量故障。此测试不访问真实模型服务，也不测量硬件性能。
