# O6 · Docker GPU 副本路由

仅对 `runtime=vllm`、`runtime_type=docker`、`gpu_count>0` 的服务增加网关条件。CPU、Fake 和 Kubernetes 沿用原来的选择规则。

- [模型目录](../repositories/gateway_routing.py) 只列出至少有一个满足条件的健康副本的模型。租约须存在且仍有效，Worker 必须存在且未离线。专用 vLLM Worker 用 `DRAINING` 禁止批任务放置，仍可接收推理。
- [真实转发](../repositories/services.py) 先锁服务，按序锁定当前代次的健康副本，再用数据库实时时钟检查租约。PostgreSQL 使用 `clock_timestamp()`，避免事务开始后等待锁的时间被忽略。SQLite 使用 `julianday`。全部副本失效时不递增活动请求数或轮询游标，网关保留 `NO_HEALTHY_REPLICA` 记录。检测发生在路由取得使用权时，未承诺整个流式请求期间租约不再变化。
- [Worker 接管](../repositories/workers.py) 在会话 ID 改变的注册事务中，锁定并使该 Worker 的旧 Docker GPU 服务租约过期。以 UUID 判断会话变化，即使时间戳相同也生效。路由读取 Worker 状态时不反向获取 Worker 行锁。已保存的启动证据不能延长租约。过期只阻止新请求，容器清理仍由控制器负责。

在 Mini 根目录执行 `python -m pytest -q tests/unit/test_o6_routing.py`，使用私有 SQLite 和 HTTP 替身核对真实网关、接管及兼容性。另用 `scripts/test_live_isolated.sh -q tests/integration/test_o6_routing.py` 验证 PostgreSQL 副本行锁等待期间租约过期。后者需要独立容器环境，测试不使用 GPU。
