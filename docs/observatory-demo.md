# Observatory 本机联动演示

在 Mini 控制面工程根目录运行。依赖来自本仓锁文件的默认开发组，含 aiosqlite 与 fakeredis。前端需先在相邻的 `Convergence/web/observatory` 执行 `npm ci` 和 `npm run build`，确认 `dist/observatory.json` 与其余构建文件同版。

```powershell
uv sync --frozen
.\.venv\Scripts\python.exe -m scripts.observatory_demo --port 8891
```

打开 [本机控制面](http://127.0.0.1:8891/observatory/)。必须使用相同的 127.0.0.1 地址。若独立存放前端，启动前将 `MINI_OBSERVATORY_DIST` 指向完整的 dist 目录。门户返回 503 时检查构建清单、资源摘要和路径，重新启动。按 Ctrl+C 停止。外部启动器也可传入 `--stop-file` 加一个唯一且尚不存在的文件路径。启动器在该路径创建标记后，服务会停止接收请求，等待 Worker 和控制器退出。每次启动用新路径。

## 现场操作

启动时先注册两台 Worker，再提交一批任务。若进入页面时已结束，可从界面重新提交。

|操作|输入与可核对的现象|
|---|---|
|批量提交 `batch`|两个优先级 60 的四卡任务各延时约 20 秒。另一个优先级 50 的四卡任务延时约 5 秒。资源空闲时两个高优先级任务分别占满两台节点；第三个任务排队，查看调度拒绝、当时的候选快照和设备预留。|
|取消运行中的长任务|查看取消事件、资源释放和新任务分配。新调度可能很快占用刚释放的卡，应同时检查执行记录和预留的释放时间。|
|故障重试 `retry`|单卡任务首次由替身执行器返回退出码 1，Mini 依照重试策略重新排队。第二次返回 0。核对 failed、retrying、两次 running 的不同 execution ID 以及最终 succeeded。|
|[租约过期](observatory-recovery.md) `lease`|首轮运行后撤销旧执行，观察旧续租和写回被拒，核对第二次分配。|
|单次提交 `single`|单卡任务约 5 秒后成功。可对照日志、设备占用和任务结束后的释放情况。|

时长为替身执行器中的等待参数。轮询、排队、启动和资源竞争会增加总时长。观察到的状态变化取自真实服务，前端刷新可能跳过短暂状态，按任务时间线复核。

## 推理链路

在 Gateway 点流式或普通请求时按需拉起 CPU 节点和本机 HTTP 替身。缺失模型请求可独立运行。入口固定请求内容和目标，三种场景为 stream、normal、missing。响应返回网关状态码及关联 ID。[追踪语义与边界](observatory-gateway.md)。

## 执行与安全边界

- 实际运行 Mini FastAPI、GlobalScheduler、两套 WorkerService、心跳、TaskExecutor、Outbox、Reaper、原有权限和日志链路。CPU、内存和每台四张 GPU 均为演示容量。FakeComputeRuntime 的扩展提供延时、首轮失败和单任务租约过期演练，不执行用户命令、不拉取镜像、不接入真实 GPU。镜像摘要是本地策略样本。
- SQLite 使用仅限本进程的命名内存库。单连接队列隔离各会话事务，另一条保活连接确保取消操作不会销毁内存库。FakeRedis 在进程内共享。主线健康响应中的 postgresql、redis 为既有检查键名，在这里对应 SQLite 和 FakeRedis。此环境不能验证 PostgreSQL 行锁、分布式并发或物理设备性能。
- 入口仅监听 IPv4 回环，限制 Host、来源与路径，写请求必须有完全一致的 Origin。该环境只适用于可信单用户设备，本机其他程序可构造同源请求。禁止转发端口或作为生产入口。
- 仅隔离脚本提供 `POST /observatory-demo/session`。凭据限该进程中的演示项目，20 分钟有效，最多保留 8 个活动会话；断开时调用 `POST /observatory-demo/logout` 撤销。密钥通过请求头传递，禁用访问日志。入口仅放行门户所需的查询、三种固定推理探测的 `POST /observatory-demo/probe`、四种任务预设的 `POST /observatory-demo/submit`、已有取消接口及会话管理。即使演示账户具有库存读取所需的管理权限，也不能通过入口提交任意容器或修改成员。
- 进程退出即丢弃内存库、队列、凭据和旁路证据。重新运行得到全新的演示项目。

## 回归

```powershell
.\.venv\Scripts\python.exe -m pytest -q tests/unit/test_observatory_demo.py
```

测试在进程内调用 ASGI，覆盖跨源拦截、会话轮换、禁用任意写操作、实际调度排队、取消、释放、失败重试和日志。浏览器体验、静态资源完整性和真实端口启动需另测。
