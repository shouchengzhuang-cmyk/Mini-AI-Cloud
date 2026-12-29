# O6.7 硬件验收工具包

当前证据上限为 L2，真实硬件状态为 `REAL_HW_NOT_RUN`。在 Mini 仓库根目录、已按本仓 `uv.lock` 准备好的 Python 3.12 环境执行。以下两条命令不需要 GPU、Docker 后台、联网或访问既有控制面。

```bash
python -m scripts.o6_kit
python -m pytest -q tests/unit/test_o6_kit.py
```

第一条仅读取操作系统、Python 版本、命令在 PATH 是否存在及两个验收契约文件是否在位。命令不可见不能证明没有硬件。测试通过 SQLite 内存库运行真实调度和 Observatory 路由，容器命令及设备用测试替身代替。测试不具备升级 L3 的权限。

## 四档准备与时间预算

以下为轻量聊天模型、缓存齐备、网络与驱动已通时的工程预算，包含核验和清理缓冲。容量是本方案的起步建议，不能当作厂商最低规格。跨节点按所有实例同时计时。

| 档位 | 建议最低起步配置 | 预计占用 | 进入下一步的条件 |
| --- | --- | --- | --- |
| 单卡最低成本 | 1 台 Linux、4 vCPU、16 GiB RAM、1 张独占 NVIDIA GPU，计算能力 ≥ 8.0，建议 16 GiB 显存 | 30–60 分钟 | 主机与容器 UUID、计算、推理、SSE、释放及复用全部有证据 |
| 双卡调度 | 1 台 Linux、8 vCPU、32 GiB RAM、同型号独占 GPU 2 × 16 GiB，模型支持 TP=2 | 60–90 分钟 | 两张卡均有独立计算峰值、完整身份匹配，第二个双卡任务被阻塞后获得两卡 |
| 多节点 | 两台各满足单卡档的节点、独立控制面、隔离内网、共享 PostgreSQL 与 Redis | 2–4 小时，合计 4–8 GPU 小时 | 两节点分别通过单卡档，再经真实 Worker 联调跨节点放置、故障改派、租约及用量 |
| 昇腾独立 | 1 台符合 Atlas A2 / 910B 契约的 Linux 节点、1 个独占 NPU、建议 8 vCPU、32 GiB RAM，HBM 按模型核算 | 2–4 小时 | 独立检查 CANN、NPU 可见性、运行时、模型和硬件指标，无 CUDA 等价推断 |

前两档有本工具自动化路径，多节点和昇腾档仍需分别执行下文的联调。先准备下列离线材料，再安排计费时段。

- 锁定 Mini 源码、`uv.lock` 的依赖缓存（含 dev 组 aiosqlite 和 httpx）、同版 Observatory 构建产物、Docker Engine 与匹配驱动的 NVIDIA Container Toolkit。预缓存后可在独立环境执行 `uv sync --offline --locked --all-groups`。用仓库的 `python -m scripts.validate_nvidia_runtime` 和 `python -m scripts.validate_ascend_runtime` 复核契约。
- 从 `runtime_profiles/nvidia-vllm-k8s.acceptance.json` 读取精确镜像摘要并提前保存在目标平台的 Docker 缓存，核对实际可按该引用 inspect。工具复用该镜像和版本约束，实际启动走 Docker。镜像须提供 python3、PyTorch、httpx、vLLM 与容器内 nvidia-smi，且 python3 -I 须能导入 torch 与 httpx。主机须能使用本地 `/var/run/docker.sock`。不使用远程 Docker 上下文。
- 提前准备有权使用的轻量模型，建议 0.5B–1.5B、短上下文、带聊天模板、支持 safetensors、无远程自定义代码。只读平铺目录至少包含 config.json、tokenizer.json 和完整权重，仅接受 scripts/o6_kit.py 内列出的标准元数据名和 model.safetensors 或 model-00001-of-00002.safetensors 格式的权重。使用实体副本，拒绝软链接、硬链接、嵌套目录和列表以外的文件。请单独检查元数据中没有凭据。预留镜像解压、模型副本及编译缓存空间。
- 等候、下载和排障都可能计费。用实际报价乘节点数和计费上限，另计存储与流量。先用单卡完成闭环再升级。驱动、镜像、设备可见性验证失败时及时退出，保留证据后关停计费实例。工具不创建、不续租、不关停云主机。

## 未来获得硬件授权后

只在独占、无正式服务、允许销毁本轮容器的 Linux 测试机使用。先在该机器确认驱动、设备身份、镜像和本地模型来源，禁止 MIG、MPS、共享 GPU 和未知设备归属。下列环境变量表示待提供的本地路径与完整物理 UUID，输出目录须全新且父目录已存在。

```bash
python -m scripts.o6_kit --execute --isolated --device "$GPU_A" \
  --model "$MODEL_COPY" --output ./o6-single
python -m scripts.o6_kit --execute --isolated --device "$GPU_A" --device "$GPU_B" \
  --model "$MODEL_COPY" --output ./o6-dual --telemetry
```

执行必须同时提供两个开关、一个或两个不同设备 UUID、模型和输出路径。`--telemetry` 额外使用短寿命采集进程及本轮专属临时目录读取设备指标。采集不可用时保留空值。输出只保留白名单数据，不采集完整环境、进程列表、提示或回复、模型路径、凭据、原始设备 UUID 或 Docker 日志。设备与执行用每轮独立的别名关联。

| 验收项 | 操作及判定 |
| --- | --- |
| 1 环境及驱动 | 复用 NvidiaSMIInventoryProvider，读取驱动版本、架构、显存。命令失败、空库存和格式错误不会判为正常。 |
| 2 可见设备 | 选择完整宿主 UUID 集合，排除重复、Fake、不健康或已有计算进程的卡。容器内重新查询可见 UUID 并逐项比对。 |
| 3 部署 | 用已缓存的固定摘要镜像创建本轮容器，不拉取镜像，不发布端口，网络为 none，挂载只读模型，禁提权。 |
| 4 计算与显存 | 每卡运行 CUDA 1024×1024 FP32 全一矩阵乘法，逐元素核对 1024，记录 PyTorch 分配峰值并检查两个张量已释放。 |
| 5 调度及绑定 | 真实 GlobalScheduler 预留私有项目设备，按项目、任务、执行、Worker 与未释放的绑定反查 UUID，再传入 Docker。仅用私有调度库，主机 CPU 等背景容量为固定实验值。 |
| 6 模型 | 两轮各自启动 vLLM，每轮最多等待约 8 分钟。核对健康和版本、每张目标卡在模型就绪后显存占用上升、普通响应非空及正的完成词元数。复用 DockerVLLMRuntimeAdapter 的 CUDA 探针核对可见 UUID 及采样前后稳定的模型进程 PID 在各目标卡上的显存占用。显存增量不能单独证明每个算子都在 GPU 上运行。 |
| 7 SSE 及取消 | 第一轮验证完整 SSE 后另发请求，中途关闭。请求前要求 running 与 waiting 均为零，首个内容块到达且流仍开启时要求 running 为正。关闭后轮询相同标签组，约 10 秒内两项均回零才记录 idle_after_close_ms。计数变化只证明观察到引擎忙转闲，不能证明本次生成因客户端断开而中止。 |
| 8 竞争 | 在首任务持有全部目标卡时提交等量竞争任务，要求保持排队。另向引擎并发发出两次短请求。 |
| 9 故障恢复 | 终止本轮容器，核对退出码 137，向私有库回报失败，观察释放。原排队任务重新获得全套设备，在新容器中重做 CUDA 计算、模型加载、逐卡占用核验和普通推理。第二轮缺少有效生成结果将阻止通过。脚本显式回报故障，Worker 崩溃与租约另见[进程演练](observatory-process-drill.md)。 |
| 10 Observatory | 通过真实项目权限依赖和 ASGI 设备接口检查各阶段的库存、绑定、来源和释放。该私有进程注入测试主体，不提供可外部连接的认证入口。 |
| 11 报告 | 每阶段即时写入脱敏 `samples.jsonl`，结束生成 `report.md`。两轮模型证据按 cycle 区分。成功只标记 PENDING_REVIEW。若指标缺失、标签不符、只有零值或未见回零，记录 disconnect-idle-unknown，继续恢复演练和清理，最终标记 NOT_VERIFIED 并返回 1。复核镜像、模型摘要、设备别名与执行链后再人工判断证据等级。 |
| 12 清理 | 仅删除本轮带随机运行标识的容器及匿名卷。先按标签和完整 ID 核验归属，保留报告、镜像和模型。清理未确认时报告失败。 |

可用 `tail -f ./o6-single/samples.jsonl` 观察阶段变化。普通 SIGTERM 及 Ctrl+C 会进入清理流程。SIGKILL、掉电或 Docker 故障可能使清理中断，此时先从首行取得 run_id，再用 `docker --host unix:///var/run/docker.sock ps -a --filter "label=mini.observatory.o6=$RUN_ID" --no-trunc` 核对本轮遗留容器。确认名称、标签与 ID 全部一致后在测试机按完整 ID 清理，不要执行全局 prune。

## 单独核验 Observatory 与扩展档

私有 SQLite 不对外监听。实时浏览器验收另用完整隔离部署，按 [Mini 启动与鉴权](../README.md) 准备专用数据库、队列、项目和真实 Worker，确保所有地址均指向本轮测试环境。在该隔离 API 启动前设置以下变量。禁止让该 Worker 与上文工具同时使用同一张卡。

```bash
export MINI_OBSERVATORY_ENABLED=1
export MINI_OBSERVATORY_DIST="$OBSERVATORY_DIST"
export MINI_DEVICE_METRICS_DIR="$PRIVATE_METRICS_DIR"
python -m uvicorn api.main:app --host 127.0.0.1 --port 8897
```

在同机同用户的独立终端指定同一绝对私有目录，执行 `python -m worker.device_metrics --worker-id "$WORKER_ID" --vendor nvidia`。打开 [本地 Observatory](http://127.0.0.1:8897/observatory/)，使用具备 TASK_READ 与 WORKER_READ 的本轮项目身份，核对 Worker 的设备页和 `GET /api/v1/observatory/workers/{worker_id}/devices`。采样过期需重新采集。真实部署的 Gateway、服务控制器、Worker 心跳与浏览器链路未由本工具自动启动。

多节点档先逐台验收，再按[设备决策](o6-decisions.md)检查 Worker session、物理卡唯一归属和[共享调度证据](observatory-redis-evidence.md)。Kubernetes 档需另行验证 Pod UID、节点和 PodResources，不能把容量槽当物理卡。昇腾档按 `runtime_profiles/ascend-vllm-k8s.acceptance.json` 准备匹配 CANN、torch_npu、vLLM Ascend 和运行镜像，使用 `python -m scripts.ascend_runtime_acceptance diagnose --require-hardware`，再通过该脚本的 preflight 与 accept 子命令分别验证隔离集群与引擎。其原始输出需单独脱敏后再共享。
