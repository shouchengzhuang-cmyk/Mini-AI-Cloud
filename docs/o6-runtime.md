# O6.4 · Docker vLLM 的 GPU 就绪证据

本轮验证到 **L2 软件故障注入**。使用临时 SQLite 数据库、真实副本控制器和 Docker 适配器，替换 Docker 客户端、HTTP、CUDA 驱动及 NVIDIA 工具。没有真实设备、吞吐或多卡通信测量结果。

## 何时允许发布

1. 控制器沿用专用 Worker、单节点整组放置和执行租约。真实 Docker 适配器仅接受 NVIDIA GPU 库存，禁止 Fake，逐卡要求完整的 `GPU-xxxxxxxx-xxxx-xxxx-xxxx-xxxxxxxxxxxx`。忽略大小写后不得重复。DeviceRequest 与 NVIDIA_VISIBLE_DEVICES 来自同一组分配。CPU 请求没有 GPU 核验标记，测试替身仍走原有协议。昇腾及 Kubernetes 不经过此 CUDA 路径。
2. 启动规格显式指定 Python 入口及 vLLM 模块，避免将完整命令拼到镜像自带的服务入口后。HTTP /health 首次成功后，在发布 RUNNING 之前执行一次容器核验。前后均要求容器 ID、启动时刻、运行状态及集群、项目、服务、副本、代次、执行、Worker、会话和设备标签一致。
3. 容器内以 `python3 -I` 调用 [CUDA Driver API](https://docs.nvidia.com/cuda/cuda-driver-api/group__CUDA__DEVICE.html) 枚举可见 UUID。必须与请求集合完全相等。核验使用 UUID，容器内部的序号可以重排。最多检查 64 个物理设备，不支持 MIG。
4. [nvidia-smi](https://docs.nvidia.com/deploy/nvidia-smi/index.html) 查询计算进程的 GPU UUID、PID 与显存。每一张请求卡都要有显存占用大于零的 vLLM 进程。PID 必须同时出现在探针前后的 Docker top 宿主 PID 列表，且命令属于启动模块、VLLM::EngineCore 或 VLLM::Worker。其他容器的 PID、容器内无关 Python 进程、仅驱动可见、显存为零或不可读均不能证明模型使用 GPU。
5. 发布事务仍检查 Worker 会话、服务代次、执行 ID 与健康状态。GPU 发布及续租均在持有 Worker、服务和副本锁后读取数据库时钟。PostgreSQL 使用 `clock_timestamp()` 计入等锁耗时。过期租约会导致发布回滚或拒绝续租。通过核验且提交成功后才允许读取本地证据。没有增加数据库列、容器特权或宿主机挂载。
6. 拒绝后的停止失败会进入强制移除。若 Docker 暂时无法确认移除，控制器保留本地句柄和分配，跳过健康探测与续租，下轮重试回收。控制器离线时仍需结合原有租约与孤儿容器恢复机制处置，不能据租约过期断定物理设备已释放。

## 接口和故障

`controller.gpu_evidence(project_id=..., replica_id=..., generation=..., execution_id=...)` 返回 `VLLMGpuEvidence` 或 None。调用端仍需依据数据库校验权限、当前执行、租约和副本状态。快照字段为 `source=docker_cuda_vllm`、UTC 的 `verified_at`、`device_count`、`occupied_device_count`。没有 UUID、进程参数或 PID。快照只在发布它的进程内有效，其他 API 实例、旧代次、已回收副本及进程重启后显示未知。不能从 RUNNING 状态推导已核验。

核验失败使用 `MODEL_LOAD_FAILED` 和 `gpu_evidence:<reason>`。启动前库存错误直接阻止注册。

| 原因 | 含义 |
|---|---|
| invalid_uuid / uuid_mismatch | 设备身份无效、重复或集合不符 |
| cuda_unavailable / no_gpu / smi_unavailable | 驱动不可用、无可用设备或 NVIDIA 工具不可用 |
| model_not_on_gpu | 至少一张卡缺少归属于容器内 vLLM 进程的正显存占用 |
| container_changed | 容器、状态、启动时刻或执行标签变化 |
| timeout / malformed_probe / probe_unavailable | 超时、数据无效或执行失败 |

以启动剩余时间与现有 probe_timeout_seconds 中较短者为上限。超时后工作线程可能等待 Docker SDK 返回，迟到结果不会发布。容器内探针另设 5 秒闹钟，nvidia-smi 最长 2 秒。依赖可信 Docker 守护进程和镜像、Linux 进程命名及可关联的宿主 PID。隐藏进程、不同进程标题、MPS 代理等环境可能被保守拒绝。证据只证明就绪时刻的设备身份和模型进程显存占用，不能证明每个 token 都在 GPU 上执行，也不能对抗恶意镜像伪造输出。

## 验证

```bash
python -m pytest -q tests/unit/test_vllm_gpu_evidence.py tests/unit/test_vllm_replica_runtime.py tests/unit/test_vllm_runtime.py tests/integration/test_vllm_tensor_parallel_e2e.py
```

单元测试在独立 Python 子进程中对容器探针注入驱动和命令替身。SQLite 生命周期用例模拟等锁后的时钟推进，另用独立 PostgreSQL 的两条真实行锁竞争测试验证发布和续租均拒绝已过期执行（`scripts/test_live_isolated.sh -q tests/integration/test_o6_lease.py`）。数据库是真实服务，GPU、Docker 客户端和 HTTP 仍为替身。真实硬件验收仍需在专用机器上记录设备、驱动、镜像摘要和模型版本，核对单卡及多卡进程映射，再验证推理请求、错误注入与回收。未执行的硬件测试不计入当前等级。

## O6 软件收尾 · 失联与接管

控制器各轮先刷新专用 Worker 库存。已分配 UUID 消失、健康不可用或厂商命令失效时，采用保守策略。清空该副本的核验证据，在同一事务撤销 endpoint、租约及未完成的健康探测令牌，然后请求清理。即使 HTTP 仍返回 200 或强制删除暂时失败，也不能再给此执行路由。命令失败与确定失联分别记为 inventory_unavailable 与 device_lost。一次采集失败就可能重建副本，牺牲短时可用性以防在未知设备上继续服务。

新会话接管期间，旧容器清理未确认就继续阻止新认领，下一轮重新核查。只对同集群、同 Worker 标识的专用 vLLM 实例操作。多控制面进程不能靠本地缓存证明硬件占用，仍须保证单宿主只有一个受控执行者。

复验见 tests/unit/test_o6_recovery.py、test_o6_revocation.py、test_o6_routing.py，以及 tests/integration/test_o6_routing.py。后者使用临时 PostgreSQL 测试租约在锁等待期间过期的情形。
