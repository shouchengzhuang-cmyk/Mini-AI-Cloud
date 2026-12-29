# O6.1–O6.2 · 设备与同机采集

[决策记录](o6-decisions.md) · [预留与热插拔](o6-lifecycle.md) · [PodResources](o6-kube.md) · [推理](o6-runtime.md) · [验收工具](o6-kit.md)

| 来源 | 身份及能力 | 证明范围 |
| --- | --- | --- |
| NVIDIA | Worker + 完整 GPU UUID，SM 架构与库存能力 | nvidia-smi 库存，NVML 可选利用率、温度、功率、驱动版本。容器另验 UUID 和进程占用 |
| 昇腾 | Worker + NPU/芯片位置，型号与配套 Profile | npu-smi、DCMI AI Core 利用率。位置不是跨重插的永久硬件序号，换卡须排空并重新注册 |
| Kubernetes | 节点、扩展资源名及容量槽 | 插件分配须另收可信证据，槽号不等于硬件 UUID |
| Fake | 模拟身份及显式 fake 标识 | 无厂商遥测 |
| CPU | 服务执行路径，不构造成一张卡 | 保留现有真实 CPU 与 SSE 演示 |

`core/accelerators.py` 保存设备能力，`core/runtime_profiles.py` 单独约束运行栈、镜像和版本。未知精度或运行时版本不得从空闲显存或驱动版本推断。API 仅返回设备记录键，不返回原始 UUID。设备级利用率可能涵盖同卡其他工作，不能作单请求计费依据。共享不可信租户时不开启同机遥测。

## 可选采样

在受信任的单机开发环境，API 与采样程序使用同一系统用户、同一独立私有目录，目录不能与调度决策缓存共用。不要对远端 Worker 运行本机探测。管理员确认 PATH、系统驱动、NVML Python 绑定或 DCMI 库可信后，在仓库根目录的虚拟环境运行。API 启动前也要设置同一环境变量。

```bash
export MINI_DEVICE_METRICS_DIR="$HOME/.cache/mini-device-samples"
python -m worker.device_metrics --worker-id "$WORKER_ID" --vendor nvidia
# 昇腾主机改用 --vendor huawei-ascend
```

每次命令只采一轮，建议每 10 秒串行执行一次。子进程 20 秒超时。只保留 512 个身份的最新值，30 秒后过期。0 表示至少一张卡有读数，2 表示无有效样本或超时。未安装可选库、无设备或驱动不可用时缓存不会伪造 0，须结合库存探测和现场驱动日志区分。目录故障不影响调度。停止采样并取消 API 环境变量即可回退。

`GET /api/v1/observatory/workers/{worker_id}/devices` 保留库存来源和采样时间。`tasks/{task_id}/decisions` 只在插件分配完整时显示张数和时间，历史 exact 预留没有容器核验证明。Gateway 的 `gpu_admission` 只记录当前路由对应的本进程启动核验，切换路由清空旧值，进程缺证返回空。旧客户端可忽略这些新增字段。

```bash
python -m pytest -q tests/unit/test_observatory_evidence.py tests/unit/test_observatory_gateway.py tests/unit/test_podresources.py
```

无硬件验证限于接口替身、真实本地文件和 SQLite 集成。未验证 Linux 驱动、MIG、NPU 硬件身份或跨主机遥测。
