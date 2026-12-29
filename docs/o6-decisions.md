# O6.0 · 设备证据与运行时决策

## 边界

Mini 原有 `core/accelerators.py`、`worker/gpu_inventory.py`、`repositories/scheduling.py`、`repositories/reservations.py` 管理设备发现、快照、事务预留和结算。现有 Fake 库存可以给出确定的显存、索引和运行结果，不能证明宿主机存在设备、容器看到哪块卡或模型在何处执行。CPU 属于运行时，Fake 是来源，均不增加硬件厂商枚举。

1. 先用现有项目、任务、Worker session、execution 与租约校验请求。只有未释放的有效执行可补充证据。多卡按完整集合校验，任一缺失、重复或跨厂商均不能部分通过。将身份与设备来源一起比较，不能仅凭局部序号。
2. Docker 以完整 UUID 提交 DeviceRequest。旧 exact 路径写入的 observed 字段只证明逻辑分配，不能作为容器实测。启动后、发布 ready 前需要独立容器证据。单机服务沿用专用 Worker 约束，跨注册 Worker 的同一物理卡仍需外部保证唯一归属。
3. Kubernetes 由 Mini 选择可用资源族和数量，Pod 的 requests/limits、节点筛选与 runtime profile 交给 Kubernetes。Device Plugin 决定具体卡。容量槽不代表物理设备。PodResources 的名称空间、Pod、容器、资源名及 ID 还需要和 Pod UID、当前执行与节点核对。没有这些证据就显示未知。不得为了读取证据向普通 Worker 加授 kubelet socket 或宿主权限。
4. 监控中未知值保留空缺。NVIDIA 可读取 NVML，昇腾按设备系列使用 CANN 配套驱动的 DCMI 或有界 npu-smi。显存、HBM、AI Core 与 SM 利用率不可互换。能力和精度须来自厂商或已验证配置。排他预留不保证显存级多租户隔离。

## 分歧及取舍

柳媚倾向优先使用 Kubernetes vLLM，理由是已有固定镜像、节点标签与 Kind 证据。花明与独立复核选择先在单机 Docker NVIDIA vLLM 上核对 UUID。`worker/vllm_runtime.py` 已传 DeviceRequest，`api/services/vllm_replica_runtime.py` 已有启动、健康、代次和回收控制。容器内核验的依赖少于部署额外的节点采集服务。此路线不改写调度内核，保留 Kubernetes 专用的延迟观察契约。llama.cpp CUDA 可复用小模型，当前 CPU 演示没有 GPU 成功语义，继续保留。昇腾先验证现有独立 Profile、发现与设备标识，未测硬件前不从 CUDA 推断其运行能力。

## 验证

L0 设计，L1 单元及契约，L2 可复现模拟与故障，L3 真实硬件，L4 持续负载。软件模拟最多 L2。No device、无驱动和 SDK 载入失败须可区分于正常空闲。短租前先备齐锁文件、镜像摘要、模型与脚本，优先探测宿主与容器身份，再做计算、推理、并发与回收。每轮先留存原始证据再清理该轮资源。

参考 [Kubernetes Device Plugin 与 PodResources](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/)、[NVIDIA Container Toolkit](https://docs.nvidia.com/datacenter/cloud-native/container-toolkit/latest/docker-specialized.html)、[NVML](https://docs.nvidia.com/deploy/nvml-api/latest/api/group__nvmlDeviceQueries.html)、[华为昇腾 DCMI 利用率接口](https://www.hiascend.com/doc_center/source/zh/HDK/2610/A2/A2DCMI/dcmi_055.html)。
