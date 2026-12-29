# O6.3 · 导入 Kubernetes 设备分配证据

Mini 在 Kubernetes 路径预留节点、资源类型与数量。设备 ID 由 Device Plugin 分配。只有受信任的节点采集器提供了匹配记录，才能补写 `observed_*`。这些记录证明了 kubelet 报告的设备分配，不能证明模型执行、显存隔离或设备持续可用。

## 信任边界与采集契约

导入器面向控制平面管理员。它不连接 kubelet，不给 Worker 增加 RBAC、宿主目录或 socket 权限。采集器及其传输链路必须由管理员独立保护，导入文件本身没有数字签名。禁止接受来自任务容器、租户或可被其改写的文件。缺少可信采集器时保持未知。

1. 从可信控制平面取得当前 `project_id`、`task_id`、`execution_id`、`worker_id`、`worker_session_id`。使用当前接管执行的会话，Job 的创建会话可能已变化。
2. 在目标节点调用 kubelet [PodResources List](https://kubernetes.io/docs/concepts/extend-kubernetes/compute-storage-net/device-plugins/#monitoring-device-plugin-resources) 前后，分别从 Kubernetes API 读取 Pod。保存命名空间、名称、UID、节点、控制该 Pod 的 Job UID 和正在运行的 `task` 容器名称及 containerID。记录采集器所在节点与带时区的实际采样时间。前后身份必须一致。
3. 单独提取该命名空间和 Pod 的唯一条目，投影到下列字段。不得筛掉冲突的容器、资源组或卡。仅支持单容器、单资源组、1–256 个唯一设备 ID。设备标识应与节点及资源族一同解释。当前不覆盖共享卡或 MIG 语义。

以下为结构例，标识与时间均为示意值，不能作为实测输入。每份 UTF-8 JSON 最大 64 KiB。

```json
{
  "project_id": "00000000-0000-0000-0000-000000000001",
  "task_id": "00000000-0000-0000-0000-000000000002",
  "execution_id": "00000000-0000-0000-0000-000000000003",
  "worker_id": "worker",
  "worker_session_id": "00000000-0000-0000-0000-000000000004",
  "observed_at": "2026-01-01T00:00:00Z",
  "source_node": "node-1",
  "before": {
    "namespace": "mini", "name": "pod", "uid": "pod-uid", "node": "node-1",
    "job_uid": "job-uid", "container_name": "task", "container_id": "containerd://abcdef"
  },
  "pod_resources": {
    "namespace": "mini", "name": "pod",
    "containers": [{
      "name": "task",
      "devices": [{"resourceName": "nvidia.com/gpu", "deviceIds": ["GPU-A", "GPU-B"]}]
    }]
  },
  "after": {
    "namespace": "mini", "name": "pod", "uid": "pod-uid", "node": "node-1",
    "job_uid": "job-uid", "container_name": "task", "container_id": "containerd://abcdef"
  }
}
```

## 从 Mini 仓库根目录运行

通过安全渠道向当前进程注入专用 PostgreSQL 连接 `MINI_PODRESOURCES_DSN`（`postgresql+asyncpg`）。工具不读取服务默认连接。仅在明确授权的目标库上运行。试算也需要短暂行锁。

```sh
python -m scripts.observe_podresources evidence.json
python -m scripts.observe_podresources evidence.json --apply
```

默认试算回滚，输出 `would_record` 或 `unchanged`。`--apply` 重新校验后提交，输出 `recorded` 或 `unchanged`。执行须仍在运行、租约有效，采样不得早于本次分配、预留与启动。相对数据库时钟最多允许过去 30 秒或未来 2 秒。使用固定版本和摘要加载 `runtime_profiles/manifest.json`，按实际配置验证资源名，如 `nvidia.com/gpu` 或 `huawei.com/Ascend910`。

[核验逻辑](../repositories/podresources.py) 锁定任务、Worker、预留及执行，调用 [record_observed_allocation](../repositories/reservations.py) 将排序后的整组设备一次性写入两张表。相同集合重放不更新原始时间。缺证或冲突返回 `unknown` 与非零退出码，保留既有记录。超时或连接中断时先回读，不能推断提交结果。工具不续租、不改配额、不触发任务重试。原始证据仍由管理员受控留存，数据库沿用现有字段。

`python -m pytest -q tests/unit/test_podresources.py` 在内存 SQLite 上模拟双卡、乱序重放、身份错配和执行失效。仍需在隔离 PostgreSQL 验证并发锁，在真实节点交叉核对 PodResources、容器可见设备与模型进程。
