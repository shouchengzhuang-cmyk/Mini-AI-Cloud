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

每次命令只采一轮，建议每 10 秒串行执行一次。子进程 20 秒超时。实时缓存保留 512 个身份的最新值，30 秒后过期。0 表示至少一张卡有读数，2 表示无有效样本或超时。未安装可选库、无设备或驱动不可用时缓存不会伪造 0，须结合库存探测和现场驱动日志区分。目录故障不影响调度。停止采样并取消 API 环境变量即可回退。

`GET /api/v1/observatory/workers/{worker_id}/devices` 保留库存来源和采样时间。`tasks/{task_id}/decisions` 只在插件分配完整时显示张数和时间，历史 exact 预留没有容器核验证明。Gateway 的 `gpu_admission` 只记录当前路由对应的本进程启动核验，切换路由清空旧值，进程缺证返回空。旧客户端可忽略这些新增字段。

```bash
python -m pytest -q tests/unit/test_observatory_evidence.py tests/unit/test_observatory_gateway.py tests/unit/test_podresources.py
```

无硬件验证限于接口替身、真实本地文件和 SQLite 集成。未验证 Linux 驱动、MIG、NPU 硬件身份或跨主机遥测。


## 独立历史库与回放

设置上面的目录就同时启用私有 `device-history-v1/samples.sqlite3`，无需修改 Mini 业务数据库。默认单次采集，`--rounds 360 --interval 10` 可运行 360 次，在各轮结束后间隔 10 秒。厂商测量为空时若库存可读，依然记录库存及空遥测。退出 3 表示落盘失败。缓存与历史保留分离，停止采集保留本地历史。清空环境变量并重启 API 可停用读取。不要让不同工作环境共用目录。

- `core/event_journal.py` 为不依赖设备运行时的独立事件日志。每批事务写入，写入顺序即回放顺序。每个流内同键的时间、种类和内容须完全相同。默认保留 7 天、全库 20 万行，按写入时间过期，读端不展示已过期条目，后续写入回收，数据库复用空闲页。每条 JSON 上限 64 KiB。当前范围为本机私有文件系统上的 SQLite WAL，不放共享网络盘。
- `GET /api/v1/observatory/workers/{worker_id}/devices/{device_key}/history?limit=60` 需要当前项目的 TASK_READ 和 WORKER_READ。按序号升序返回最近一页，`before=next_before` 排他向前查询，每页 1–256 项。`storage` 取 disabled / local / unavailable。不可用不影响实时接口。设备键来自设备清单，须保留原控制面数据库和采样目录才能跨重启查询。Fake 和容量槽不创建物理历史。
- 采样调用端按 Worker、厂商和设备身份生成摘要，归档不写入原始 UUID 与任务身份。库存读回时间和后续厂商测量时间分开。查询时按业务库当前保留的预留区间补充本项目可见任务。只有整个观测窗口只对应一条绑定时才显示，不用于单任务计费。跨宿主机的时钟偏差、身份复用、归档前设备断联和未采集时段无法重建。
- 启动采样的本机用户必须绑定正确 Worker，设备更换或同位置复用前应换用独立目录。采集进程和 API 共用专属本机目录，不对外开放事件写入或删除 API。

验证运行 `python -m pytest -q tests/unit/test_event_journal.py tests/unit/test_device_history.py`。浏览器复验见配对 Observatory 的 `docs/o6-devices.md`。
