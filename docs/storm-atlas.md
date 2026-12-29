# Atlas · PAI 作业轨迹与整卡模拟

Atlas 将上游作业记录转换成确定性的单机整卡需求，输出模拟放置时间线。没有设备发现、数据库写入或模型调用。Gateway 可借用作业到达节奏发起另行生成的请求。提示词、Token、TTFT 和 SSE 均不在数据源中。作业时长不能说明推理延迟，也不代表本机实测占用。

## 来源与许可

Alibaba PAI，Weng 等，[MLaaS in the Wild: Workload Analysis and Scheduling in Large-Scale Heterogeneous GPU Clusters](https://www.usenix.org/conference/nsdi22/presentation/weng)，NSDI 2022。[v2020 目录](https://github.com/alibaba/clusterdata/tree/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020)下的[模拟器输入 CSV](https://github.com/alibaba/clusterdata/blob/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020/simulator/traces/pai/pai_job_no_estimate_100K.csv)源自 2020 年生产轨迹，已经过上游加工。该连续前缀有时间及筛选偏差，不能推断全量集群分布或原始调度结果。

内置数据投影沿用[上游许可](https://github.com/alibaba/clusterdata/blob/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020/LICENSE) [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)。改动包括截取前缀、剔除不适用行、数值规范化、按提交时间稳定排序、只保留作业 ID、提交时间、时长和 GPU 数量。分发投影或其衍生数据请保留署名、来源、许可和改动说明。数据按原样提供，无担保，上游未对本项目背书。

### 独立复算

在本地临时目录通过[固定版本原文件](https://raw.githubusercontent.com/alibaba/clusterdata/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020/simulator/traces/pai/pai_job_no_estimate_100K.csv)请求 `Range: bytes=0-32767` 和 `Accept-Encoding: identity`。只接受 `206 bytes 0-32767/4685737`，最多读取 32768 字节。响应 SHA-256 为 `610d3f9bcb4507fdea2113890161baae7fda135eed8c635d18eae39526403d5c`。截到最后一个 LF（含），去除未完整的 17 字节。将保留的 32751 字节原样存为仓外 `prefix.csv`，避免换行转换。不要在 CI 自动下载或提交原始片段。

从 Mini 根目录运行以下命令。复算脚本限长读取并核对前缀 SHA-256 `1da7fe2a766b2db909f3405afe4a70c1355097ca651c7bab6056a8c7079672d5`，再逐字符比对重新生成的数据模块。离线单测不依赖样本文件或网络。

```sh
python -m scripts.storm_atlas_projection /path/to/prefix.csv
python -m pytest -q tests/unit/test_storm_atlas.py
```

773 条记录依次按首个排除原因剔除零卡 135、分数卡 329、多实例 32、时长超过 86400 秒 3、非 T4 型号 116，保留 158 条（154 单卡、4 双卡）。载入时校验规范 JSON 行列表摘要 `7809c8da260943cd930e12837b3d8914ef0c2c5d39ba93b1ee70e87522e2204a`。这三个摘要各自对应响应、裁尾后的前缀和投影，均不是全文件校验值。

## 导入和重放

下文给出 Python 函数的边界。通过实验台或 STORM API 提交时，CSV 另限 128 KiB，包含转义在内的整个 JSON 请求体不超过 256 KiB，倍速范围为 0.1–1000000。

```python
from storm.atlas import load_jobs, replay, sanitized_csv

jobs = load_jobs()
timeline = replay(jobs, nodes=2, slots=1, speed=128, policy="pack", limit=24)
assert load_jobs(sanitized_csv(jobs)) == jobs
```

- `load_jobs(csv_text)` 接受 UTF-8 CSV，表头顺序为 `job_id,num_inst,submit_time,num_cpu,num_gpu,gpu_type,duration,user`，末尾 user 可省略。最多 256 KiB、2048 条记录、每条各字段合计 1024 字节。作业 ID 须唯一，限 1–48 位 ASCII 字母、数字、下划线和短横线，须为可展示的非个人标识。只输入可信的匿名编号。数字限非负十进制，整数部分最多 10 位，小数最多 9 位。提交秒、正时长秒和正实例数必须为整数值。重复、非法、结构不符或超预算时整批拒绝。
- `sanitized_csv(jobs)` 仅输出已认可数据，去掉 CPU 和 user 列，保留 1 实例、T4 和四列投影。重新导入后来源为 custom_csv。原始筛除计数、署名与许可应从首次结果的 summary、provenance 单独随档保存。切勿归档用户粘贴原文。未经筛选的外部 CSV 不继承内置数据的授权。
- 直接把 `load_jobs` 返回值交给 `replay`，不要切片或修改。先按源顺序稳定处理同秒到达，再取前 1–200 项，超出部分计入 excluded.limit。无可用任务时返回空时间线和空均值，不回退到内置负载。输入投影为空时不应派发请求。
- 1–6 个模拟节点，每节点 1–8 卡，不模拟 CPU、显存、网络或设备性能。时钟以首条选中任务为零，偏移秒 × 1000 / speed 得相对毫秒，speed 范围 0.001–1000000。先在整数源秒上完成调度再换算，避免缩放改变同时事件顺序。没有随机扰动。前 24 项在 128 倍速下于 6984.375 ms 内到达。双节点各一张卡时第 4 项超单机容量，保留到达和拒绝原因，无绑定或起止时间。全部到达不等于全部完成。
- 采用 Mini 等优先级无抢占语义。同秒先释放再接收，按到达顺序尝试放置，允许较小任务回填。pack 优先最少剩余整卡，spread 优先最多剩余整卡、再优先运行数少者，最后按节点序号裁决。free_before 为放置前各节点余量。等待均值仅计算成功放置的任务。当前 Mini 的 simulate 只提供汇总，Atlas 单独保留逐次放置，单测用零 CPU、零内存需求与真实模拟器核对完工时间、完成数及平均等待。
