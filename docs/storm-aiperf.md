# AIPerf 与 STORM 流式对照

这是 AIPerf CLI → 独立 STORM 模拟副本的本地协议检查。它验证原始 OpenAI JSONL、真实 HTTP/SSE 和服务器上报的 token 数。它不经过 Mini Gateway，不测多副本调度、GPU 性能或真实模型质量。

## 可选工具的安全边界

**暂停推荐安装 AIPerf 0.15.0。** 独立复核发现三个依赖共五个 CVE，最高 Critical，当前没有同时满足上游要求的完整升级组合。详见[版本、公告和处置](storm-supply-chain.md)。本次 6 条请求的互操作测试是在审查前完成的。结果与 [138 项包的哈希锁](../scripts/aiperf-py312.lock) 仅用于核验。此环境占用约 870 MiB，不随主工程安装、启动或分发。常规演练使用内建负载，仍可在证据包中取得 AIPerf JSONL。

以下为历史复验条件。恢复推荐前需重解依赖、按版本重新查库、复核命名空间并重跑流式测试。隔离不能修复组件自身的漏洞。

使用 Linux 或 WSL2。需要支持用户、网络、PID、IPC 和挂载命名空间的内核，安装有 unshare、ip 和两套独立 Python 环境。Mini 环境应能导入 storm.replica 与 storm.traffic。另一套受信环境中必须已安装 PyPI AIPerf 0.15.0。脚本不会安装依赖、下载模型或修改 AIPerf。研究快照的 0.16.0 不是本轮实测版本。

当时从 Mini 源码根目录执行下列命令。环境变量分别指向隔离的 Mini 解释器和 AIPerf 环境。结果目录须尚不存在。

```bash
"$MINI_PYTHON" -B scripts/storm_aiperf.py --aiperf-env "$AIPERF_ENV" --output ./aiperf-check
```

运行时先建立临时命名空间，只在其中启用 lo，限制本次进程树最多使用两个逻辑 CPU。无法隔离时直接退出。主机网络及系统设置保持原样。脚本不接受自选服务 URL，唯一目标来自本次启动的 `Replica("r1", "w1", "balanced", 2, 42, ...)`。客户端以独立 HOME 运行，关闭 GPU 遥测、服务器指标、外部追踪和 Hugging Face 在线访问。结束后检查子进程正常退出。

## 输入和指标

`storm.traffic.plan` 配合 `aiperf_jsonl` 生成 6 条单轮合成请求。每条 16 个空格分隔的输入词，最多 8 个输出 token。AIPerf 以 `--custom-dataset-type raw-payload --endpoint-type chat --streaming --use-server-token-count` 直送原始载荷，单客户端 Worker、并发 2、无预热。这里用 AIPerf 的并发控制，不重放 STORM 的到达时刻。

0.15.0 在配置数据集时仍会初始化分词器。脚本从固定合成词表构造本地 WordLevel 文件，计数取自模拟器的 usage。脚本核对目标地址、流式配置、六条唯一会话、每条记录的接收分块、首 token 时间、token 间延迟和用量，再按数量核对模拟器的独立完成记录。CLI 会话和引擎 ID 未逐条绑定。客户端与服务端只能按这批等长负载做总量核对。

通过后才写入 `summary.json`，其中只有运行条件、数值和文件摘要。原始数据保存在 `storm.jsonl`、`engine.json`、`aiperf/profile_export.jsonl` 和 `aiperf/profile_export_aiperf.json`。CLI 日志和原始导出含本机路径及运行标识，应保留在本地。

## 本轮证据

WSL Ubuntu 24.04，Python 3.12.3，AIPerf 0.15.0。正式单次样本完成 6/6，错误 0，服务器和客户端均计 48 个输出 token。AIPerf 导出的 TTFT p50 为 66.286 ms，ITL p50 为 17.933 ms，吞吐 9.881 请求/秒。此小样本用于确认互操作性。计时会随机器负载波动。对校验器输入错误端口或移除一条引擎记录，均被拒绝。

| 本次输入或产物 | SHA-256 |
| --- | --- |
| 隔离环境的 aip.lock | 29988bce7ccaf786d07f92cf251906959cf57e11148651c4d33b5bc9a825e6ab |
| 锁内 aiperf 0.15.0 分发包 | 6dfb5b8d507a7c79124f7deae5f7cd44ffeb57d8252ef25319945cc1d5d86bac |
| storm.jsonl | 74fd83e16b8d5704fb12a55d9ff87d639169d8243ac011e46aff465df45f85ca |
| 本次 profile_export.jsonl | 8598925cd0a407977713ebfec6a215fc0c8c0604ed550eecab7a950c976005c6 |
