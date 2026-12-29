# STORM 决策记录 01 · 从一次推理到可重查的故障证据

2026-12-29，S0 联合评审通过。下表是实施前的选择。实际跑过哪些组合以验收记录为准。

## 基线和边界

Mini `bb1ade67389d657b17fcfb8ecac32b1246f64f06`，Observatory `b8fd7f538d1dcd5231b3fb0c279035bd3b8fbcbc`。各自 `storm/platform`。O6 #58、#2 仍为草稿。按文件复用 Mini `533d419` 的 `core/event_journal.py` 和契约测试，按提交复用 `0dfb7e3`、`ec4187c` 的启停修复。避免继承设备迁移、SDK、凭据及未做硬件验收的运行时。未来合并先比对上述文件的 blob 和停机补丁，统一 journal 契约后再为硬件采样增加独立 stream。硬件分支不能通过导入实验模块开启。

```mermaid
flowchart LR
  UI[Observatory /storm] -->|同源 命令与游标| C[单写者实验进程]
  C --> Plan[计划与优先级队列]
  CSV[PAI 脱敏投影] --> Atlas[整卡离散事件回放]
  Atlas -->|仅到达时刻| Plan
  Plan --> Route[pack / spread 候选解释]
  Route --> B[Mini Bridge]
  B --> Lease[服务放置与执行租约]
  B --> G[GatewayService.forward]
  G --> P[专用回环 TCP 代理]
  P --> Sim[OpenAI 流式仿真进程]
  C -->|白名单与时限| P
  C --> J[SQLite 事件日志 + 实验清单]
  J --> UI
  J --> Zip[JSON / CSV / 证据包]
```

现有 Fake Accelerator 提供资源与生命周期语义。Fake CPU 资源不会算出模型输出。STORM 模拟首 token、逐 token 和排队代价，CPU 实机另走现有 llama.cpp 演示。Mini `GlobalScheduler` 管批任务，服务的原子放置入口是 `scheduler/serving.py`。实验选址先确定目标服务，再让实际 Gateway 验证和转发。转发前拒绝最多触发一次重新选址。在途故障记录失败，下一请求按实时状态选址。实验操作、选路尝试、Mini 转发和 PAI 作业重建分别记账。

## 上游源码审查

|对象与固定提交|复用和许可|负担与取舍|
|---|---|---|
|[llm-d-inference-sim 60ea4f3](https://github.com/llm-d/llm-d-inference-sim/tree/60ea4f3e3e0ae251e7e483d31cece6072d62e809) Apache-2.0|`pkg/simulator/latencies.go`、`worker.go`、OpenAI 消息与队列上限。独立实现确定性仿真，真上游作为可选进程对照|Go 1.27.5、ZMQ、路由器、SQLite 等。`pkg/communication/http.go` 默认 `:%d`，禁止直接在宿主裸跑。升级重验监听地址、SSE、模型名与上限|
|[AIPerf 9e90db4](https://github.com/ai-dynamo/aiperf/tree/9e90db48bdb5040230b0149987da0b8051b53396) Apache-2.0|按 `docs/tutorials/raw-payload-replay.md` 互操作。对照 `src/aiperf/metrics/types` 里的首 token、ITL 和 Goodput，单独保存本地统计口径|Python 3.11–3.13，aiohttp、pyzmq、NVIDIA 遥测和独立工具依赖。CLI 应在专用环境运行，主服务不加载。版本变更复验 CLI 参数和首块计数|
|[Toxiproxy b8b62b6](https://github.com/Shopify/toxiproxy/tree/b8b62b6238c22ec86e944a25bdeb4bda05534011) MIT|独立服务和 HTTP API，参考 `api.go`、`toxics`、`cmd/server`，外部组件自行构建。仅拦截本次代理到本次副本|上游 go.mod 1.27.0，实测构建使用 Go 1.27.5、gorilla/mux、Prometheus。每次进程随机鉴权，禁止发送全局 reset。抖动和 TCP 分包不保证逐包复现|
|[Alibaba PAI v2020 3858992](https://github.com/alibaba/clusterdata/tree/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020) [CC BY 4.0](https://github.com/alibaba/clusterdata/blob/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020/LICENSE)|取 `pai_job_no_estimate_100K.csv` 的首 32 KiB，丢尾部残行，773 条中投影 158 条单实例整卡 T4，删用户字段。详细出处与转换见 [Atlas](storm-atlas.md)|标准库 CSV，不依赖原模拟器。样本有前缀和筛选偏差，不能外推整个集群。版本变更需重审许可及字段|

上游 Go 仓按精确 SHA 检出；另两仓按固定树选择源码、文档和授权，核验 Git blob。只分发注明来源的最小数据投影，不嵌入第三方源码树、模型、二进制或全量数据。

## 分歧与裁决

- 柳媚独审四源后建议 llm-d 以黑盒 Sidecar 为主。花明与接口审查组查到全网卡监听，改为默认受限内建进程、可选隔离真上游。柳媚复核要求固定种子、无抖动对照、限制单帧、禁透传身份。认证留在控制边界，合成请求只含序号与合成单词。
- 柳媚初选 v2023。数据组发现该目录授权不足，实取 v2020 的 206 响应，改选有目录级许可的样本。交叉质询指出 `gpu_count` 必须为整数，因此分数卡、多实例、CPU 及不支持的型号只做排除统计。无显存数据不推算显存。只有实验调度允许 Fake。
- 界面组建议挂到已有 Live 哈希路由。为避免公网服务暴露故障开关，采用同一前端包的独立入口和单独本地服务。原 Lab 继续负责 GPU-Scheduler-Lab 的批作业策略、甘特与反事实；已有 Spot 适配器的字段不能当作 PAI v2020。这里新增的是虚拟推理链路，Atlas 用原模拟器作同负载交叉校验。
- 柳媚要求日志键独立、时间带时区、写入有上界、可明确重启中断。采用 run 独立命名空间、顺序号、UTC、分批 WAL 和单独大对象。历史只读，重跑新建 run。关停先撤销调度，再关自有子进程；用户不可指定目标主机。

## 预算、验收与回退

轻量档以 2–4 CPU / 2 GiB RAM 为设计预算，默认 2 节点各 1 个副本。最多 12 个副本、32 并发、200 请求，180 秒墙钟硬限。归档有保留上限。Go 编译与可选压测工具另计，WSL 构建限制并行度。Windows 用回环端口，WSL 用独立工具缓存，Docker 与 Kind 仅运行隔离回归。运行时无云依赖和租用成本。

|阶段|放行证据|
|---|---|
|S1|真实 Mini 路由与租约、流式/普通响应、容量拒绝、扩缩、硬退出和重建|
|S2|固定负载摘要、原始请求、分位数与 SLA 复算、暂停和限时停止|
|S3|故障前后基线、作用域、恢复时长、失效租约与发布唯一性、代理无残留|
|S4|跨进程重开、请求关联、游标分页、意外中断、证据包完整性及留存|
|S5|授权投影可重建、事件守恒、同一负载双策略、来源明确|
|S6|十预设、真实浏览器操作与录像、双仓回归及干净检出验证|

停专用进程后即可使用原双仓版本。STORM 无生产迁移；归档独立保留，清理仅针对已识别的实验。恢复 CII 无需倒退数据库、重置原工作树或改 Git 历史。
