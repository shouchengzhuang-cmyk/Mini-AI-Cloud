# STORM · 本地推理集群演练

STORM 把同一批合成请求交给 Mini 的服务放置、租约和 Gateway 代码。操作者可以改变负载、隔离节点、断开一条连接，最后按请求查看调度和恢复证据。每轮使用独立的实验账本与回环端口。计时来自本机进程和网络，推理本身是模拟的。

[架构与上游决策](storm-adr.md) · [放置与转发](storm-bridge.md) · [故障语义](storm-network.md) · [PAI 数据](storm-atlas.md) · [依赖复核](storm-supply-chain.md) · [验收与证据](storm-validation.md)

## 首次运行

使用 Mini `v0.8.0` 和 Observatory `v0.4.0` 的源码，分别放在同一父目录下的 `Mini-AI-Cloud` 和 `Observatory`。需要 CPython 3.12、uv、Node.js 24 和 npm。命令从这个父目录执行。不要在生产服务目录运行实验。以下目录名仅适用于独立 STORM。联合包的双仓目录与其他启动入口见[联合安装说明](convergence-final.md)。

```sh
uv sync --directory Mini-AI-Cloud --locked --python 3.12
npm ci --prefix Observatory/web/observatory
npm run build --prefix Observatory/web/observatory
```

开发依赖中的 aiosqlite 用于实验账本。常规演练不需要 Docker、模型、Go 或 GPU。第一次安装需能访问依赖源或已有完整的 uv、npm 缓存。使用已安装的环境和构建产物时，启动与停止都可离线执行。

### Windows

```powershell
cd Observatory
.\Storm.cmd start
.\Storm.cmd demo -Preset 09
.\Storm.cmd status
.\Storm.cmd stop
```

`start` 打开配置台，`demo` 可独立启动或复用相同配置的空闲服务。预设 07 按 Pack → Spread 串行运行，等待两轮完成，核对相同负载与人工干预。其余预设在提交后即返回。`-NoBrowser` 跳过自动打开浏览器。demo 还会打印 run_id，预设 07 输出两轮编号。数据默认位于 Observatory 的 `build/storm`。并存多个 Mini 检出时用 `-Mini` 指定目标。另开一份实验时为所有命令指定同一个新的 `-DataDir`。

### Linux / WSL

```sh
cd Mini-AI-Cloud
.venv/bin/python -m storm start --web ../Observatory/web/observatory/dist --no-browser
.venv/bin/python -m storm demo --web ../Observatory/web/observatory/dist --preset 09 --no-browser
.venv/bin/python -m storm status
.venv/bin/python -m storm stop
```

Python 入口默认使用本仓库 `.storm`，用 `--home` 指定实验目录。直接运行 Python 时，Windows 解释器为 `.venv\Scripts\python.exe`。不同入口的默认目录互不接管。通过启动命令输出的 `http://127.0.0.1:<临时端口>/storm` 访问，保持原域名。不要转发到公网。

可选外置进程按[离线构建说明](storm-sidecars.md)单独准备。Windows 从停机状态执行 `.\Storm.cmd start -SidecarDir <双组件目录>`。Linux 使用 `--llmd /path/storm-llmd --toxiproxy /path/toxiproxy`。脚本的 `-SidecarDir` 同时启用两个组件，Python 入口可独立指定。构建摘要不符即拒绝。外置 AIPerf CLI 受[未解决依赖风险](storm-aiperf.md)限制，默认不安装。流量发生器和 JSONL 导出独立可用。

## 三分钟演练

1. 打开预设 01，开始后选中 r1。注入链路延迟，检查故障、基线、路由候选及恢复确认。切到热力图，沿时间轴回看。突发、混合、多租户分别用 02、03、06。
2. 预设 07 顺序运行两种策略。确认负载摘要、节点数、槽位和故障条件，移动对照曲线查看累计 P95。单轮差值只能说明本次观测。
3. 预设 08 检查 T4 作业、时间压缩和资源需求。按作业追踪对应合成请求。来源和转换参见 [Atlas](storm-atlas.md)。
4. 用 04、05、09 或 10 检查单节点、代理、叠加故障和租约恢复。查看 `consistency` 的发布、在途与回收状态，导出 ZIP。停止并重启，再从历史进入同一 run。重新运行会生成新 ID。

## 接口与边界

[配置与预设](../storm/config.py)是请求定义，[HTTP 层](../storm/api.py)负责身份与控制边界。所有路径以 `/api/storm` 开头。浏览器读取目录获得当前进程的随机令牌。写操作仅接受同源 `Origin`、`X-Storm-Token`、UUID 格式的 `X-Action-Id` 和最多 256 KiB 的 `application/json`。令牌留在内存。不能把同源限制当成本机多用户认证。使用可信的个人工作站和专用空目录。

| 方法与路径 | 数据及语义 |
|---|---|
| GET `/catalog` | engine、network、预设、故障集合和当前会话令牌 |
| POST `/runs` | 发送单个预设的 config 或其合法修改。新建 run，首次响应可能为 starting |
| GET `/runs`、`/runs/{id}` | 历史摘要、损坏计数和单轮状态。快照带对应事件水位 watermark |
| POST `/runs/{id}/actions` | action 为 pause、resume、stop、scale 或 inject。scale 设置每节点 replicas。inject 指定 kind、replica_id 和 duration_ms |
| GET `/runs/{id}/events` | after 为已读全局序号，limit 1–1000。可按 request_id 过滤。继续使用最后返回的 seq，检查 more |
| GET `/compare?left=A&right=B` | 摘要、same_load 和右减左。缺失指标不生成差值 |
| GET `/runs/{id}/export?format=zip` | 终态提供 zip、json 或 csv。写入失败时拒绝不完整的导出 |

同时只准一个活动 run。相同进程最近 512 个操作编号按请求内容去重。编号冲突、运行中抢占或无效状态返回 409 或 422。进程重启后先读历史再决定是否重试。副本上限 12、节点 1–6、每节点副本 1–3、每副本逻辑槽位 1–8，每轮 1–200 条请求、1–32 并发，最多 4 个合成租户。每次网络故障持续 200–15000 ms，最多预排 16 个故障，每轮累计 32 次注入。不得传入目标主机或业务凭据。

实验时钟到达计划最长 120 秒。驱动器含启动和暂停的墙钟限时为 180 秒，另需资源回收与证据封存时间。暂停时不再投递新请求，已发请求和故障恢复继续。停止取消在途任务、撤销租约、关闭本次代理和子进程。若终态为 stopped，核对 `cleared` 判断资源是否回收。`ok` 还要求计划完结、请求唯一、无遥测丢失、所有故障已核验。请求被拒绝与实验失去一致性是两种独立结果。

## 如何读一条证据

`experiment_id` 为请求计划摘要前缀，完整对照用 `load_hash`。`run_id` 唯一标识一次执行。`route` 中的 `request_id` 串联候选、引擎事件、Gateway 跟踪和最终请求。相同请求序号只在本轮有效。`trace_id` 关联 Mini 调用，实际未转发时可能缺失。`job_id` 只来自作业轨迹。每个故障以 `fault_id` 记录目标、实际受影响的副本及 Worker。

- `pack` 优先压紧已有占用的可用副本。`spread` 按 Worker 负载和副本使用率分散。两者先找空槽，再考虑有界排队。租户优先级仅作用于已经到达、仍在等待客户端并发预算的请求，不抢占在途流。选路开销见 [router.py](../storm/router.py)。
- `attempts` 是选路次数。只有得到转发前明确拒绝才会排除原副本重选一次。已进入 Gateway 的调用不自动重发。故障时查看下一请求的选址和上一请求的实际错误。
- `baseline`、`fault` 记录基线和注入。重叠时，`heal` 表示已撤销单项影响、健康尚未验证。只有通过真实探活和账本核对才按每个 fault_id 发出 `recovery`。恢复耗时从开始撤销到核验完成，影响时长还包含注入窗口。
- `elapsed_ms` 是暂停可冻结的计划时钟，`observation_ms` 是实际服务观测时间。吞吐和达标吞吐按后者计算。请求超过 SLA 或失败都不计入达标数。达标率、错误率、超时率的分母是所有已终结请求。
- E2E 含入口等待。TTFT 起算于桥接请求，终点是非空文本。仅对成功且有对应测量的请求汇总 E2E、TTFT、TPOT 与 ITL。多 token 分块无法恢复 token 边界时保留分块间隔。入口队列和引擎队列分别统计可测值，均含有读数的失败请求。引擎遥测可能较晚到达，旧采样不补写。分位数为 R-7 线性插值，n=0 时结果为 null。参见 [metrics.py](../storm/metrics.py)。

### 原生引擎的节拍与超时

原生模拟器的 fast 与 balanced 分别按 8 ms、17 ms 计划生成下一个词。以实际首词时刻为起点，用 `perf_counter()` 计算目标时刻。提前唤醒继续等待，延误达到一个完整间隔时从当前时刻重新排程。Windows 的 [asyncio 时钟](https://docs.python.org/3.12/library/asyncio-platforms.html#windows) 可能比一个词的间隔还粗。副本只把等待交给线程，每次最多请求 25 ms。取消后正在等待的线程可能稍后返回，不能继续发词或写入计量。其他平台沿用事件循环等待。

引擎回执的 `decode_ms / (generated - 1)` 仅适用于至少生成两个词的完整响应，包含收尾开销。它与客户端测得的 ITL 不同。队列、回压、并行构建和操作系统调度会改变实测值。`timeout_ms` 从出队起计，两次尝试共用预算，E2E 还含入口等待。超时取消和清理本身也需要时间。取消时请求终态可能没有 trace，应在同一轮用 `request_id` 关联 Gateway 事件。验收对比时请分开执行安装、构建和演练。旧版实验包回放保留原始时间，不追改历史读数。

## 留存与回退

每轮独立目录含计划、原子状态文件和 SQLite 事件日志。environment 内保留两个稳定基线、OS、架构、Python 版本、实验模块源文件摘要及前端构建清单摘要。用 `storm.archive.implementation_digest()` 在新进程中复核本地源码，用 SHA-256 对比 `dist/observatory.json`。它们识别实验实现与构建，不代替整个仓库的 Git SHA。重启将未完成的检查点标记为 interrupted，不续跑、不推测遗漏状态。超过 12000 条事件会中止并报告截断。创建新实验或重新打开时按最近 40 轮、7 天清理已识别的历史。导出 ZIP 含 evidence.json、requests.csv、aiperf.jsonl、README.txt 和 SHA256SUMS。只对自己创建的导出包执行校验与解包。导出保留作业标识，上传前确认来源和使用权限。

停止服务后，Windows 可执行 `.\Storm.cmd clean`，Linux 可执行 `.venv/bin/python -m storm clean`，只清理所选实验目录中已识别的归档。清理前先导出要保留的记录。回退直接停止专用进程，启动独立 Convergence II 检出，Mini v0.7.1 与 Observatory v0.3.1 保持原有数据路径。STORM 不改部署配置，不迁移现有数据库。
