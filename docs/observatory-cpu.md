# Observatory · 本机 Real CPU 推理

## 启动和回退

在 Windows x64 的 Mini 工作树运行。使用已有开发虚拟环境和相邻 Observatory 构建产物，默认资源目录为 `D:\Downloads\observatory-cpu`。若自定义目录，三个命令均可追加 `--cpu-dir <绝对路径>`，应指向工作树外的本机个人目录。

```powershell
$env:PYTHONUTF8 = '1'
.\.venv\Scripts\python.exe -m scripts.observatory_cpu_setup
.\.venv\Scripts\python.exe -m scripts.observatory_demo --cpu --port 8891
```

首次运行 setup 下载已固定版本的模型与 CPU 运行库。再次运行只检查已有文件，发现校验错误时中止。后续演示直接运行第二条命令，即使断网也可启动。若校验失败，换一个空目录运行 setup 后再启动。没有模型时仍可使用隔离控制台及原有 Fake 探针。打开 [本机控制台](http://127.0.0.1:8891/observatory/)，进入本地隔离演示并在网关页选择真实 CPU。模型启动、停止和重启只影响本次演示里的模型子进程。

在前台按 Ctrl+C 关闭整个演示。自动化启动可附加 `--stop-file <尚不存在的本机路径>`，创建该文件触发正常关闭。关闭时先供请求收尾，再回收子进程。Windows 专用演示进程通过 Job Object 在 API 异常退出后回收模型，仍应优先正常停止。去掉 `--cpu` 即恢复原演示模式，不需数据库迁移。保留 CPU 目录可在下次启动恢复历史。运行一次隔离实测使用

```powershell
.\.venv\Scripts\python.exe -m scripts.observatory_cpu_check
```

此脚本单独启动两次临时端口的控制台，主动终止其本次派生且路径匹配的模型进程，验证失败检测、重启和历史恢复。会给当前 CPU 目录增加四条测试追踪。在演示机内存紧张时，请先正常退出其他 CPU 演示再测试。离线单测无需下载模型。

## 资源选择

本次主机为 Windows 11 家庭版 10.0.26300，Intel Core i5-13500H，12 核 16 线程。WSL2 Ubuntu 24.04 中检测到 SSE4.2、AVX、AVX2、FMA、AVX-VNNI 和 Docker Server 29.7.2。Windows PATH 未检测到 Docker、Ollama 或 llama-server。Windows 可见内存约 15.73 GiB，探测时可用约 501 MiB，C、D 盘分别余 25.33、420.26 GiB。在常见模型缓存、项目及下载目录未发现可直接复用的 GGUF。未要求安装 Docker Desktop 或系统级服务。

| 候选方案 | 在此演示里的取舍 |
| --- | --- |
| [llama.cpp](https://github.com/ggml-org/llama.cpp/blob/master/tools/server/README.md) | 选用官方 Windows CPU 预编译服务，支持 OpenAI 兼容请求、SSE 和健康探测，可以独立回收。 |
| [Ollama](https://docs.ollama.com/api/chat) | 已装有守护进程时适合复用。本机需要额外安装和管理模型目录。 |
| [ONNX Runtime GenAI](https://onnxruntime.ai/docs/genai/) | 可走本地生成，需匹配 ONNX 模型包和分词配置，还要实现服务协议。 |
| [Transformers CPU](https://huggingface.co/docs/transformers/en/llm_tutorial) | 便于扩展模型逻辑，在本机仍要单独引入推理框架和 HTTP 服务层。 |

模型为 [Qwen/Qwen2.5-0.5B-Instruct-GGUF](https://huggingface.co/Qwen/Qwen2.5-0.5B-Instruct-GGUF/tree/9217f5db79a29953eb74d5343926648285ec7e67)，Apache-2.0，Q4_K_M，491400032 字节。[llama.cpp b13792](https://github.com/ggml-org/llama.cpp/releases/tag/b13792) 使用 win-cpu-x64 包。模型、压缩包 SHA-256 和来源固定于 [setup](../scripts/observatory_cpu_setup.py)。启动时还逐个核对安装目录的 DLL 与 EXE。未引入新的 Mini 依赖。中文回答来自本地模型，小模型的事实准确性不作保证。

## 控制边界

- 只有 `--cpu` 模式启动本机 llama-server 子进程。推理使用 4 个线程、1024 token 上下文、单槽、零 GPU 层、128 token 输出上限、关闭内置网页和提示缓存复用。内存声明 1024 MiB 是 Mini 配额，未设置操作系统级硬内存上限。
- 模型绑定随机回环端口，每次启动重新生成内存凭据。健康检查成功、模型列表拒绝匿名并通过私有认证后，才在 Mini 发布副本。模型服务为 `llama.cpp`，执行环境字段 `runtime_type=fake` 沿用隔离沙箱。专用 Worker 只声明 llama.cpp 能力。Fake GPU 任务由另外两个演示节点执行，不代表真实 GPU。
- 仅为 CPU 演示的 SQLite 内存库复制表元数据，允许模型服务和副本使用 llama.cpp。现有数据库 CHECK 和标准模型注册、服务创建请求仍限定 vllm、fake。专用控制器调用 Mini 仓库建立服务、申领副本、绑定执行、续约和清理。Mini 负责鉴权、服务发现、健康探测、路由、转发、释放和用量登记。模型进程由本机演示控制器管理，未实现生产部署或跨机模型调度。
- GET `/observatory-demo/cpu` 需要 MODEL_READ。POST 同路径需要 MODEL_MANAGE 和精确的本机 Origin，参数 action 为 start、stop 或 restart。模型退出后控制器将状态置为 failed，主动重启可恢复。模型服务忙时管理操作返回 409。
- POST `/v1/chat/completions` 使用 Mini 会话 API Key 和真实 Gateway。只接受 model 为 observatory-cpu、messages 仅含一条 1–300 字符的 user 消息、布尔 stream 和 1–128 的 max_tokens。温度固定为零，SSE 自动请求用量。超出 8192 字节返回 413，参数越界返回 422，单槽忙返回 429，模型未就绪返回 503。关闭 SSE 连接触发断开与释放。普通 JSON 请求在网关缓冲，无法保证浏览器停止等待时立即中止上游。网关首块和总超时默认 30 秒和 120 秒。
- CPU 目录保存随机 `project-id` 与 `traces.db`。演示重启后需重新授权。只有历史追踪持久化，原用户、会话、服务和用量行仍为临时数据。每位能使用本机演示入口的人都能申请该演示项目的会话，应仅在受信任个人机器上使用。历史记录不存全文、认证头或内部地址。

## 实测记录

以下是同一次隔离自检的顺序样本。运行时主机还有并行任务，数据只说明本机这一轮真实执行。各请求上限 96 token。端到端耗时从客户端发出到响应读完或主动断开；速度为生成 token 数除以端到端秒数。CPU 使用 psutil 的进程值，100% 对应一个逻辑核。RSS 是请求起止和 SSE 各帧期间采样的最大工作集，可能遗漏瞬时峰值。

| 输入及方式 | 请求 ID 前八位 | 输出开头 | 首文本 ms | 客户端 ms | 生成 token | token/s | CPU | RSS MiB |
| --- | --- | --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 解释集群，普通 JSON | 13285e0f | 集群是指一组相互连接的计算机 | — | 3843.20 | 26 | 6.77 | 244.7% | 501.9 |
| 介绍故宫，SSE | cfd22d69 | 故宫，又称紫禁城 | 1126.968 | 3574.93 | 33 | 9.23 | 296.8% | 502.2 |
| 旅行日记，收到首段即断开 | 1ca2cdad | 标题 | 1317.359 | 1462.92 | — | — | 248.8% | 502.4 |
| 终止并重启模型后描述海洋，SSE | 60f84c15 | 海洋是地球表面最大的生态系统 | 981.475 | 2704.46 | 19 | 7.03 | 304.5% | 501.3 |

首文本以网关识别首个非空 SSE 文本事件为准。取消的网关收尾耗时 2170.327 ms，长于客户端等待时间。重新读取 SQLite 的四个追踪，total_tokens 依次为 61、71、空、53，包含提示与输出。四个请求的持久化追踪均标为 real_cpu，结尾为 released、recorded，查询副本 active_requests 均归零。取消的请求缺少完整用量，不估算生成 token。测试终止模型后观察到 failed 及推理 503，重新启动后成功生成。再次重启整个演示并签发新会话，四个请求的 UUID 均可从历史查询匹配。未在该轮实机测试注入超时。

## OpenAPI 兼容性

响应使用的 ServingRuntime 增加 llama.cpp 枚举值。仅本地 CPU 演示能产生该值，使用穷举分支的客户端对接演示时需处理它。ServiceCreate、RegisteredModelCreate 的 runtime 继续限定 vllm 与 fake，默认值仍为 vllm。两者在 OpenAPI 中用独立的内联枚举表示，以免误向客户端宣告可通过生产接口创建本地模型。生成式 SDK 可能因此产生独立的入参枚举。CLI 契约、生产库约束与已有部署不变。
