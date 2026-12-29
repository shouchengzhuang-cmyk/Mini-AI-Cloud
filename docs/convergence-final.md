# Mini AI Cloud 0.8.0 · 联合发布

控制面 wheel 仅附上默认开发模式所需的 `scripts/fake_inference.py` 和运行配置。安装检查在仓库外的全新环境导入 API。STORM 与前端使用配套联合包，真实 CPU 模型需要另行准备。Kind 演练和 CLI 证据采集请在完整源码检出中运行。Fake 推理只用于隔离的开发和测试环境。

与 [Observatory 0.4.0](https://github.com/shouchengzhuang-cmyk/Observatory/releases/tag/v0.4.0) 配套。旧组合为 Mini 0.7.1、Observatory 0.3.1。两个版本都不执行生产部署。项目将实卡验证单独留待后续授权，`REAL_HW_NOT_RUN`，硬件证据上限 L2。

## 从源码运行

在空目录中并排检出两个标签。联合源码包使用相同目录名，已经附上前端构建。控制面 wheel 不含演练入口或开发依赖。Windows 需要 CPython 3.12 和 uv。自行构建前端还需 Node.js 24 和 npm。

```powershell
git clone -b v0.8.0 https://github.com/shouchengzhuang-cmyk/Mini-AI-Cloud.git Convergence-Mini
git clone -b v0.4.0 https://github.com/shouchengzhuang-cmyk/Observatory.git Convergence
uv sync --locked --python 3.12 --directory Convergence-Mini
uv sync --locked --python 3.12 --directory Convergence
npm ci --prefix Convergence/web/observatory
npm run build --prefix Convergence/web/observatory
Set-Location Convergence
.\Storm.cmd demo -Preset 09
.\Storm.cmd stop
```

从联合包启动时，先检查下载的 SHA-256，再在包根执行 `.\SETUP.cmd`。预先准备了对应平台的 uv 缓存可用 `.\SETUP.cmd --offline`。安装后 `.\STORM.cmd start` 打开浏览器，`.\STORM.cmd status` 返回本次地址，`.\STORM.cmd stop` 停止，不删除历史。常规联合演示另用 Convergence 内的 `Start-Convergence.cmd` 和 `Stop-Convergence.cmd`。在共享机器先检查端口并使用隔离模式。实验台只绑定回环地址，限可信本机，不提供多用户安全边界。

本地 Docker 构建会排除默认的 `.storm` 运行目录。若用 `--home` 指定其他位置，请将实验历史和进程状态放在 Docker 构建上下文之外。

## 兼容、验证与回退

- 业务库沿用原迁移序列，CLI、OpenAPI v1 保持原契约。可选 [O6 设备采集](o6-telemetry.md) 使用单机私有目录和稳定身份摘要。采集器与 API 需共享该目录。查询受项目与角色约束，采集缺口不补值。不要把整卡采样记作单次请求用量。
- [STORM](storm.md) 的请求用独立实验账本和隔离进程。故障控制只接收本轮目标。预设 07 的 Pack、Spread 是请求路由对照。08 基于 [PAI 样本投影](storm-atlas.md)，合成内容、队列与延迟都由本机实验产生。应用重启只恢复归档。未完成的实验会标为中断。
- [既有实验报告](storm-validation.md) 保留原版本、计时口径和真实失败样本。复验时从新目录分别运行 `python scripts/storm_drill.py --output build/run-01 --web ../Convergence/web/observatory/dist` 和[外置组件组合](storm-sidecars.md)。使用 Mini 已同步的虚拟环境，两个输出目录不能重用。外置 AIPerf CLI 保持隔离，存在[未解决的严重依赖风险](storm-supply-chain.md)，不推荐安装。
- [CPU 演示](observatory-cpu.md) 另需已校验的模型和推理程序。Fake 资源、模拟器、CPU 分别标识。设备发现、逻辑预留、Kubernetes 分配与容器绑定是不同证据。硬件验收按[独立工具包](o6-kit.md)执行，当前未验证物理多机、厂商驱动和硬件吞吐。
- 升级和退回均使用并排目录。先导出需保留的实验和轨迹，停止相应实例，确认端口和子进程已释放，切回原组合与原数据目录。不要将新归档直接交给旧版。停机时超过退出窗口的长请求可能被取消。停机后 `clean` 仅供有意清除该实验目录的已结束历史。
