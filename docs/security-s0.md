# S0 安全复核 · 2026-12-29

> 早期实测按原版本保留。当前边界见 [联合验收](convergence-release.md)。

**开发分支已收紧 Worker 权限。** Helm 在工作负载命名空间安装一条固定的双向拒绝策略。Worker 只能按名称读取，不能修改、删除或枚举策略。未改 Trivy 忽略文件或严重级别。

b93c961 的独立源码快照和重建镜像用下述阈值复扫，两个命令均返回 0。两份报告均包含 Helm role.yaml 和 networkpolicy.yaml，均为 0 项命中。离线使用缓存漏洞库和内置配置检查，线上结果以对应提交的 Actions 为准。

## 依赖范围

[失败的 Actions 运行](https://github.com/shouchengzhuang-cmyk/Mini-AI-Cloud/actions/runs/52461208239) 对应联合分支 51b4fb5，Trivy 0.70.0 对 uv.lock 报告 1 CRITICAL、13 HIGH。仓库扫描失败后镜像扫描未运行。同期通过 GitHub API 读取默认分支 main（9ef5dbf）开放的 81 条 Dependabot 记录，全部对应 uv.lock，包括 1 严重、24 高危、27 中危、29 低危。两套结果的覆盖范围不同，不应相加。

| 传递依赖 | 原版本 | 锁定修复版本 | 关联告警数 | 主要引入路径 |
|---|---|---|---:|---|
| certifi | 2026.7.22 | 2026.10.18 | 1 | httpx、requests、Kubernetes 客户端的 CA 信任 |
| aiohttp | 3.14.3 | 3.14.4 | 17 | kubernetes-asyncio |
| urllib3 | 2.7.0 | 2.8.0 | 3 | botocore、Docker SDK、Kubernetes 客户端 |
| multidict | 6.7.1 | 6.9.1 | 1 | aiohttp、yarl |
| Mako | 1.4.1 | 1.4.2 | 1 | Alembic 模板 |
| filelock | 3.32.3 | 4.3.0 | 39 | 开发组 pre-commit → virtualenv |
| virtualenv | 21.7.4 | 21.14.9 | 19 | 开发组 pre-commit |

使用 `uv lock -P <包名>==<修复版本>` 在同一次解析中定向更新七项，解析器连带更新 python-discovery 1.5.2 → 1.9.16、yarl 1.24.5 → 1.25.1。项目直接依赖及 pytest 等测试工具声明未变。按包名与 GitHub 返回的 vulnerable_version_range 使用 packaging.specifiers 逐项核对，原锁命中 81 条，新锁命中 0 条。这是本地版本范围比对，不能代表 GitHub 已关闭默认分支的告警。引入路径说明可达边界，未对每项漏洞进行利用验证。

## 构建与复扫

- 生产安装由无锁 `pip install .` 改为构建阶段 uv 0.12.5 的 `uv sync --locked --no-dev --no-editable --no-python-downloads`。镜像不携带预提交工具、测试组或构建用 uv，保留 UID 10001 和移除 pip 的要求。构建后读回上表前五项版本均匹配。构建后端 Hatchling 的隔离构建依赖与系统包仍随上游仓库变化，未验证位级可复现性。
- 本机缓存 `python:3.12-slim-bookworm`（sha256:0f5b26b9518d002b6173fd61daad821fa340635ebfec5bba471013f9ca114579）在原系统补丁步骤下仍有 3 CRITICAL、27 HIGH 可修复 Debian 命中。现按同一发行版应用已装软件包更新，索引获取失败立即终止构建。Docker Hub 拉取及默认 Debian 源在本机连接失败，实测通过 `--build-arg DEBIAN_MIRROR_HOST=mirrors.ustc.edu.cn` 使用 HTTPS 镜像，保留 Debian 签名校验。默认仍为 deb.debian.org。复扫系统包与 Python 包均为 0 项可修复 HIGH / CRITICAL。
- [Trivy Helm 参数](https://trivy.dev/docs/dev/guide/references/configuration/cli/trivy_config/) 对应的 `TRIVY_HELM_KUBE_VERSION=1.27.0` 在安全、发布两条工作流的仓库与镜像步骤都生效。保留 Chart 原有最低版本。原先 v1.20.0 渲染失败掩盖了 3 个 HIGH。默认空的拉取凭据名称列表不再写入 ConfigMap，设置名称时仍原样传递。Helm 3.17.3 的 lint 会移除默认 null 的 nodePort，现允许省略该字段，显式端口仍限制 30000–32767，并增加默认值 lint。
- 移除控制平面对 Services 的创建、删除及读取权限。Chart 安装阶段已经创建工作负载命名空间内的 `mini-ai-cloud-serving-pods` Headless Service，运行期适配器只管理 Pod。渲染校验精确检查允许的资源与动作。
- 首次复扫的 [KSV-0056](https://avd.aquasec.com/misconfig/ksv-0056) 来自 Worker 对 NetworkPolicy 的创建和删除权限。现在 Helm 同时渲染策略、按名称限定的 Role 和 KUBERNETES_BATCH_DENY_POLICY 配置。禁网任务启动前，Worker 重新读取策略，检查命名空间、名称、删除状态、精确选择器及双向空规则。验证失败不创建 Job。完成任务时保留共享策略。未配置该参数的独立旧版适配器仍使用按执行创建和回收的模式。
- 临时 Kind 集群应用实际模板，模拟 Worker 服务账户读取指定策略成功。读取其他名称及 create、update、delete、patch、list、watch 均被拒绝。测试后销毁集群。该验证覆盖授权和策略对象，未实测跨 Pod 数据包。部署前确认 CNI 支持 NetworkPolicy，专用命名空间没有与禁网标签重叠的放行策略。Kubernetes 会合并多条策略的允许范围。
- 升级前排空旧 Worker 并确认旧执行策略已回收，新 Chart 和 Worker 镜像配套更新。卸载或回滚前先排空依赖共享策略的禁网任务。不得在任务运行时删除共享策略。此次未更改现有部署。

本地使用与 CI 相同的 Trivy 0.70.0 扫描器、阈值、原有忽略文件和 `--ignore-unfixed`。WSL 无法直接拉取镜像数据库，改由宿主机从官方 mirror.gcr.io/aquasec/trivy-db:2 下载并核对 OCI 层摘要。数据库更新时间为 2026-12-29 01:15:59 UTC，离线复扫使用内置配置规则，远端运行的规则版本可能不同。

```bash
uv sync --locked --all-groups
uv run --locked python scripts/release_gate.py validate
uv run --locked python scripts/validate_helm_render.py
bash scripts/test_live_isolated.sh -q -rs
docker build -f docker/Dockerfile -t mini-ai-cloud:release-gate .
export TRIVY_HELM_KUBE_VERSION=1.27.0
flags=(--scanners vuln,secret,misconfig --severity HIGH,CRITICAL --ignore-unfixed --ignorefile .trivyignore.yaml --exit-code 1)
trivy fs "${flags[@]}" .
trivy image "${flags[@]}" mini-ai-cloud:release-gate
```

## 回归边界

WSL Ubuntu 24.04、Python 3.12.3，以 51b4fb5 配合定向更新锁和隔离补丁跑全套，1,142 通过、1 跳过、1 警告，158.42 秒。唯一跳过项为需另启 Kind 的真实 serving 生命周期，警告为 FastAPI TestClient 依赖弃用。收紧角色后复测 Helm、Kubernetes serving 适配器与 release gate，83 项通过。渲染正负例、发布契约校验通过。首轮隔离问题、风险与修订见[独立记录](live-isolation.md)。未重跑 GitHub 工作流、真实 Kind 或生产环境。
