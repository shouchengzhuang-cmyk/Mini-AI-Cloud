# 离线复现 STORM 可选组件

在 Linux x86-64 或 WSL2 x86-64 上生成 Linux/Windows amd64 的 Toxiproxy 和 llm-d 模拟器。脚本不会启动服务、克隆仓库、修改源工作树、安装 Go 或修改系统设置。机器需要 Python 3.12、Git、Go 1.27.0 和 1.27.5。一个版本可通过 PATH 的 go 命令提供，另一个使用已安装的版本命令或已有 Go toolchain 缓存。离线构建还需两套上游对应的模块缓存。

| 本地目录名 | 上游 | 固定提交 | Go |
| --- | --- | --- | --- |
| toxiproxy | [Shopify/toxiproxy](https://github.com/Shopify/toxiproxy/tree/b8b62b6238c22ec86e944a25bdeb4bda05534011) | b8b62b6238c22ec86e944a25bdeb4bda05534011 | 1.27.0 |
| llm-d-inference-sim | [llm-d/llm-d-inference-sim](https://github.com/llm-d/llm-d-inference-sim/tree/60ea4f3e3e0ae251e7e483d31cece6072d62e809) | 60ea4f3e3e0ae251e7e483d31cece6072d62e809 | 1.27.5 |

在 Mini 根目录执行以下命令。将 SRC 改为两个本地 Git 工作树的共同父目录，输出目录必须尚不存在。工具在构建子进程中强制 GOPROXY=off，沿用模块校验。预热缓存时，需先在各自固定提交目录用对应 Go 版本单独执行 go mod download 和 go mod verify。

```bash
SRC=../upstream
GOPROXY=off python3 scripts/storm_sidecars.py --upstream "$SRC" --target linux --dry-run
GOPROXY=off python3 scripts/storm_sidecars.py --upstream "$SRC" --target linux --output ./sidecars-linux
GOPROXY=off python3 scripts/storm_sidecars.py --upstream "$SRC" --target windows --output ./sidecars-windows
sha256sum ./sidecars-linux/* ./sidecars-windows/*
```

dry-run 校验仓库 HEAD、工具链和校验设置，打印 Go 构建命令及预期摘要。正式构建使用 git archive 导出固定提交，未提交改动不参与构建。llm-d 在临时目录生成 Go overlay，仅将 pkg/communication/http.go 的 HTTP 监听从所有 IPv4 地址改成 127.0.0.1。原版二进制不能替代。Toxiproxy 使用上游 cmd/server，启动时由 STORM 指定回环地址。这里不测试网络故障注入或模型行为。

两项构建均用 CGO_ENABLED=0、GOMAXPROCS=4、-trimpath 和 -mod=readonly。脚本拒绝禁用校验、校验豁免及额外 GOFLAGS，检查 go mod verify、go.sum 不变和逐文件 SHA-256。全部通过后才新建输出目录，文件以排他方式写入。构建失败请核对提交、工具链、缓存和编译参数，不能靠更新摘要或跳过校验放行。

| 目标 | 文件 | 实测 SHA-256 |
| --- | --- | --- |
| linux | toxiproxy | 277edb33f4feab55805a9bb4219f46279bf3b29cc6e1410110951362c9641bb2 |
| linux | storm-llmd | 17aa52632268640fd6166a44bb82e12f09fce63a848fa612b20e2488857e2a3c |
| windows | toxiproxy.exe | 06bf1d38d9bbdb0981d011cb0c1f3fe5a716976637c32624f7152f4e2a9773b8 |
| windows | storm-llmd.exe | e722658e866e2c854f102979bb15114cc6f772c9048d50d8795176ab7baf09f7 |

本次在 WSL Ubuntu 24.04 使用已有缓存离线构建两种目标，另用 sha256sum 复核四个结果。对照测试在测试进程内替换预期提交或预期摘要，均被拒绝且未生成目标目录。既有输出目录测试保留原文件。仓库不附二进制，若分发需单独处理上游许可证、声明和修改说明。
