# STORM 外置依赖复核 · 2026-12-29

四个 Go 1.27.5 产物通过哈希复核，本轮按版本查库均无命中。AIPerf 0.15.0 独立环境仍有 **3 包、5 个去重 CVE**，最高 Critical，当前无满足上游约束的完整修复。保留锁和历史结果供复核，默认安装、发行包和服务进程均不引入该环境，外置 CLI 暂不推荐安装。PAI 投影离线再生一致，分发时保留单独数据许可。

## 范围和复核方法

从 Linux、Windows 二进制的 `go version -m` 提取 stdlib 和带版本的 dep，从 WSL Python 3.12 的 `importlib.metadata.distributions()` 提取规范化包名及版本。向 [OSV querybatch](https://google.github.io/osv.dev/api/post-v1-querybatch/) 仅发送公开生态、包名和版本，逐项核对返回长度及分页。138 个 PyPI 版本、163 个 Go 模块版本和 2 个标准库版本合计 303 项。Go 模块额外去除 v 前缀复查一次，结果一致。按漏洞详情的 aliases 去重。未上传源码、锁文件或日志，未安装依赖或连接运行服务。

这是日期相关的版本匹配，未做符号可达性分析。Go 主程序在构建信息中记为 (devel)，由提交及构建哈希识别，不纳入有版本模块的零命中结论。未扫描 OS、解释器、原生轮子内嵌库或本地修改的源码。复验可对相同输入按每批至多 80 项 POST 到 `https://api.osv.dev/v1/querybatch`，请求形如 `{"queries":[{"package":{"ecosystem":"Go","name":"stdlib"},"version":"1.27.5"}]}`，再按 ID 取 `https://api.osv.dev/v1/vulns/{id}`。库更新后需重新记录结果。

## Go 产物

独立读取 Linux、Windows 的四个产物，用 `sha256sum` 对照 Mini 的 `scripts/storm_sidecars.py`，四项完全一致。构建步骤见 [构建说明](storm-sidecars.md)，随后从固定提交在独立目录离线重建，二次构建的四个摘要也全部一致。表内计数含 stdlib。

| amd64 | 版本项 | SHA-256 |
|---|---:|---|
| Linux storm-llmd | 148 | 17aa52632268640fd6166a44bb82e12f09fce63a848fa612b20e2488857e2a3c |
| Windows storm-llmd.exe | 148 | e722658e866e2c854f102979bb15114cc6f772c9048d50d8795176ab7baf09f7 |
| Linux toxiproxy | 16 | b64b383f39c1360d2595ad957c6654bafc9d9665521e0658a9fd440a6bc55f66 |
| Windows toxiproxy.exe | 15 | 18c544b5c390ab489a9f1eef11c1a7e822fe87d6b277e4ece818621a03a813fa |

旧缓存 Toxiproxy 用 Go 1.27.0，stdlib 版本命中 21 条 [Go 通告](https://go.dev/security/vuln/database)，不能据此推断 21 条均能从程序触发。编号前缀 GO-2026-，后缀 6599、6600、6603、6604、6605、6607、6608、6609、6610、6611、6612、6613、6617、6809、6859、7037、7038、7039、7049、7051、7052。7051 单条详情查询超时，保留批量命中。新旧产物模块版本逐项对照，仅 Toxiproxy 的 stdlib 发生变化。新版 `storm/network_toxi.py` 也已锁定两个新摘要，勿复用旧缓存路径。

## AIPerf 独立环境

`scripts/aiperf-py312.lock` 与 WSL 的 aip.lock SHA-256 同为 `29988bce7ccaf786d07f92cf251906959cf57e11148651c4d33b5bc9a825e6ab`。安装集与锁的名称、版本对称差为 0。`uv pip check --offline --python aiperf-env/bin/python` 验证 138 包依赖兼容。[AIPerf 0.15.0](https://pypi.org/pypi/aiperf/0.15.0/json) wheel 的 PyPI SHA-256 为 `6dfb5b8d507a7c79124f7deae5f7cd44ffeb57d8252ef25319945cc1d5d86bac`，锁内包含此摘要。未逐包重下载或重新校验安装后文件。研究快照 0.16.0 与实际安装不同。

| 锁定包 | 公开通告及影响 | 升级约束 |
|---|---|---|
| orjson 3.11.9 | [CVE-2026-120506](https://osv.dev/vulnerability/GHSA-x24x-6cph-g679) Critical，嵌套数组序列化越界写。[CVE-2026-111182](https://osv.dev/vulnerability/GHSA-8w9h-qcf8-jg86) High，键名错误替换。[CVE-2026-111189](https://osv.dev/vulnerability/GHSA-xx49-6mph-j9xm) Moderate，已释放 memoryview 的读取风险。 | AIPerf 约束 ~=3.11.7，全段命中。三份 GHSA 均覆盖到 [3.13.0](https://pypi.org/pypi/orjson/json)，修复提交不能当成已发布的兼容轮子。 |
| Pillow 13.0.0 | [CVE-2026-137940](https://osv.dev/vulnerability/GHSA-rr9w-vmjp-9cg9) Moderate，ImageMath 整数运算异常。 | ~=13.0.0，查到的 [最新版本](https://pypi.org/pypi/pillow/json) 仍受影响。 |
| transformers 5.24.1 | [CVE-2026-145808](https://osv.dev/vulnerability/GHSA-p9cj-vqc4-6qf6) High，serve 模型加载限制绕过，特定条件下可执行代码。 | >=5.25.0 修复。逐个核对 PyPI 上未撤回的稳定版本 [5.25.0](https://pypi.org/pypi/transformers/5.25.0/json)、[5.25.1](https://pypi.org/pypi/transformers/5.25.1/json)、[5.26.0](https://pypi.org/pypi/transformers/5.26.0/json)、[5.27.0](https://pypi.org/pypi/transformers/5.27.0/json)、[5.27.1](https://pypi.org/pypi/transformers/5.27.1/json)，均需 huggingface-hub >=2.4.0,<3.0，AIPerf 则需 >=0.34.0,<2.0。 |

orjson 的 PYSEC-2026-4403、4405、4406 与三个 GHSA 分别为别名。AIPerf 的 `dataset/loader/raw_payload.py` 真实使用 orjson.loads。脚本只生成固定合成输入，在独立 Linux 网络等命名空间中的回环地址做协议对照，不加载外部模型。该流程未见 transformers serve 或 Pillow ImageMath 调用，仍保留全部命中。隔离降低外部输入风险，无法修复解析器。待上游兼容版本可用后重新解锁、查库、验证环境与流式协议，不跳过约束或屏蔽告警。

## 许可和数据复算

- [Shopify Toxiproxy](https://github.com/Shopify/toxiproxy/blob/b8b62b6238c22ec86e944a25bdeb4bda05534011/LICENSE) 为 MIT，保留 2014 Shopify 版权和许可文本。[llm-d](https://github.com/llm-d/llm-d-inference-sim/blob/60ea4f3e3e0ae251e7e483d31cece6072d62e809/LICENSE) 为 [Apache-2.0](https://www.apache.org/licenses/LICENSE-2.0)，构建覆盖层将 HTTP 监听约束到 127.0.0.1。再分发时标明改动、附许可并保留适用声明。两仓当前根目录均未见 NOTICE。
- AIPerf 实装发行物声明 Apache-2.0，含 LICENSE 和 ATTRIBUTIONS.md。其依赖包含 MPL-2.0 等多种许可，11 项未从 License 或 License-Expression 头取得声明。若分发虚拟环境或 Go 二进制，需按实际打包的依赖和内嵌库补齐许可及相关义务，当前审查未覆盖全部传递依赖的再分发授权。
- [Alibaba PAI v2020 数据许可](https://github.com/alibaba/clusterdata/blob/3858992ca41bf92082e6d6522ddf0bebd14e838b/cluster-trace-gpu-v2020/LICENSE) 为 [CC BY 4.0](https://creativecommons.org/licenses/by/4.0/)。在 Mini 根目录用 `python -B -m scripts.storm_atlas_projection ../upstream/sample/pai_job_no_estimate_100K.prefix.csv` 可复核。本次直接调用同一 generate 函数完成 32751 字节前缀长度、摘要校验，158 行投影生成源码与 `storm/atlas_data.py` 文本完全一致。仅保留作业 ID、提交时间、时长和 GPU 数，无用户列。投影摘要 `7809c8da260943cd930e12837b3d8914ef0c2c5d39ba93b1ee70e87522e2204a`。保留 [转换说明](storm-atlas.md) 的 Alibaba PAI、Weng 等 NSDI 2022、源链接、许可及筛选与规范化说明。数据独立于项目 MIT 许可，不能据此推断全量集群分布或真实推理速度。
