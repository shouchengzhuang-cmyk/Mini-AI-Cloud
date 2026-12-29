# STORM · 副本网络故障

每个 run 创建一个 `async with Network(binary, seed=42) as net`。默认 `binary=None` 使用进程内 native TCP 转发。指定二进制时仅使用独立 Toxiproxy，校验不符、启动失败、进程消失都报错。控制请求中断或响应丢失时关停本轮边车，由上层标记本轮失败并重新建立环境，不能把未收到的撤销确认记成成功。`net.backend` 区分两种实现。

## 接入与撤销

```python
async with Network(binary) as net:
    address = await net.attach("r1", owned_replica_port)
    await net.inject("r1", "f1", "latency")
    # 让本轮 Gateway 通过 address 调用副本，记录实际观测。
    await net.heal("r1", "f1")
    await net.detach("r1")
```

只允许启动器从受信 IPC 传入自己管理的端口，禁止 HTTP 请求、回放文件或用户指定目标。代理仅校验端口范围，无法凭数字证明端口归属。撤出路由后先 detach，再停止上游、释放端口。故障按副本和 fault_id 记账，同种效果在最后一个持有者撤销时消失；不同效果并存。detach 丢弃旧链路，重建须重新挂接并由编排器决定是否恢复原计划。native 每副本最多 128 条活动连接。

| 故障 | 下行或链路行为 |
|---|---|
| latency | 每块固定延迟 150 ms |
| jitter | 每块延迟 50–149 ms |
| bandwidth | 每秒 16000 字节，分块方式因后端而异 |
| timeout | 丢弃下行数据，由客户端设截止时间，恢复后使用新连接 |
| disconnect | 关闭连接。native 拒绝转发，Toxiproxy 暂停监听 |
| reset | native 通过 SO_LINGER=0 终止，Toxiproxy 使用 reset_peer |

本机回环 TCP 结果不代表跨机网络。客户端可能看到 EOF、重置或拒绝连接，未抓包时不能断言 TCP 标志位。限速、延迟和抖动受分块及事件循环影响。上游 [server.go](https://github.com/Shopify/toxiproxy/blob/b8b62b6238c22ec86e944a25bdeb4bda05534011/cmd/server/server.go) 创建的随机源没有传给 [latency.go](https://github.com/Shopify/toxiproxy/blob/b8b62b6238c22ec86e944a25bdeb4bda05534011/toxics/latency.go)。传入 seed 仍不能保证 Toxiproxy 抖动序列复现。固定基准禁用 jitter。

## 边车校验和隔离

[Shopify Toxiproxy](https://github.com/Shopify/toxiproxy/tree/b8b62b6238c22ec86e944a25bdeb4bda05534011)，[MIT](https://github.com/Shopify/toxiproxy/blob/b8b62b6238c22ec86e944a25bdeb4bda05534011/LICENSE)，不随项目分发。由固定提交 git archive 导出的干净源码在 WSL 使用 Go 1.27.5 构建，先执行 `go mod verify`，再用 `CGO_ENABLED=0 GOOS=linux GOARCH=amd64 go build -mod=readonly -trimpath -o /path/to/toxiproxy ./cmd/server`，Windows 目标替换为 `GOOS=windows` 和对应输出路径。只接受下列 SHA-256，更新须复核构建及两平台故障测试。

| 平台 | SHA-256 |
|---|---|
| Windows amd64 | `18c544b5c390ab489a9f1eef11c1a7e822fe87d6b277e4ece818621a03a813fa` |
| Linux amd64 | `b64b383f39c1360d2595ad957c6654bafc9d9665521e0658a9fd440a6bc55f66` |

仅在专用 STORM 进程及受信目录使用。控制端和数据端均绑定 127.0.0.1 动态端口。按本轮子 PID 查找控制监听，先验证匿名 401，再用每轮随机 Bearer 访问。禁用环境代理、重定向及日志输出。Windows 复用 scripts.observatory_job 的进程树 Job Object，Linux 在 exec 前设置父死信号并复查父 PID。回环绑定不能替代不受信任宿主上的租户隔离。

在对应平台将 `STORM_TEST_TOXIPROXY` 指向本地已核验产物，执行 `python -m pytest -q tests/unit/test_storm_network.py`。未提供路径时显式跳过边车项。测试通过本轮回环 echo 验证传输、故障叠加与撤销、清理及异常退出，不连接已有服务。
