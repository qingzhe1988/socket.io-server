# 性能对比说明：.NET 10 实现 vs Node.js socket.io 4.8.4

> 本文档给出当前 `.NET 10` 服务端与 Node.js `socket.io` 4.8.4 在同一台开发机、相同最小场景下的本地 microbenchmark 结果与解读。**这不是官方 Socket.IO 基准，也不构成吞吐 SLA；绝对数值高度依赖机器、运行时、客户端进程和负载模型。**

## 1. 测试环境

| 项目 | 值 |
| --- | --- |
| 测试时间（UTC） | 2026-12-21T12:22:47Z |
| 机器 | macOS Darwin 22.6.0（x64），Intel Core i5-7267U，4 核 @ 3.10 GHz，16 GB RAM |
| .NET 实现 | .NET SDK 10.0.401，`SocketIoServer.AspNetCore` `UseSocketIo`，Release（`net10.0`），1.1.0 P0 热路径优化工作区（基于 `d98b098`） |
| Node.js 实现 | Node `v24.18.0`，`socket.io` 4.8.4（server），`socket.io-client` 4.8.4 |
| 传输 | WebSocket-only，`127.0.0.1` loopback |
| 压缩 | 关闭（`perMessageDeflate=false`、`httpCompression=false`） |
| `maxHttpBufferSize` | `1,000,000` 字节 |
| 采样 | 每个场景 5 轮，先预热，再取中位数；本机同时存在其他开发进程，负载波动较大 |
| 原始结果 | `benchmarks/results/benchmark-latest.json` |

两个服务端使用相同的最小协议行为：`echo`（ACK 回显参数，支持文本与二进制 Buffer/byte[]）、`join`（加入房间）、`broadcast`（向 `"bench"` 房间发送 N 条 `bench-broadcast` 事件）。基准驱动是单独运行的 Node.js 进程，客户端和服务端共享同一台机器 CPU；每次只运行一个服务端。

## 2. 结果概览

| 场景 | 指标 | .NET 10 | Node.js 4.8.4 | .NET / Node |
| --- | --- | ---: | ---: | ---: |
| 握手连接（200 并发 WebSocket 建连） | connections/s | 1259.4 | 693.0 | 1.82× |
| 单连接 echo ACK（64B，顺序 2000 次） | ops/s | 3642.5 | 3554.2 | 1.02× |
| 单连接 echo ACK 延迟 | p50 / p95 / p99 (ms) | 0.197 / 0.577 / 1.947 | 0.165 / 0.598 / 2.600 | — |
| 高并发 echo ACK（32 clients，window 32，64B，48000 ops） | ops/s | 22680.2 | 16204.8 | 1.40× |
| 高并发 echo ACK 延迟 | p50 / p95 / p99 (ms) | 41.126 / 86.783 / 115.038 | 56.751 / 135.950 / 172.838 | — |
| 大载荷 echo ACK（16 clients，window 16，4KiB，8000 ops） | ops/s | 7928.2 | 5653.5 | 1.40× |
| 大载荷 echo ACK 延迟 | p50 / p95 / p99 (ms) | 25.852 / 68.431 / 80.496 | 34.965 / 124.528 / 183.687 | — |
| 64KiB 文本 echo（8 clients，window 8，800 ops） | ops/s | 776.2 | 662.2 | 1.17× |
| 64KiB 文本 echo 延迟 | p50 / p95 / p99 (ms) | 14.549 / 216.794 / 291.777 | 17.639 / 354.981 / 410.291 | — |
| 64KiB 二进制 echo（8 clients，window 8，400 ops） | ops/s | 1179.9 | 658.0 | 1.79× |
| 64KiB 二进制 echo 延迟 | p50 / p95 / p99 (ms) | 6.724 / 163.450 / 196.999 | 12.854 / 352.905 / 375.047 | — |
| 房间广播（64 clients × 200 条 = 12800 次投递） | deliveries/s | 89628.3 | 33967.1 | 2.64× |
| 房间广播总耗时 | ms | 142.8 | 376.8 | — |

## 3. 结果解读

### 3.1 本轮实测对比

- **单连接顺序 echo**：p50 延迟 Node 略低（0.165 ms vs 0.197 ms），吞吐基本持平（3554 vs 3643 ops/s）；本次 .NET 的 p99 长尾更低（1.947 ms vs 2.600 ms）。该场景对调度与 GC 很敏感，轮次之间波动明显。
- **高并发 64B / 4KiB / 64KiB 文本 / 64KiB 二进制 echo**：本轮 .NET 领先约 1.2×～1.8×（32 客户端 64B 1.40×、4KiB 1.40×、64KiB 文本 1.17×、64KiB 二进制 1.79×）。在 1.0.1 的旧基准中 Node 在 64B 高并发和 4KiB echo 上领先；方向变化来自 1.1.0 P0 对热路径的优化，但本机负载较高，仍需在目标 Linux 环境复测。
- **64 客户端房间广播**：.NET 领先约 2.6×（89628 vs 33967 deliveries/s），延续了旧版本在本地批量 fan-out 上的优势。
- **握手/建连**：200 并发连接场景波动很大（不同轮次可在约 700–1700 conn/s 间变化），本轮 .NET 为 1259 conn/s；不宜只凭单次数字下结论。

### 3.2 1.1.0 P0 优化前后对照（C#，同机相邻运行）

在同一台机器上、使用同一份新基准脚本（5 轮中位数），对 1.0.1 基线（`d98b098`）与 P0 优化后工作区做了相邻对照：

| 场景 | 1.0.1 基线 | P0 优化后 | 变化 |
| --- | ---: | ---: | ---: |
| 握手 connections/s | 1231.4 | 1259.4 | +2% |
| 单连接 echo ops/s | 2739.4 | 3642.5 | +33% |
| 单连接 echo p99 (ms) | 2.444 | 1.947 | -20% |
| 32 客户端 64B echo ops/s | 20845.5 | 22680.2 | +9% |
| 16 客户端 4KiB echo ops/s | 7223.5 | 7928.2 | +10% |
| 8 客户端 64KiB 文本 echo ops/s | 716.9 | 776.2 | +8% |
| 8 客户端 64KiB 二进制 echo ops/s | 916.0 | 1179.9 | +29% |
| 64 客户端广播 deliveries/s | 74749.5 | 89628.3 | +20% |

本机同时运行其他开发进程，绝对数值有明显噪声；上表反映同一时间窗口内的方向性收益，不是稳定容量承诺。

### 3.3 P0 热路径优化内容

- **WebSocket 收/发**：复用每连接接收缓冲区、分片时使用 `ArrayPool`，移除每条消息的 `MemoryStream` 分配；文本发送使用池化 UTF-8 缓冲区，二进制接收/发送减少额外拷贝。
- **Socket.IO 解析/编码**：入站文本事件/ACK 使用无 JSON DOM 的简单 ASCII 数组快速解析（复杂/转义/Unicode 负载回退完整 `JsonDocument` 校验）；出站使用直接 JSON 字符串构建，移除 `JsonNode` DOM 与“解析→校验→再序列化”的重复往返；响应头用 `string.Create` 直接拼接。
- **发送队列与分发**：无并发积压时走发送快速路径，移除每包闭包与链式任务；移除不必要的 async 包装；单监听器事件分发避免快照 List 分配；二进制附件减少重复拷贝。
- **基准扩展**：新增 64KiB 文本与 64KiB 二进制 echo 场景，以及 `--server <both|csharp|node>`、`--trials <n>` 参数。

### 3.4 为什么不能把这组数字当作完整结论

1. **客户端是同一个 Node.js 进程且与服务端共享 CPU**。高并发场景下客户端库也可能成为瓶颈，服务端差异会被压缩或放大。
2. **这是单机 loopback microbenchmark**：未覆盖 TLS、HTTP long-polling、Redis classic 适配器、多节点、跨网络 RTT、真实业务 payload、连接抖动、GC/LOH、内存占用和 CPU 火焰图。
3. **C# 存在 JIT/预热影响**：脚本已增加预热并取 5 轮中位数，但本机存在其他开发进程，负载波动明显；不同时间/机器上的结果可能不同。
4. **不同平台差异明显**：生产环境通常是 Linux 上的 Kestrel/容器和 Node LTS；本结果来自 macOS Intel 笔记本，仅代表当前开发机量级参考。

## 4. 工程建议

- **小消息高频 RPC/echo 场景**：当前 .NET 单连接延迟的 p50 已接近 Node（0.197 vs 0.165 ms），p99 更低；后续若仍追求最低延迟，可继续针对每包异步状态机与分配做 profiling。
- **大载荷/二进制场景**：本轮 .NET 已缩小并反超 4KiB/64KiB 本地基准；文本路径仍以 `string` 为中心，如后续需要进一步优化可评估 UTF-8 byte-first 解析/发送管线，二进制可继续减少中间拷贝。
- **房间广播/多客户端 fan-out 场景**：.NET 实现保持优势；上线前仍应测试真实房间数量、消息大小和跨节点 Redis 广播。
- **Redis 混合集群**：无论 .NET 还是 Node，跨节点性能主要由 Redis pub/sub、序列化（notepack/MSGPACK）和网络决定；需要 sticky sessions 的 polling 部署还必须考虑负载均衡策略。
- **容量规划**：把本 benchmark 当作 smoke/回归基线，而不是容量承诺；每次发布在目标 Linux 环境和实际客户端分布上复测。

## 5. 复现方式

前置：.NET SDK 10、Node.js >= 20、已安装固定 Node 依赖。

```bash
npm ci --prefix tests/interop
node benchmarks/run-benchmarks.mjs
# 可选：只跑某一端/调整轮数/输出路径
node benchmarks/run-benchmarks.mjs --server csharp --trials 5 --output benchmarks/results/csharp.json
node benchmarks/run-benchmarks.mjs --server node --trials 5 --output benchmarks/results/node.json
node benchmarks/run-benchmarks.mjs --trials 5 --output benchmarks/results/my-run.json
```

脚本会：

1. Release 构建 `benchmarks/SocketIoServer.BenchServer`（仅运行 C# 端时）；
2. 启动 C# 最小服务端（随机 loopback 端口），执行预热与场景轮次；
3. 启动 Node.js 最小服务端（`socket.io-4-8-4`），执行相同预热与场景；
4. 停止两个进程并输出汇总及 JSON 结果（默认 `benchmarks/results/benchmark-latest.json`）。

场景参数、每轮原始值和环境元数据均保存在 JSON 中，便于在不同机器或后续版本上对比。
