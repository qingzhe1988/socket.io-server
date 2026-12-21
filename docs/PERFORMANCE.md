# 性能对比说明：.NET 10 实现 vs Node.js socket.io 4.8.4

> 本文档给出当前 `.NET 10` 服务端与 Node.js `socket.io` 4.8.4 在同一台开发机、相同最小场景下的本地 microbenchmark 结果与解读。**这不是官方 Socket.IO 基准，也不构成吞吐 SLA；绝对数值高度依赖机器、运行时、客户端进程和负载模型。**

## 1. 测试环境

| 项目 | 值 |
| --- | --- |
| 测试时间（UTC） | 2026-12-21T03:43:59Z |
| 机器 | macOS Darwin 22.6.0（x64），Intel Core i5-7267U，4 核 @ 3.10 GHz，16 GB RAM |
| .NET 实现 | .NET SDK 10.0.401，`SocketIoServer.AspNetCore` `UseSocketIo`，Release（`net10.0`） |
| Node.js 实现 | Node `v24.18.0`，`socket.io` 4.8.4（server），`socket.io-client` 4.8.4 |
| 基准代码基线 | `b81770d`（加上本目录基准 harness 改动） |
| 传输 | WebSocket-only，`127.0.0.1` loopback |
| 压缩 | 关闭（`perMessageDeflate=false`、`httpCompression=false`） |
| `maxHttpBufferSize` | `1,000,000` 字节 |
| 采样 | 每个场景 5 轮，先预热，再取中位数 |
| 原始结果 | `benchmarks/results/benchmark-latest.json` |

两个服务端使用相同的最小协议行为：`echo`（ACK 回显参数）、`join`（加入房间）、`broadcast`（向 `"bench"` 房间发送 N 条 `bench-broadcast` 事件）。基准驱动是单独运行的 Node.js 进程，客户端和服务端共享同一台机器 CPU；每次只运行一个服务端。

## 2. 结果概览

| 场景 | 指标 | .NET 10 | Node.js 4.8.4 | .NET / Node |
| --- | --- | ---: | ---: | ---: |
| 握手连接（200 并发 WebSocket 建连） | connections/s | 701.1 | 1042.6 | 0.67× |
| 单连接 echo ACK（64B，顺序 2000 次） | ops/s | 1322.6 | 3773.6 | 0.35× |
| 单连接 echo ACK 延迟 | p50 / p95 / p99 (ms) | 0.24 / 2.41 / 9.69 | 0.17 / 0.62 / 2.04 | — |
| 高并发 echo ACK（32 clients，window 32，64B，48000 ops） | ops/s | 10875.4 | 14717.5 | 0.74× |
| 高并发 echo ACK 延迟 | p50 / p95 / p99 (ms) | 77.40 / 180.14 / 290.98 | 57.92 / 158.80 / 197.46 | — |
| 大载荷 echo ACK（16 clients，window 16，4KiB，8000 ops） | ops/s | 4090.0 | 6515.7 | 0.63× |
| 大载荷 echo ACK 延迟 | p50 / p95 / p99 (ms) | 50.04 / 145.87 / 199.87 | 33.42 / 94.16 / 133.72 | — |
| 房间广播（64 clients × 200 条 = 12800 次投递） | deliveries/s | 49370.2 | 29053.6 | 1.70× |
| 房间广播总耗时 | ms | 259.3 | 440.6 | — |

## 3. 结果解读

### 3.1 本轮实测中 Node.js 更快的部分

- **握手/建连**：Node 约快 1.5 倍（1042.6 vs 701.1 conn/s）。该场景包含客户端建连开销，200 个连接同时发起时波动较大（.NET 单轮 577.8–1312.5 conn/s，Node 397.0–1389.2 conn/s），不应只看单次数字。
- **单连接顺序 ACK 延迟和吞吐**：Node p50 约 0.17 ms，.NET 约 0.24 ms；本轮 .NET 的 p95/p99 长尾更明显（2.41/9.69 ms vs 0.62/2.04 ms），顺序 ops/s 约 1322.6 vs 3773.6。该场景对每次事件的处理路径（JSON 读写、对象绑定、异步状态机、Kestrel/ASP.NET Core 管线）非常敏感。
- **64B 与 4KiB echo 吞吐**：Node 分别约快 1.35 倍和 1.59 倍；负载下两侧延迟都包含排队时间（window 32/16 的在途请求），不能直接当作单次 RTT。

### 3.2 本轮实测中 .NET 更快的部分

- **64 客户端房间广播 fan-out**：.NET 约 49370 deliveries/s，Node 约 29054 deliveries/s，本轮 .NET 约快 1.7 倍（总耗时 259.3 ms vs 440.6 ms）。C# 路径在单进程内通过 adapter 批量分发并复用已序列化数据路径，在这组“同房间、多客户端、连续广播”负载下表现更好；Node 侧每轮循环调用 `io.to(...).emit(...)` 的广播路径在此微基准中开销更高。
- 广播结果同样存在显著波动（.NET 单轮 21777–58100 deliveries/s，Node 22881–48742 deliveries/s）；需要用目标部署环境和真实房间/载荷分布复测。

### 3.3 为什么不能把这组数字当作完整结论

1. **客户端是同一个 Node.js 进程且与服务端共享 CPU**。高并发场景下客户端库也可能成为瓶颈，服务端差异会被压缩或放大。
2. **这是单机 loopback microbenchmark**：未覆盖 TLS、HTTP long-polling、Redis classic 适配器、多节点、跨网络 RTT、真实业务 payload、连接抖动、GC/LOH、内存占用和 CPU 火焰图。
3. **C# 存在 JIT/预热影响**：脚本已增加预热并取 5 轮中位数，但前几轮仍可能受 JIT、GC 和 CPU 热节流影响；两轮独立运行方向一致（Node 在 echo/握手领先、.NET 在广播 fan-out 领先），但具体数值波动很大。
4. **不同平台差异明显**：生产环境通常是 Linux 上的 Kestrel/容器和 Node LTS；本结果来自 macOS Intel 笔记本，仅代表当前开发机量级参考。

## 4. 工程建议

- **小消息高频 RPC/echo 场景**：如果目标是最低延迟或最高 QPS，Node.js `socket.io` 4.8.4 在本次测试中更有优势；若使用 .NET 实现，建议在目标硬件上以真实 payload 复测，并针对热点路径做 profiling（JSON 序列化、事件分发、ACK 分配）。
- **房间广播/多客户端 fan-out 场景**：本次测试中 .NET 实现有优势；上线前仍应测试真实房间数量、消息大小和跨节点 Redis 广播。
- **Redis 混合集群**：无论 .NET 还是 Node，跨节点性能主要由 Redis pub/sub、序列化（notepack/MSGPACK）和网络决定；需要 sticky sessions 的 polling 部署还必须考虑负载均衡策略。
- **容量规划**：把本 benchmark 当作 smoke/回归基线，而不是容量承诺；每次发布在目标 Linux 环境和实际客户端分布上复测。

## 5. 复现方式

前置：.NET SDK 10、Node.js >= 20、已安装固定 Node 依赖。

```bash
npm ci --prefix tests/interop
node benchmarks/run-benchmarks.mjs
# 可选输出路径
node benchmarks/run-benchmarks.mjs --output benchmarks/results/my-run.json
```

脚本会：

1. Release 构建 `benchmarks/SocketIoServer.BenchServer`；
2. 启动 C# 最小服务端（随机 loopback 端口），执行预热与 5 轮场景；
3. 启动 Node.js 最小服务端（`socket.io-4-8-4`），执行相同预热与场景；
4. 停止两个进程并输出汇总及 JSON 结果（`benchmarks/results/benchmark-latest.json`）。

场景参数、每轮原始值和环境元数据均保存在 JSON 中，便于在不同机器或后续版本上对比。
