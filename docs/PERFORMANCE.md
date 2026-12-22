# 性能对比说明：.NET 10 实现 vs Node.js socket.io 4.8.4

> 本文档给出当前 `.NET 10` 服务端与 Node.js `socket.io` 4.8.4 在同一台开发机、相同最小场景下的本地 microbenchmark、内存与压力测试结果与解读。**这不是官方 Socket.IO 基准，也不构成吞吐/内存 SLA；绝对数值高度依赖机器、运行时、客户端进程和负载模型。**

## 1. 测试环境

| 项目 | 值 |
| --- | --- |
| 测试时间（UTC） | 2026-12-22T03:00:28Z |
| 机器 | macOS Darwin 22.6.0（x64），Intel Core i5-7267U，4 核 @ 3.10 GHz，16 GB RAM |
| .NET 实现 | .NET SDK 10.0.401，`SocketIoServer.AspNetCore` `UseSocketIo`，Release（`net10.0`），1.1.0 P0 优化工作区 + 内存/压力基准扩展（基于 `f1e239d`） |
| Node.js 实现 | Node `v24.18.0`，`socket.io` 4.8.4（server），`socket.io-client` 4.8.4 |
| 传输 | WebSocket-only，`127.0.0.1` loopback |
| 压缩 | 关闭（`perMessageDeflate=false`、`httpCompression=false`） |
| `maxHttpBufferSize` | `1,000,000` 字节 |
| 采样 | 常规场景每个 5 轮；压力场景每个 3 轮；先预热，再取中位数；本机同时存在其他开发进程，负载波动较大 |
| 内存测量 | 服务端 `/bench-memory` 端点：启动每 50ms 采样一次；C# 使用 `Environment.WorkingSet` + GC 堆/分配计数，Node 使用 `process.memoryUsage()`（rss/heapUsed/external/arrayBuffers） |
| 原始结果 | `benchmarks/results/benchmark-latest.json` |

两个服务端使用相同的最小协议行为：`echo`（ACK 回显参数，支持文本与二进制 Buffer/byte[]）、`join`（加入房间）、`broadcast`（向 `"bench"` 房间发送 N 条 `bench-broadcast` 事件）。基准驱动是单独运行的 Node.js 进程，客户端和服务端共享同一台机器 CPU；每次只运行一个服务端。

## 2. 吞吐与延迟结果概览

| 场景 | 指标 | .NET 10 | Node.js 4.8.4 | .NET / Node |
| --- | --- | ---: | ---: | ---: |
| 握手连接（200 并发 WebSocket 建连） | connections/s | 1191.6 | 1125.7 | 1.06× |
| 单连接 echo ACK（64B，顺序 2000 次） | ops/s | 3072.2 | 5167.5 | 0.59× |
| 单连接 echo ACK 延迟 | p50 / p95 / p99 (ms) | 0.184 / 0.954 / 2.990 | 0.166 / 0.353 / 1.159 | — |
| 高并发 echo ACK（32 clients，window 32，64B，48000 ops） | ops/s | 24690.0 | 18206.9 | 1.36× |
| 高并发 echo ACK 延迟 | p50 / p95 / p99 (ms) | 37.384 / 72.762 / 112.485 | 46.101 / 108.177 / 163.623 | — |
| 大载荷 echo ACK（16 clients，window 16，4KiB，8000 ops） | ops/s | 8731.2 | 7611.9 | 1.15× |
| 大载荷 echo ACK 延迟 | p50 / p95 / p99 (ms) | 25.870 / 55.422 / 64.537 | 27.977 / 81.313 / 115.644 | — |
| 64KiB 文本 echo（8 clients，window 8，800 ops） | ops/s | 722.5 | 814.8 | 0.89× |
| 64KiB 文本 echo 延迟 | p50 / p95 / p99 (ms) | 17.935 / 267.369 / 285.426 | 22.228 / 248.886 / 296.375 | — |
| 64KiB 二进制 echo（8 clients，window 8，400 ops） | ops/s | 1155.3 | 1033.1 | 1.12× |
| 64KiB 二进制 echo 延迟 | p50 / p95 / p99 (ms) | 6.856 / 165.652 / 245.090 | 11.834 / 201.919 / 322.581 | — |
| 房间广播（64 clients × 200 条 = 12800 次投递） | deliveries/s | 94554.3 | 41288.8 | 2.29× |
| 房间广播总耗时 | ms | 135.4 | 310.0 | — |

## 3. 内存对比

测量口径：每次场景开始前调用 `/bench-memory?reset=true` 重置峰值基线，结束后读取峰值。`RSS Peak` 为服务端进程工作集/RSS 峰值（MB），括号内为相对该场景基线的增量；C# 额外记录 GC 堆峰值与测试窗口内累计分配量（`Allocated`，MB）；Node 额外记录 V8 `heapUsed` 峰值和 `external`（含 ArrayBuffer/Buffer）峰值。RSS 受运行时基线、分配器与 GC 策略影响，不能等同于“业务数据占用”；C# 与 Node 的堆指标语义也不同，仅作量级与趋势参考。

| 场景 | C# RSS Peak (+Delta) MB | Node RSS Peak (+Delta) MB | C# GC Heap Peak / Allocated MB | Node heapUsed Peak / external Peak MB |
| --- | ---: | ---: | ---: | ---: |
| 握手（200 并发） | 119.4 (+7.8) | 140.5 (+1.0) | 32.1 / 8.5 | 33.2 / 3.9 |
| 单连接 echo（2000 次） | 125.0 (+5.8) | 140.8 (+0.2) | 37.9 / 5.8 | 35.4 / 4.0 |
| 32 客户端 64B echo | 141.2 (+15.6) | 143.6 (+2.6) | 52.1 / 103.5 | 42.2 / 4.5 |
| 16 客户端 4KiB echo | 136.7 (+0.0) | 146.3 (+4.7) | 33.1 / 326.0 | 37.2 / 9.5 |
| 8 客户端 64KiB 文本 echo | 130.3 (+14.5) | 156.6 (+21.6) | 31.2 / 505.1 | 50.6 / 20.3 |
| 8 客户端 64KiB 二进制 echo | 119.7 (+0.0) | 186.7 (+44.9) | 26.7 / 104.3 | 28.6 / 53.8 |
| 64 客户端广播 | 113.8 (+0.1) | 143.9 (+0.0) | 27.7 / 16.2 | 32.7 / 3.9 |
| 压力 echo（64 并发，5 秒） | 141.4 (+0.0) | 207.4 (+0.1) | 61.1 / 238.9 | 67.2 / 4.7 |
| 压力广播（128 客户端，500 条） | 151.5 (+32.6) | 207.8 (+0.5) | 70.3 / 103.3 | 58.9 / 4.4 |

### 内存解读

- **进程 RSS 峰值**：本次运行中 .NET 在所有场景的 RSS 峰值都低于 Node（.NET 113.8–151.5 MB；Node 140.5–207.8 MB）。Node 的常驻基线更高（约 140 MB 起），压力场景峰值约 208 MB；.NET 压力场景峰值约 141–152 MB。
- **大载荷分配行为**：Node 在 64KiB 二进制场景中 RSS 增量最大（+44.9 MB），对应 `external/arrayBuffers` 峰值约 53.8 MB（Buffer/ArrayBuffer）；.NET 该场景 RSS 未超过此前高水位，但 GC 累计分配约 104.3 MB（400 ops，约 260 KB/op）。4KiB/64KiB **文本**场景 .NET 的 GC 累计分配更高（326 MB / 505 MB），说明文本路径仍存在明显的字符串/中间对象分配压力；Node 的 V8 heap 峰值相对平稳（28.6–67.2 MB）。
- **压力场景**：持续 5 秒 echo 期间 .NET 累计分配约 239 MB（约 48 MB/s，含大量短生命周期对象），但 RSS 未继续增长；Node 的 heapUsed 峰值约 67 MB、RSS 约 207 MB。128 客户端压力广播下 .NET RSS 增量 +32.6 MB，Node RSS 已达此前高水位（+0.5 MB）。
- **后续优化方向**：继续降低大载荷文本路径的字符串/byte 复制和中间分配（UTF-8 byte-first 解析/发送管线、减少事件上下文/异步状态机分配），可同时改善 .NET 大载荷吞吐与 GC 压力。

## 4. 压力测试对比

压力场景每个运行 3 轮（5 秒持续 echo 使用 50,000 条延迟样本的蓄水池采样；广播场景记录全部 64,000 次投递）：

| 场景 | 指标 | .NET 10 | Node.js 4.8.4 | .NET / Node |
| --- | --- | ---: | ---: | ---: |
| 持续 echo（64 clients，window 16，5s，64B） | ops/s | 21808.0 | 13982.1 | 1.56× |
| 持续 echo 完成操作数 | ops（约 5s） | 109264 | 70134 | — |
| 持续 echo 延迟 | p50 / p95 / p99 (ms) | 41.008 / 83.766 / 157.729 | 63.687 / 163.149 / 192.621 | — |
| 持续 echo 错误数 | errors | 0 | 0 | — |
| 持续 echo RSS 峰值 | MB | 141.4 | 207.4 | — |
| 压力广播（128 clients × 500 条 × 256B） | deliveries/s | 85394.0 | 34344.6 | 2.49× |
| 压力广播总耗时 | ms | 749.5 | 1863.5 | — |
| 压力广播 RSS 峰值 | MB | 151.5 | 207.8 | — |

压力测试结果说明：

- 64 并发、持续 5 秒的 echo 洪峰下，两端均为 **0 errors**；本轮 .NET 吞吐约为 Node 的 1.56×，p50/p95/p99 均低于 Node，RSS 峰值低约 66 MB。
- 128 客户端、64,000 次广播投递下，本轮 .NET 吞吐约为 Node 的 2.49×，总耗时 749.5 ms vs 1863.5 ms；RSS 峰值 151.5 MB vs 207.8 MB。
- 压力测试同样受同机 Node 客户端进程与服务端竞争 CPU 影响；这些数字用于发现性能/内存退化方向，不替代目标部署环境的压测。

## 5. 1.1.0 P0 优化前后对照（C#，较早一轮同机相邻运行）

在加入内存/压力采集前，同一台机器上使用 5 轮中位数对 1.0.1 基线（`d98b098`）与 P0 优化后工作区做了相邻对照（2026-12-21T12:21Z / 12:22Z）：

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

注意：本机负载波动明显，后续加入内存/压力场景后的最终运行中单连接 echo 等绝对数值有所波动；上表反映同一时间窗口内的方向性收益，不是稳定容量承诺。

### P0 热路径优化内容

- **WebSocket 收/发**：复用每连接接收缓冲区、分片使用 `ArrayPool`，移除每条消息的 `MemoryStream` 分配；文本发送使用池化 UTF-8 缓冲区；二进制接收/发送减少额外拷贝。
- **Socket.IO 解析/编码**：入站文本事件/ACK 使用无 JSON DOM 的简单 ASCII 数组快速解析（复杂/转义/Unicode 负载回退完整 `JsonDocument` 校验）；出站直接构建 JSON 字符串，移除 `JsonNode` DOM 与重复解析/序列化往返；响应头用 `string.Create` 直接拼接。
- **发送队列与分发**：无并发积压时走发送快速路径，移除每包闭包/链式任务与多余 async 包装；单监听器事件分发避免快照 `List` 分配；二进制附件减少重复拷贝。
- **基准扩展**：新增 64KiB 文本/二进制 echo 场景、持续 5 秒压力 echo、128 客户端压力广播、服务端内存采样（`/bench-memory`）、`--server <both|csharp|node>` 与 `--trials <n>`。

## 6. 为什么不能把这组数字当作完整结论

1. **客户端是同一个 Node.js 进程且与服务端共享 CPU**。高并发/压力场景下客户端库也可能成为瓶颈，服务端差异会被压缩或放大。
2. **这是单机 loopback microbenchmark**：未覆盖 TLS、HTTP long-polling、Redis classic 适配器、多节点、跨网络 RTT、真实业务 payload、连接抖动、完整 GC/LOH 与 CPU 火焰图；内存峰值来自 50ms 间隔采样，可能遗漏瞬时峰值。
3. **C# 与 Node 的内存指标口径不同**（WorkingSet/GC 堆 vs process.memoryUsage/V8 heap/external/ArrayBuffers）；RSS 包含运行时、分配器和共享库映射。
4. **本机存在其他开发进程**，负载波动明显；不同时间/机器上的结果可能不同。生产环境通常是 Linux 上的 Kestrel/容器和 Node LTS，需在目标环境复测。

## 7. 复现方式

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
2. 启动 C# 最小服务端（随机 loopback 端口），执行预热、常规场景（5 轮）与压力场景（3 轮）；
3. 启动 Node.js 最小服务端（`socket.io-4-8-4`），执行相同预热、常规与压力场景；
4. 每个场景前后通过 `/bench-memory` 采集内存峰值/分配，停止进程并输出汇总及 JSON 结果（默认 `benchmarks/results/benchmark-latest.json`）。

场景参数、每轮原始值、内存采样和压力结果均保存在 JSON 中，便于在不同机器或后续版本上对比。
