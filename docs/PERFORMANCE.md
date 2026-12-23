# 性能对比说明：.NET 10 实现 vs Node.js socket.io 4.8.4

> 本文档给出当前 `.NET 10` 服务端与 Node.js `socket.io` 4.8.4 在同一台开发机、相同最小场景下的本地 microbenchmark、内存与压力测试结果与解读。**这不是官方 Socket.IO 基准，也不构成吞吐/内存 SLA；绝对数值高度依赖机器、运行时、客户端进程和负载模型。**

## 1. 测试环境

| 项目 | 值 |
| --- | --- |
| 测试时间（UTC） | 2026-12-22T03:57:59Z |
| 机器 | macOS Darwin 22.6.0（x64），Intel Core i5-7267U，4 核 @ 3.10 GHz，16 GB RAM |
| .NET 实现 | .NET SDK 10.0.401，`SocketIoServer.AspNetCore` `UseSocketIo`，Release（`net10.0`），1.1.0 P0 + byte-first 文本管线工作区（基于 `c861564`） |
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
| 握手连接（200 并发 WebSocket 建连） | connections/s | 1062.0 | 608.7 | 1.74× |
| 单连接 echo ACK（64B，顺序 2000 次） | ops/s | 2567.9 | 2759.1 | 0.93× |
| 单连接 echo ACK 延迟 | p50 / p95 / p99 (ms) | 0.206 / 1.222 / 3.723 | 0.188 / 0.721 / 3.526 | — |
| 高并发 echo ACK（32 clients，window 32，64B，48000 ops） | ops/s | 20431.5 | 11511.7 | 1.77× |
| 高并发 echo ACK 延迟 | p50 / p95 / p99 (ms) | 44.829 / 80.550 / 137.641 | 73.703 / 182.781 / 233.678 | — |
| 大载荷 echo ACK（16 clients，window 16，4KiB，8000 ops） | ops/s | 7369.1 | 4187.8 | 1.76× |
| 大载荷 echo ACK 延迟 | p50 / p95 / p99 (ms) | 31.986 / 69.677 / 96.992 | 50.241 / 147.311 / 189.301 | — |
| 64KiB 文本 echo（8 clients，window 8，800 ops） | ops/s | 734.1 | 502.8 | 1.46× |
| 64KiB 文本 echo 延迟 | p50 / p95 / p99 (ms) | 11.917 / 312.246 / 350.812 | 35.773 / 444.716 / 563.940 | — |
| 64KiB 二进制 echo（8 clients，window 8，400 ops） | ops/s | 917.6 | 598.3 | 1.53× |
| 64KiB 二进制 echo 延迟 | p50 / p95 / p99 (ms) | 9.331 / 229.719 / 268.319 | 16.344 / 344.974 / 504.774 | — |
| 房间广播（64 clients × 200 条 = 12800 次投递） | deliveries/s | 94263.7 | 28703.8 | 3.28× |
| 房间广播总耗时 | ms | 135.8 | 445.9 | — |

## 3. 内存对比

测量口径：每次场景开始前调用 `/bench-memory?reset=true` 重置峰值基线，结束后读取峰值。`RSS Peak` 为服务端进程工作集/RSS 峰值（MB），括号内为相对该场景基线的增量；C# 额外记录 GC 堆峰值与测试窗口内累计分配量（`Allocated`，MB）；Node 额外记录 V8 `heapUsed` 峰值和 `external`（含 ArrayBuffer/Buffer）峰值。RSS 受运行时基线、分配器与 GC 策略影响，不能等同于“业务数据占用”；C# 与 Node 的堆指标语义也不同，仅作量级与趋势参考。

| 场景 | C# RSS Peak (+Delta) MB | Node RSS Peak (+Delta) MB | C# GC Heap Peak / Allocated MB | Node heapUsed Peak / external Peak MB |
| --- | ---: | ---: | ---: | ---: |
| 握手（200 并发） | 109.0 (+0.1) | 131.1 (+0.1) | 36.7 / 8.5 | 33.2 / 3.9 |
| 单连接 echo（2000 次） | 110.2 (+0.4) | 131.1 (+0.0) | 31.0 / 4.2 | 35.3 / 4.0 |
| 32 客户端 64B echo | 133.1 (+22.9) | 131.6 (+3.6) | 53.5 / 67.9 | 42.7 / 4.5 |
| 16 客户端 4KiB echo | 127.0 (+0.0) | 133.4 (+3.2) | 44.7 / 104.8 | 38.3 / 8.8 |
| 8 客户端 64KiB 文本 echo | 113.9 (+2.5) | 143.6 (+11.9) | 27.0 / 154.7 | 42.2 / 16.2 |
| 8 客户端 64KiB 二进制 echo | 120.8 (+2.6) | 165.4 (+27.9) | 35.5 / 104.2 | 24.5 / 44.2 |
| 64 客户端广播 | 109.0 (+0.0) | 132.0 (+0.0) | 28.2 / 6.1 | 32.8 / 29.7 |
| 压力 echo（64 并发，5 秒） | 155.5 (+32.3) | 202.0 (+0.1) | 84.0 / 125.3 | 68.3 / 4.6 |
| 压力广播（128 客户端，500 条） | 156.1 (+0.2) | 203.8 (+1.8) | 76.8 / 21.7 | 63.3 / 4.3 |

### 内存解读

- **进程 RSS 峰值**：本次运行中 .NET RSS 峰值约 `109.0–156.1 MB`，Node 约 `131.1–203.8 MB`；除 32 客户端 64B echo 基本持平（.NET 133.1 vs Node 131.6 MB）外，.NET 峰值均更低。Node 压力场景峰值约 202–204 MB，.NET 约 155–156 MB。
- **大载荷分配行为**：byte-first 后 4KiB/64KiB 文本 echo 的 .NET GC 累计分配从 `326.0 MB / 505.1 MB` 降到 `104.8 MB / 154.7 MB`（约 -68% / -69%）；压力 echo 从 `238.9 MB` 降到 `125.3 MB`（约 -48%）；压力广播从 `103.3 MB` 降到 `21.7 MB`（约 -79%）。剩余分配主要来自入站帧复制为自有 `byte[]`、handler API 所需 payload/event 字符串，以及每请求的少量异步/上下文对象。
- **二进制场景**：二进制路径在 P0 已优化，本次 `echoBinary64KiB` 分配约 104.2 MB 基本持平；Node 的 `external/arrayBuffers` 峰值约 44.2 MB。
- **后续优化方向**：可将入站帧缓冲区也纳入池化/所有权传递（当前每条消息复制一次 `byte[]`），并继续减少 ACK/事件异步状态机与上下文分配；更大改动需要评估生命周期/安全问题。

## 4. 压力测试对比

压力场景每个运行 3 轮（5 秒持续 echo 使用 50,000 条延迟样本的蓄水池采样；广播场景记录全部 64,000 次投递）：

| 场景 | 指标 | .NET 10 | Node.js 4.8.4 | .NET / Node |
| --- | --- | ---: | ---: | ---: |
| 持续 echo（64 clients，window 16，5s，64B） | ops/s | 17193.1 | 9921.0 | 1.73× |
| 持续 echo 完成操作数 | ops（约 5s） | 86240 | 50583 | — |
| 持续 echo 延迟 | p50 / p95 / p99 (ms) | 54.582 / 105.094 / 134.246 | 92.981 / 194.408 / 257.201 | — |
| 持续 echo 错误数 | errors | 0 | 0 | — |
| 持续 echo RSS 峰值 | MB | 155.5 | 202.0 | — |
| 压力广播（128 clients × 500 条 × 256B） | deliveries/s | 66779.0 | 28574.6 | 2.34× |
| 压力广播总耗时 | ms | 958.4 | 2239.8 | — |
| 压力广播 RSS 峰值 | MB | 156.1 | 203.8 | — |

压力测试结果说明：

- 64 并发、持续 5 秒的 echo 洪峰下，两端均为 **0 errors**；本轮 .NET 吞吐约为 Node 的 1.73×，p50/p95/p99 均低于 Node，RSS 峰值低约 46 MB。
- 128 客户端、64,000 次广播投递下，本轮 .NET 吞吐约为 Node 2.34×，总耗时 958.4 ms vs 2239.8 ms；RSS 峰值 156.1 MB vs 203.8 MB。
- 压力测试同样受同机 Node 客户端进程与服务端竞争 CPU 影响；这些数字用于发现性能/内存退化方向，不替代目标部署环境的压测。

## 5. 优化前后对照（C#）

### 5.1 byte-first 前后（PR #26 `c861564` → byte-first 工作区，C# 5 轮中位数）

| 场景 | 优化前 GC Allocated MB | byte-first 后 GC Allocated MB | 变化 |
| --- | ---: | ---: | ---: |
| 握手（200 并发） | 8.5 | 8.5 | 0% |
| 单连接 echo | 5.8 | 4.2 | -28% |
| 32 客户端 64B echo | 103.5 | 67.9 | -34% |
| 16 客户端 4KiB echo | 326.0 | 104.8 | -68% |
| 8 客户端 64KiB 文本 echo | 505.1 | 154.7 | -69% |
| 8 客户端 64KiB 二进制 echo | 104.3 | 104.2 | ≈0% |
| 64 客户端广播 | 16.2 | 6.1 | -62% |
| 压力 echo（64 并发 5s） | 238.9 | 125.3 | -48% |
| 压力广播（128 客户端） | 103.3 | 21.7 | -79% |

byte-first 实现要点：

- **入站**：`AspNetCoreEngineIoWebSocket` 以 UTF-8 字节（而非整帧字符串）传递文本帧；`EngineIoConnection` 增加 UTF-8 消息快速通道与轻量 `PacketTypeObserved`，仅当外部订阅 `EngineIoServer.PacketReceived`/`connection.Packet` 时才物化完整 `EngineIoPacket`；`SocketIoParser` 直接从 UTF-8 字节解析 EVENT/ACK（简单 ASCII 数组快路径，复杂/转义/Unicode 走 `JsonDocument.Parse(ReadOnlyMemory<byte>)`，二进制/控制包回退旧路径）。
- **出站**：新增 `SocketIoUtf8Encoder`，将简单 EVENT/ACK 直接写入含 Engine.IO `'4'` 前缀的池化字节帧；`EngineIoConnection.SendRawTextFrameAsync` → `WebSocketTransport` → `AspNetCoreEngineIoWebSocket` 直接发送字节，移除 JSON 字符串、Socket.IO header 字符串、`EngineIoPacket.Encode()` 字符串及再次 UTF-8 编码。
- **基准运行说明**：本次 byte-first 运行与 PR #26 不是同一时间点，主机负载更高（Node 同轮绝对值也明显下降）；绝对吞吐仅供同轮对比参考，内存分配下降更能反映 byte-first 收益。

### 5.2 较早一轮 P0 优化前后（1.0.1 `d98b098` → P0 工作区，2026-12-21T12:21Z/12:22Z）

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

P0 内容：WebSocket 收/发缓冲复用与分片池化、简单 JSON 快速解析/直接序列化、发送队列快速路径、事件分发/异步层精简、二进制附件减少重复拷贝；基准扩展：64KiB 文本/二进制 echo、压力 echo/广播、`/bench-memory` 内存采样、`--server`/`--trials`。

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

## 6. 1.1.0 说明与新增基准场景

- 1.1.0 新增真实 `HttpCompression`（polling gzip/deflate，≥1024 字节阈值）与 `PerMessageDeflate`（Kestrel permessage-deflate）选项；上面的性能数字为关闭压缩时的协议/管线基线，避免压缩 CPU 成本混入协议对比。
- benchmark harness 新增 `pollingEcho` 场景（HTTP long-polling、禁用 upgrade、1 客户端 500 次顺序 echo ACK 往返），C# 与 Node 服务端均会运行；使用 `node benchmarks/run-benchmarks.mjs` 可生成包含该场景的新 `benchmark-latest.json`。
- 1.2.0 加入真实 Node 特性互操作（`tests/interop/features/run-features.mjs`），并保留 `pollingEcho` 基准场景；发布前可运行完整 `node benchmarks/run-benchmarks.mjs --trials N` 刷新对比结果。
- 1.1.0 热路径进一步减少入站文本帧复制（池化缓冲所有权并在处理完成后归还）、无 `socket.use` 时跳过中间件上下文分配，并让 `EmitWithAckAsync` 使用 byte-first 池化 UTF-8 帧。TLS 与 Redis 跨节点基准需要独立证书/容器环境，未混入默认单机 loopback 基准。
