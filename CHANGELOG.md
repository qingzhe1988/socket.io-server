# Changelog

本文件记录所有重要变更。

## [1.2.1] - 2026-12-23

### 安全修复

- 为 `ConnectionStateRecoveryOptions` 增加有界保留上限：`MaxRetainedPackets`（默认 10000）、`MaxRetainedBytes`（默认 16 MiB 估算）、`MaxRetainedSessions`（默认 10000），超出时优先驱逐最旧事件/会话，超大单条事件不进入恢复缓存（仍正常投递，该 offset 恢复时安全回退为新会话），避免 `SessionAwareAdapter` 在恢复窗口内被用于内存耗尽。
- 新增边界回归测试（包数/字节数/会话数驱逐与选项校验）。

## [1.2.0] - 2026-12-22

### 新增

- Engine.IO 握手扩展：`EngineIoServer.Use(EngineIoMiddleware)`（按注册顺序、每次新握手单次执行的中间件链，`next(error)` 拒绝 403）与异步 `SocketIoServerOptions.AllowRequestAsync`（在同步校验/`AllowRequest` 之后、Engine.IO 中间件之前运行；异常按 Forbidden 处理）。
- Socket API：`SendAsync` / `WriteAsync` 等价 Node `socket.send` / `socket.write`，发送 `message` 事件并触发出站 catch-all hooks。
- 真实 Node 特性互操作脚本 `tests/interop/features/run-features.mjs` + TestHost `features` 模式，覆盖 WebSocket/polling 压缩、连接状态恢复与 missed event 补发、同步/异步 `AllowRequest`、Engine.IO 中间件拒绝、`socket.SendAsync` 与 `InitialPacket`；已加入 Interop CI。
- 强化 `PublicApiContractTests` 对新选项、委托和 Socket API 的契约断言。

### 文档与测试

- xunit 基线更新为 633 项；README（中/英）、README.nuget、RELEASING、CHANGELOG 与 DocsTests 同步到 `1.2.0`。
- 继续延后 dynamic namespaces、Redis sharded/`ClusterAdapter`、`serveClient`/cookie、EIO3/Socket.IO v2/JSONP 与自定义 Redis parser。

## [1.1.0] - 2026-12-22

### 新增

- 连接状态恢复：`ConnectionStateRecovery`（`MaxDisconnectionDuration`/`SkipMiddlewares`）+ `SessionAwareAdapter`，支持 `pid`/`offset`、socket id/rooms/data 恢复、missed events 补发、过期清理与 `socket.Recovered`；完整 xunit 测试覆盖恢复、补发过滤与过期回退。
- 真实压缩：`HttpCompression` 对 ≥1024 字节 polling 响应按 `Accept-Encoding` 使用 gzip/deflate 并设置 `Content-Encoding`/`Vary`；`PerMessageDeflate` 通过 Kestrel `WebSocketAcceptContext.DangerousEnableCompression` 协商 permessage-deflate；新增 HTTP gzip/deflate 与 WebSocket 压缩测试。
- Engine.IO 选项：`AllowRequest`（仅新握手调用，返回 `EngineIoHandshakeError.Forbidden(...)` 拒绝 403，异常按 Forbidden 处理）、`InitialPacket`（open 后发送自定义 Engine.IO message），覆盖 polling/WebSocket 与宿主路径。
- Socket 常用 API：`socket.use`、`prependAny`/`offAny`/`listenersAny`、`onAnyOutgoing`/`prependAnyOutgoing`/`offAnyOutgoing`/`listenersAnyOutgoing`、socket 级 `to`/`in`/`except`/`local`/`timeout`/`fetchSockets`/`disconnectSockets`、server/namespace/operator `socketsJoinAsync`/`socketsLeaveAsync`、`emitWithAck` 小写别名；socket 级广播默认排除发送者。
- 性能：入站 WebSocket 文本帧使用池化缓冲所有权并在处理后归还；无 `socket.use` 时不再分配事件中间件上下文；`EmitWithAckAsync` 使用 byte-first 池化 UTF-8 帧；新增 HTTP long-polling echo benchmark 场景。
- 新增 `AdvancedFeaturesTests` 及 HostOptions 压缩/`allowRequest` 测试，xunit 基线更新为 631 项。

### 性能

- P0 热路径优化：WebSocket 收/发缓冲复用与分片池化、Socket.IO 文本简单 JSON 快速解析/直接序列化（移除重复 JSON DOM 往返）、发送队列快速路径、事件分发与异步层精简、二进制附件减少重复拷贝。
- byte-first 文本管线：WebSocket 文本帧以 UTF-8 字节传递到 Engine.IO/Socket.IO 解析（复杂/转义/Unicode 负载回退 `JsonDocument.Parse(ReadOnlyMemory<byte>)`，二进制/控制包回退旧路径），简单 EVENT/ACK 直接写入含 Engine.IO 前缀的池化 UTF-8 字节帧发送；移除默认 `PacketReceived` 转发的整帧物化与出站 JSON/header 中间字符串；4KiB/64KiB 文本 echo GC 累计分配下降约 68%–69%，压力 echo -48%，压力广播 -79%（详见 `docs/PERFORMANCE.md`）。新增 byte-first 入站/出站等价性测试（测试基线 622 项）。
- 基准扩展：新增 64KiB 文本/64KiB 二进制 echo、持续 5 秒 64 并发压力 echo、128 客户端压力广播、服务端内存采样（RSS/GC/堆/分配），以及 `--server`/`--trials` 选项；完整吞吐、内存与压力对比见 `docs/PERFORMANCE.md` 与 `benchmarks/results/benchmark-latest.json`。

## [1.0.1] - 2026-12-21

补丁版本，已发布到 NuGet.org：

| 包 | 版本 |
| --- | --- |
| `Qingzhe1988.SocketIoServer` | 1.0.1 |
| `Qingzhe1988.SocketIoServer.AspNetCore` | 1.0.1 |
| `Qingzhe1988.SocketIoServer.Redis` | 1.0.1 |

### 修复

- 修复服务端主动关闭 WebSocket 时取消挂起的接收操作导致 Kestrel 连接重置、close 帧可能丢失的竞态：改用 `WaitAsync` 停止接收循环而不取消底层 WebSocket 接收，并观察被遗留接收任务的异常。

### 变更

- 升级 Redis 适配器依赖 `StackExchange.Redis` 至 `3.6.0`，同步边界检查、文档与测试；升级测试依赖 `Microsoft.NET.Test.Sdk 18.13.0` 与 `xunit.runner.visualstudio 4.0.2`。
- GitHub Actions workflows 升级至 `actions/checkout@v7`、`actions/setup-dotnet@v6`、`actions/setup-node@v7`、`actions/upload-artifact@v7`；新增按 `ci:interop` 标签或手动 `workflow_dispatch` 触发的可选 `Interop CI`。
- 调整 Dependabot：保留 GitHub Actions / NuGet 每周更新与 Vulnerability alerts，关闭 automated security fixes 并移除 npm 条目，避免固定测试依赖产生无用 PR 或失败动态任务；修正 README 中 NuGet 发布流水线的非目标描述。

## [1.0.0] - 2026-12-21

首个正式版本，已发布到 NuGet.org：

| 包 | 版本 |
| --- | --- |
| `Qingzhe1988.SocketIoServer` | 1.0.0 |
| `Qingzhe1988.SocketIoServer.AspNetCore` | 1.0.0 |
| `Qingzhe1988.SocketIoServer.Redis` | 1.0.0 |

### 新增

- 面向 .NET 10 的 Engine.IO v4.1 / Socket.IO v5 服务端核心：WebSocket、HTTP long-polling、polling→WebSocket 升级、握手校验、路径路由、错误响应、CORS、心跳与 `MaxHttpBufferSize` 边界。
- Socket.IO v5 应用层：静态命名空间、异步 middleware、`CONNECT_ERROR`、JSON/二进制事件、双向 ACK、timeout emit、`OnAny`、房间与广播、广播 ACK、`FetchSocketsAsync`、`DisconnectSocketsAsync`、`ServerSideEmit`/`ServerSideEmitWithAck`、运行时 `SetAdapter`。
- `InMemoryAdapter` 与线程安全本地 rooms/sids 视图。
- Redis classic 适配器：与 Node `@socket.io/redis-adapter` 8.1.0/8.3.0 混合集群线兼容（频道、RequestType 0-9、二进制广播、ACK、fetchSockets、server-side emit、`ServerCountAsync`）。
- ASP.NET Core 10 宿主：路径作用域 `UseSocketIo` 中间件、Kestrel 请求体上限对齐、CORS、独立 HTTP/HTTPS 监听器（TLS、rebind、pause/restart）、引擎可观测性。
- 完整测试与验证资产：xunit 测试（620 项）、官方 Engine.IO v4 / Socket.IO v5 协议套件、基于固定版本 Node 客户端的互操作矩阵、tunnel SocketIOStream 二进制+ACK 场景、Playwright Chromium 浏览器/CORS 矩阵、Docker Redis 混合集群矩阵和确定性 fake-clock 边界/回归测试。
- NuGet 打包配置：包元数据、LICENSE（木兰宽松许可证第 2 版）、`README.nuget.md`、XML 文档与 `.snupkg` 符号包；通过 GitHub Actions Trusted Publishing（OIDC）发布。
- 性能对比文档 [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md) 与可复现 benchmark（`.NET 10` vs Node.js `socket.io` 4.8.4）。

### 验证结果

- xunit：620/620 通过
- 官方协议套件：Engine.IO v4 25/25、Socket.IO v5 32/32（57/57）
- Node 客户端互操作矩阵：565/565
- Tunnel SocketIOStream：9/9
- Playwright Chromium：26/26
- Redis 混合集群：8/8 场景、397/397 检查、24/24 矩阵单元
- 从 nuget.org 全新安装三个包并编译：通过（0 warnings / 0 errors）

### 有意偏离与说明

- `ServeClient` 默认 `false`（有意的非 Node 默认值）；`Cookie = true`、`ServeClient = true` 会被拒绝。
- `perMessageDeflate` / `httpCompression` 接受为文档化 no-op（不做线压缩协商）。
- Redis 默认仅支持 notepack parser（含 JSON/msgpack 混合首字节识别）。
- 不实现 WebTransport、EIO3/JSONP/Socket.IO v2、动态命名空间、连接状态恢复、Redis sharded/ClusterAdapter、`serveClient` 静态资源、cookie 行为；不包含本地 C# 项目兼容/互操作。
- 本项目为非官方社区实现，与 Socket.IO 官方项目无关联；NuGet 包 ID 使用 `Qingzhe1988.` 前缀。

### 已知非阻断项

- `tests/SocketIoServer.TestHost --mode registry` 暂无独立 Socket.IO 路由（registry 场景通过 `all` 模式覆盖）。
- 性能基准为单机 microbenchmark，详细局限与结果见 `docs/PERFORMANCE.md`。
