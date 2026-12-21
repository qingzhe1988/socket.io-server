# socket.io-server · .NET 10 全量移植设计文档

> 项目：`socket.io-server`（C# / .NET 10 服务端库）
> 参考实现：Node.js `socket.io` 4.8.4 / `engine.io` 6.6.13 / Socket.IO protocol v5 / Engine.IO protocol v4.1
> 版本：v1.0（2026-12-17） 状态：已交付（v1.0.1，2026-12-21；NuGet 发布、GitHub Release、CI 与 Gitee 自动镜像已上线）
> 评审：高准确度双评审（Momus + 独立 Oracle）3 轮，最终均 `OKAY`
> 对应已评审工作计划：`.omo/plans/socketio-full-port.md`（SHA-256 `f0d2f1765f610344b11182b1781e1b4b1c381d0c69b5777455f43ea757d45d3f`）
> 交付信息：NuGet `Qingzhe1988.SocketIoServer*` `1.0.1`（首个正式版本 `1.0.0`）；GitHub Release `v1.0.1`（首个 Release `v1.0.0`）；发布流程见 `docs/RELEASING.md`，变更记录见 `CHANGELOG.md`，性能对比见 `docs/PERFORMANCE.md`
> 目标框架：`net10.0`；核心库零第三方 NuGet 依赖；Redis 适配器独立引入 `StackExchange.Redis 3.6.0`

---

## 1. 背景与目标

### 1.1 背景

当前仓库最初由内部 registry 重构项目整理而来，只包含 Engine.IO v4 / Socket.IO v5 的早期协议原语快照（`EngineIoConnection`、`SocketIoPacket`、`MsgPack`、指标等），`SocketIoServer` 仅剩 TODO 桩，缺传输层、应用层、Adapter/Redis、ASP.NET Core 宿主与测试。

本地实际在用 Socket.IO 的 **Node.js** 服务端项目包括：

- SDTU 路由服务（状态接收：`/SDTU` legacy + `/socket.io` + `/sdtus` namespace、middleware/auth/address、JSON 事件）
- `lakutata-component-tunnel`（含挂载其 TunnelServer 的设备服务：WebSocket-only `/socket-tunnel`、`socket.join`、`in(room).fetchSockets`、`socket.data`/RemoteSocket、服务端 emit/disconnect、二进制流 `$stream-write` + 双向 ACK、可选 Redis classic HA）
- gateway-device 服务（rooms、`to().except().timeout().emit(ack)` 广播 ack、`serverSideEmit(+Ack)`、fetchSockets、disconnectSockets、onAny、Redis classic adapter）
- gateway-api 服务（`server.use` 异步 middleware、handshake auth/headers/address、`socket.data`、rooms 订阅、`disconnecting`/`disconnect`、`local.emit/local.to`、`adapter.rooms`/`serverCount`、Redis classic adapter `publishOnSpecificResponseChannel:true`、CORS credentials）
- `lakutata-module-service`（Node 原版注册中心：handshake headers `sai/san/sau` 鉴权、rooms、`serverSideEmit`、`to(socket).timeout().emit(ack)`、`to(room).fetchSockets`、Redis adapter）
- report 服务、`lakutata-component-code-runner`（RPC 式 `invoke` 事件 + ack 回调对象）
- SDTU terminal hub 服务（`attach(httpServer,{path})`、middleware、`timeout().emit` ack、`onAny`、conn packet 事件）
- `electric-monitor`（middleware、事件 ack 回调、CORS、`timeout().emit` 等）

另有浏览器/设备客户端（admin UI、reusable components、SDTU 客户端等）通过 `socket.io-client` 连接上述服务端。

**明确排除项**：本地 C# 项目（未启用的 registry/SDTU 重构项目与 `scoket.io-client`）尚未正式启用，不作为兼容/互操作/迁移目标，也不做 C# 客户端互操作测试。

### 1.2 目标

提供一个可复用的 .NET 10 Socket.IO 服务端库及宿主适配，使上述全部 Node.js 项目及其现有浏览器/设备/终端/tunnel 客户端可**零客户端改动**接入，同时支持与现有 Node `@socket.io/redis-adapter` 8.x 节点组成混合 HA 集群。

非目标（明确裁剪，见 §3.2）：WebTransport、EIO3/JSONP/Socket.IO v2、动态 namespace、连接状态恢复、Redis sharded/ClusterAdapter、`serveClient` 静态资源、cookie 行为等不使用的全量特性。

---

## 2. 受影响用户与理想状态

| 编号 | 理想状态 | 原因 |
|---|---|---|
| IS-1 | 官方 Socket.IO v4.x 客户端（Node/浏览器，4.4.1–4.8.3，加 4.8.4 参考）经 WebSocket、HTTP long-polling、polling→WebSocket upgrade 连接；路径/传输/限制可配置，握手/心跳/polling/升级/错误/关闭行为与 Node 对齐。 | 所有本地 Node 项目的协议基线。 |
| IS-2 | Socket.IO v5 本地使用语义完整：静态 namespace（`/`、`/sdtus`）、async middleware + CONNECT_ERROR、handshake auth/headers/query/address/issued、JSON+二进制 EVENT/ACK（多附件 placeholder 与限制）、双向 ACK、单 socket timeout emit、广播 ack、`onAny`、`listeners`/`removeAllListeners`、disconnect/disconnecting 原因、保留事件拒绝、未知事件忽略、`socket.id`/`data`/`rooms`/`conn`/`connected`。 | router/tunnel/gateway/registry/report/code-runner/terminal/electric 均依赖这些行为。 |
| IS-3 | rooms/broadcast/server API：join/leave、自动 id room、Server/Namespace/BroadcastOperator 的 `to`/`in`/`except`/`local`/`timeout`、emit 布尔返回、广播 ack 聚合/部分/超时清理、`fetchSockets`（本地 Socket/RemoteSocket 字段/disconnect/timeout）、`server.sockets.sockets` 与 `socket.rooms` 安全迭代、本地 `adapter.rooms`/`sids` 视图与 `serverCount()`、`serverSideEmit`/`serverSideEmitWithAck` + `server.on` 处理器、`disconnectSockets`、运行时 `server.adapter(...)`、生命周期。 | gateway-device/gateway-api/registry/tunnel 的房间路由、集群协调与远端 socket 数据依赖。 |
| IS-4 | Redis classic HA 与现有 `@socket.io/redis-adapter` 8.1.0/8.3.0 混合集群线兼容：自定义 key、requestsTimeout、`publishOnSpecificResponseChannel` 两模式（含 Node type6 固定在共享 responseChannel 的差异）、频道/订阅（含 ioredis `keyPrefix` 行为）、uid、PUBSUB NUMSUB serverCount、JSON/msgpack 混用、二进制广播、RequestType 0–9、远端 fetch/disconnect/房间操作/serverSideEmit(+Ack)/broadcast-with-ack 客户端计数与逐客户端 ack、超时清理、重连/关闭。 | tunnel/gateway-device/gateway-api/registry 使用 classic Redis adapter 组 HA 集群。 |
| IS-5 | ASP.NET Core 10 宿主：按 path 挂载 polling + WebSocket upgrade 中间件且不干扰其他 HTTP 路由/升级；同一管道支持多个 Socket.IO 服务/路径；独立 HTTP/HTTPS listener（TLS 证书）；启动/停止/重绑/暂停/重启/绑定错误/端口 0；Kestrel 请求体上限与 `maxHttpBufferSize` 对齐；CORS 与 Node 对齐；引擎 `clientsCount`/`connection_error`/连接观测；优雅停机。 | router 需要共享 CGI server + 独立 HTTP/HTTPS listener；tunnel 需要共享 HTTP/upgrade 透传；gateway 服务挂到既有 HTTP server。 |
| IS-6 | 真实浏览器客户端（`withCredentials:true`）经 WS-first 与 polling/upgrade 可用；CORS preflight/响应头在 `origin:false`、`origin:'*'`+credentials、origin 数组配置下与 Node 对齐；文档说明 polling 集群 sticky-session 要求。 | 本地 React 管理/控制台 UI 通过 socket.io-client 带凭证连接 `/socket`。 |
| IS-7 | 工程质量：惯用 .NET 10 API/选项默认值对齐 Node 已用项；核心零第三方依赖；AspNetCore/Redis 隔离项目；注入 `TimeProvider` 的确定性 fake-clock 测试；修复当前快照缺陷（二进制顺序/重组、空 ack、心跳、close 帧、字节边界、disconnect 原因）；通过官方 Socket.IO v5（32 测试）/Engine.IO v4（25 测试）协议套件与 Node/浏览器/Redis 互操作；更新 `README.md`/`README.en.md`；排除本地 C# 项目。 | 可维护、可验证、无无关 C# 重构包袱。 |

---

## 3. 范围

### 3.1 Must have（必须实现）

**Engine.IO v4.1（EIO=4）**

- 传输：WebSocket（文本 + 二进制 WS 帧）、HTTP long-polling（GET/POST；`\x1e` 负载分隔；base64 `b` 二进制；重叠/非法/400/413 响应；POST 200 `ok`；Content-Type）、polling→WebSocket upgrade（`upgrades`、`2probe`/`3probe`/`6` noop/`5` upgrade、upgradeTimeout、allowUpgrades、重复/已升级 sid 拒绝、旧传输清理）。
- 选项：`path`（`/`、`/SDTU`、`/socket.io`、`/socket-tunnel`、`/socket` 及自定义；默认 trailing-slash 行为）、`transports`（polling/websocket 列表）、`maxHttpBufferSize`（`long?`，`null` 表示 Infinity/无上限；支持 256KiB、1e8、104857600 配置）、`pingInterval`/`pingTimeout`（可配置，默认 25000/20000）、`connectTimeout`、`upgradeTimeout`、`allowUpgrades`、`httpRequestBodyTimeout`（默认 30000）、`maxBufferedChunks`（默认 10000）、`perMessageDeflate`/`httpCompression`（接受选项；按默认 no-op，不做线压缩）、`cookie:false`、`serveClient:false`（接受并拒绝 true）、`cors`（disabled/Origin string/string[]/false、Methods、AllowedHeaders、Credentials）、`adapter`/`Server.SetAdapter(...)`。
- 心跳精确语义（server ping、pong/超时、任何包刷新、关闭原因 `"ping timeout"`、长间隔配置）；open 握手负载 `{sid,upgrades,pingInterval,pingTimeout,maxPayload}`；`socket.conn` 暴露 `remoteAddress` 与 Engine.IO `packet` 事件；`Engine.ClientsCount`、`connection_error` 事件/日志；错误码 0–5、路径归一化与 query 校验。
- 明确不做：EIO3/parser-v3/JSONP、WebTransport、allowRequest/engine middleware、initialPacket、destroyUpgrade、wsEngine 选择、自定义 parser、connection state recovery。

**Socket.IO v5 协议与应用层**

- 编解码：CONNECT(0)/DISCONNECT(1)/EVENT(2)/ACK(3)/CONNECT_ERROR(4)/BINARY_EVENT(5)/BINARY_ACK(6)；namespace 前缀、ack id、placeholder 二进制重组/解构（嵌套数组/对象、多附件、限制、Buffer/byte[]/ArrayBuffer 转换）、payload 校验与 parse error 关闭；修复当前快照“ack id 在附件前”错误与 `3<id>[]` 空 ack 未 resolve 缺陷。
- 静态 namespace：默认 `/` + `Of(name)`（如 `/sdtus`）、`server.of('/')` 用于 adapter 访问；不做正则/函数动态 namespace。
- 中间件：`server.use`（仅根 namespace）与 `namespace.use` 异步中间件 `(socket,next)`；`next()`/`next(null)`/`next(error)`/抛异常/拒绝统一归一化；v5 CONNECT_ERROR `{message,data}`。
- 握手：`auth`（CONNECT JSON，任意嵌套）、`headers`（全 HTTP 头，含 `x-forwarded-for`、`remote-addr`、`sdtu-*`、`sai/san/sau`）、`query`（全 query 参数）、`address`、`issued`（unix ms）、`url`、`secure`、`xdomain`；polling/WS upgrade 期间稳定。
- Socket API/语义：`id`、`connected`、`data`（可变可替换 `JsonObject`）、`rooms`（自动含 id）、`handshake`、`conn`、`on/once/off`、`listeners(event)`/`ListenerCount(event)`（等价 Node `socket.listeners(event).length`）、`removeAllListeners()`、`onAny`（接收 event + args + 可选 ack 回调）；`connection`/`connect`、`disconnecting(reason)`（rooms 仍保留）、`disconnect(reason)`（rooms 已清理）、`error`；Node 断开原因字符串（client namespace disconnect/server namespace disconnect/transport close/transport error/ping timeout/forced close/forced server close/server shutting down）；保留事件名禁止 emit；未知事件忽略不关闭。
- 事件/ACK：入站 EVENT/BINARY_EVENT 参数（JSON + 二进制附件）传入处理器与 ack 响应器（仅调用一次，空 ack 正确发 ACK）；`EmitAsync`/`EmitWithAckAsync`（批准的唯一 C# 异步 timeout/ack API，结果/错误形状由 Todo 1 探针 fixture 固定；禁止 Node 风格小写 `emitWithAck` 别名）；`serverSideEmit`/`serverSideEmitWithAck`（JSON-only、排除自身、超时/清理、`server.on` 兼容别名 + `OnServerSideEvent`）；multi-arg/顺序/异步 handler 可后调用 ack；handler 异常行为按 fixture 固定。
- rooms/broadcast：`socket.join/leave`、`server/namespace/broadcast-operator` 的 `to/in/except/local/timeout`、emit 布尔返回、广播 ack 聚合/部分响应/零接收者/超时清理（4.8.4 语义）、`fetchSockets`（本地 Socket/RemoteSocket + timeout + disconnect(close)）、`disconnectSockets(close)`、`server.sockets.sockets` 安全迭代、广播 flags 透传；**不做公开 socket 级 `to/in/except/broadcast/local/timeout/volatile/compress`**（仅内部实现）；不做 `socket.use`/`onAnyOutgoing`/`prependAny`/`listenersAny`/已弃用 `allSockets`、公开 `socketsJoin/Leave`（adapter `AddSockets/DelSockets` 仅保留给 Redis REMOTE_JOIN/LEAVE 兼容）。
- `server.adapter(...)` 运行时设置；`Server.CloseAsync` 关闭所有 socket（原因 `"server shutting down"`）+ adapter 关闭 + engine 关闭；已附加宿主模式下 `CloseAsync` 仅解除/关闭 Socket.IO，不停止宿主管道；独立 listener 停止自身。

**Adapter + Redis Classic**

- `IAdapter` 契约（单一所有者 Todo 4，文件 `Adapters/IAdapter.cs`）：`AddAll`、`Del`、`DelAll`、`Broadcast`、`BroadcastWithAck`、`Sockets`、`SocketRooms`、`FetchSockets`、`AddSockets`、`DelSockets`、`DisconnectSockets`、`ServerSideEmit`、`ServerCountAsync`、`AllRooms`；本地 `Rooms`/`Sids` 线程安全只读视图/快照（不合并远端房间）。
- `InMemoryAdapter`：rooms/sids 映射、房间增删/清理、本地广播/broadcast ack、fetch/join/leave、disconnect、基础 serverSideEmit 行为（按 fixture）、`ServerCountAsync()=1`。
- `RedisClassicAdapterFactory.Create(IConnectionMultiplexer pubClient, IConnectionMultiplexer subClient, RedisClassicAdapterOptions? options=null)`；选项 `Key`（默认 `"socket.io"`）、`RequestsTimeout`（默认 5000）、`PublishOnSpecificResponseChannel`（默认 false）、`TimeProvider`（默认 `TimeProvider.System`）；默认 notepack parser（无公开自定义 parser）。
- 与 `@socket.io/redis-adapter` 8.1.0/8.3.0 线兼容：频道 `${key}#${nsp}#`（单 room 追加 `${room}#`）PSUBSCRIBE `${key}#${nsp}#*`、request `${key}-request#${nsp}#`、response `${key}-response#${nsp}#`、specific response `${key}-response#${nsp}#${uid}#`；uid 6 字符；PUBSUB NUMSUB serverCount；JSON/msgpack 混合（首字节 `0x7b` 判定）；RequestType 0–9（SOCKETS=0、ALL_ROOMS=1、REMOTE_JOIN=2、REMOTE_LEAVE=3、REMOTE_DISCONNECT=4、REMOTE_FETCH=5、SERVER_SIDE_EMIT=6、BROADCAST=7、BROADCAST_CLIENT_COUNT=8、BROADCAST_ACK=9）；广播 payload `[uid,packet,rawOpts]`（notepack）；fetchSockets 响应脱敏 handshake、带 data/rooms；广播 ack 客户端计数 + 逐客户端 ack；type6 ack 响应固定在共享 responseChannel（按 Node 实际行为），其余类型遵循 `PublishOnSpecificResponseChannel`，订阅两 response 频道接收；超时/ack 清理用注入 TimeProvider；重连/关闭清理。
- 复用并扩展现有 `MsgPack/*`（notepack.io v3.0.1 字节兼容）与 DTO；由 Todo 1 产出 `notepack-redis-wire.json` 字节 fixture 校验。
- 不做：Redis sharded adapter/SSUBSCRIBE/SPUBLISH、ClusterAdapter/ClusterAdapterWithHeartbeat、SessionAware/recovery。

**ASP.NET Core 10 宿主**

- `app.UseSocketIo(SocketIoServer server[, string? pathOverride])`：把 HttpContext 请求/响应映射到核心 `EngineIoHttpRequest/Response` 与 `IEngineIoWebSocket`，仅处理匹配 path 的 polling GET/POST 与 WebSocket upgrade，其余请求/升级原样透传（tunnel 代理/升级、router CGI/health/metrics 等）；支持一管道内多 Socket.IO server/路径；Kestrel 每请求 `IHttpMaxRequestBodySizeFeature` 上限与 `maxHttpBufferSize` 对齐（100MB/无上限），不匹配路径不受影响；`UseWebSockets` 前提/错误清晰。
- `SocketIoStandaloneHost.StartAsync(SocketIoServer, SocketIoStandaloneHostOptions, CancellationToken)`：host/address/port/path 可配、port 0 回传 `BoundAddress`、HTTP/HTTPS（证书文件/key 或 `X509Certificate2`）、Start/Stop/Rebind/Pause/Restart/绑定错误/端口释放、clientsCount/connection_error；不杀死宿主其他监听。
- CORS：消费核心（Todo 8）的 preflight/响应头逻辑，不做宿主重复实现；`origin:false` 无 CORS 头、`origin:'*'`+credentials、origin 数组/字符串与 Node `cors` 包字节/头一致；非目标路径不设 CORS；WebSocket 不强制 CORS。
- `perMessageDeflate`/`httpCompression` 接受为文档化 no-op；`cookie`/`serveClient` 接受 false 为 no-op，true 拒绝并给清晰校验错误；`ServeClient` 默认 false 是相对 Node 默认 true 的有意偏离，写入 README。
- 引擎可观测：`Engine.ClientsCount`、`connection_error` 事件/日志、`socket.conn.remoteAddress`/`packet` 事件、连接生命周期事件；默认不记录 auth/headers/secret。
- 宿主错误/异常不吞；不要求外部 TLS 库。

**约束与默认值**

- 平台/依赖：`net10.0` 跨平台（Linux Kestrel 生产、macOS/Windows 开发），无 OS 特定 API/原生二进制；核心 BCL-only 零第三方 NuGet；AspNetCore 仅 `FrameworkReference Microsoft.AspNetCore.App`；Redis 隔离项目 `StackExchange.Redis 3.6.0`；测试允许免费 OSS（xunit 2.9.3、Microsoft.NET.Test.Sdk 18.13.0、xunit.runner.visualstudio 4.0.2；Node harness 固定版本；Playwright 1.54.1；Docker Redis `redis:7.4-alpine`）；无付费/云依赖。
- 安全/合规：无内置鉴权/cookie，鉴权由 middleware 实现；默认不记录 auth/headers/secret；Redis 假定受信本地/密码网络、无 TLS 假设；TLS 证书来自配置；显式 CORS；文档提示多节点 polling 需 sticky sessions；仓库无硬编码 secret。
- 规模/性能：正确性优先，无吞吐 SLA；有界队列与 pending-ack map 清理；支持 1e8/104857600/Infinity 配置边界；adapter 视图/广播并发冒烟测试；无忙等。
- 兼容/发布：Node Socket.IO 4.4.1–4.8.3 客户端 + 4.8.4 参考；Engine.IO 6.6.13 参考；Redis adapter 8.1.0/8.3.0 peer；本地 C# 项目排除；保留 `SocketIo.Protocol.*` 命名空间习惯；更新 README.md + README.en.md；NuGet 打包/发布与版本策略见 `docs/RELEASING.md`、`CHANGELOG.md` 与 `src/Directory.Build.props`。
- 公开 API 契约（决定完成版摘要）：
  - 项目/命名空间：核心 `src/SocketIoServer`（`SocketIo.Protocol.{EngineIo,SocketIo,Adapters,MsgPack,Metrics,Abstractions,Options,Diagnostics}`）；宿主 `src/SocketIoServer.AspNetCore`（`SocketIo.Protocol.AspNetCore`）；Redis `src/SocketIoServer.Redis`（`SocketIo.Protocol.Redis`）。
  - `SocketIoServerOptions`：`Path="/socket.io/"`、`AddTrailingSlash=true`、`Transports: IReadOnlyList<string>` 默认 `["polling","websocket"]`、`AllowUpgrades=true`、`MaxHttpBufferSize: long?` 默认 `1_000_000`（`null`=Infinity/unbounded）、`PingInterval=25000`、`PingTimeout=20000`、`UpgradeTimeout=10000`、`ConnectTimeout=45000`、`HttpCompression=true`、`PerMessageDeflate=false`、`Cookie=false`、`ServeClient=false`、`Cors: SocketIoCorsOptions?` 默认 disabled、`AdapterFactory: Func<SocketIoNamespace,IAdapter>?=null`、`HttpRequestBodyTimeout=30000`、`MaxBufferedChunks=10000`、`TimeProvider=TimeProvider.System`、`Diagnostics: ISocketIoDiagnostics` 默认 no-op。
  - 值模型：JSON 用 `System.Text.Json.Nodes.JsonNode`（`JsonValue`/`JsonObject`/`JsonArray`），二进制附件 `byte[]`，事件/ack 参数 `object?[]`；`SocketIoSocket.Data` 为可变可替换 `JsonObject`；`Handshake` 含 `Auth/Headers/Query/Address/Issued/Url/Secure/Xdomain`；`SocketIoEventContext { EventName, Args, Ack? }`、`ServerSideEventContext { EventName, Args, Ack }`；ack 回调 `Func<object?[], Task>` 单次调用。
  - `SocketIoServer`：`Of(string)`、`Sockets`、`Use(middleware)`、`On(string, ServerSideEventHandler)` 兼容别名 + `OnServerSideEvent(string, handler)`、`ServerSideEmitAsync`、`ServerSideEmitWithAckAsync`、`To/In/Except/Local/Timeout`、`FetchSocketsAsync`、`DisconnectSocketsAsync`、`SetAdapter(Func<SocketIoNamespace,IAdapter>)`、`Engine`、`TimeProvider`、`CloseAsync`。
  - `SocketIoNamespace`：`Name`、`Use`、`OnConnection`、`To/In/Except/Local/Timeout`、`Sockets`、`Adapter`、`FetchSocketsAsync`、`DisconnectSocketsAsync`。
  - `SocketIoSocket`：`Id`、`Handshake`、`Data`、`Rooms`、`Connected`、`Conn`、`On/Once/Off/RemoveAllListeners/Listeners(string)/ListenerCount(string)`、`OnAny`、`EmitAsync`、`EmitWithAckAsync`（批准的 C# 异步 timeout/ack API）、`JoinAsync`、`LeaveAsync`、`DisconnectAsync(bool close)`。
  - `BroadcastOperator`：`To/In/Except/Local/Timeout`、`EmitAsync`（返回 bool）、`EmitWithAckAsync`（超时/响应）、`FetchSocketsAsync`、`DisconnectSocketsAsync`。
  - 宿主：`app.UseSocketIo(SocketIoServer server[, string? pathOverride])`；`SocketIoStandaloneHost.StartAsync(SocketIoServer, SocketIoStandaloneHostOptions, CancellationToken)`，`BoundAddress`/`StopAsync`/TLS 配置/host-port-path 覆盖。
  - Redis：`RedisClassicAdapterFactory.Create(pubClient, subClient, options)` 返回 `Func<SocketIoNamespace,IAdapter>`；`RedisClassicAdapterOptions { Key, RequestsTimeout, PublishOnSpecificResponseChannel, TimeProvider }`；默认 notepack only。

### 3.2 Must NOT have（明确不做）

- WebTransport（EIO4.1 帧/会话钩子/HTTP3）、EIO3/`allowEIO3`/parser-v3/JSONP/Socket.IO v2 及 EIO v3 协议套件。
- 动态 namespace（正则/函数 ParentNamespace）、`cleanupEmptyChildNamespaces`、连接状态恢复/SessionAwareAdapter、`pid`/`offset`/回放、Redis sharded adapter/SSUBSCRIBE/SPUBLISH、ClusterAdapter/ClusterAdapterWithHeartbeat。
- `serveClient` 静态资源、cookie 行为（接受 false；true 拒绝）；压缩实现（`perMessageDeflate`/`httpCompression` 接受为 no-op）。
- 公开 socket 级 `to/in/except/local/timeout/broadcast/volatile/compress`、`socket.send/write`、`socket.use`、`onAnyOutgoing`/`prependAny`/`listenersAny`、已弃用 `allSockets`、公开 `socketsJoin/socketsLeave`（adapter `AddSockets`/`DelSockets` 仅为 Redis 对端兼容保留）；Node 风格小写 `emitWithAck` 别名（批准 `EmitWithAckAsync`）；自定义 Redis parser；强类型泛型事件映射层；房间元数据事件；registry 专用 metrics/DI/options-binding 框架。
- 本地 C# 项目（未启用的 registry/SDTU 重构项目与 `scoket.io-client`）的兼容/互操作/迁移、C# 客户端 SDK、registry 业务代码迁移。
- SignalR、uWebSockets `attachApp`、Node cluster IPC、OS 特定 API、付费/云服务、NuGet 发布、与目标无关的本地 Node 项目改动。

---

## 4. 总体架构

### 4.1 解决方案结构

```
SocketIoServer.slnx
├── src/
│   ├── SocketIoServer/                    # 核心：net10.0，零 PackageReference
│   │   ├── EngineIo/                     # EIO v4：帧/负载编解码、握手校验、polling/WS 传输、升级、连接状态/心跳、server/session
│   │   ├── SocketIo/                     # SIO v5：packet 编解码、二进制重组、client bridge、namespace/socket/middleware、events/acks、broadcast、serverSideEmit、server
│   │   ├── Adapters/                     # IAdapter（Todo 4 所有）、InMemoryAdapter、本地 rooms/sids 视图
│   │   ├── MsgPack/                      # notepack.io v3.0.1 兼容编解码与 Redis DTO（保留并扩展）
│   │   ├── Options/                      # SocketIoServerOptions / 校验 / 默认值
│   │   ├── Abstractions/                 # 协议值模型、HTTP/WS 抽象、事件/ACK 上下文、时间/诊断接口
│   │   ├── Diagnostics/                  # ISocketIoDiagnostics 等
│   │   └── Metrics/                      # 既有 RegistryMetrics（作为 legacy 保留，新链路不静态耦合）
│   ├── SocketIoServer.AspNetCore/        # 宿主：FrameworkReference Microsoft.AspNetCore.App
│   │   ├── UseSocketIo 中间件            # HTTP polling + WS upgrade 路径隔离、Kestrel body 限制
│   │   ├── StandaloneHost*               # 独立 HTTP/HTTPS listener、TLS、生命周期/重绑
│   │   └── HostOptionsObservability*     # 选项接入、引擎事件、日志/观测、消费核心 CORS
│   └── SocketIoServer.Redis/             # classic Redis adapter：StackExchange.Redis 3.6.0 隔离
│       ├── RedisClassicAdapter*          # options/channels/subscriptions/uid/serverCount/close
│       └── RedisRequestHandlers*         # RequestType 0-9、广播/fetch/serverSideEmit/ack
├── tests/
│   ├── SocketIoServer.Tests/             # xunit 2.9.3：单元/集成/边缘/并发/fake-clock
│   ├── SocketIoServer.TestHost/          # 可配置场景宿主（router/tunnel/gateway/registry/RPC/terminal/electric + 协议套件模式 + Redis 模式）
│   └── interop/                          # Node harness：pinned clients/servers/redis-adapter、官方协议套件、tunnel 流、Playwright、Docker Redis
└── docs/
    └── DESIGN.md                         # 本设计文档
```

权限边界：核心库零第三方依赖；AspNetCore 项目只引共享框架；Redis 项目只引 `StackExchange.Redis`；测试项目可有测试依赖；不引用本地 C# 兄弟项目。

### 4.2 分层与数据流

```
浏览器/设备/终端/Node 客户端
   │ HTTP polling / WebSocket (TLS)
   ▼
ASP.NET Core Host (UseSocketIo / SocketIoStandaloneHost)
   │ EngineIoHttpRequest/Response, IEngineIoWebSocket
   ▼
EngineIoServer ── session registry / transport / upgrade / heartbeat / clientsCount
   │ Engine.IO Message packet + binary frames
   ▼
SocketIoClient bridge (per Engine.IO connection)
   │ Socket.IO Decoder/Encoder (binary reconstruct)
   ▼
SocketIoNamespace (static) ── middleware chain → SocketIoSocket
   │ events / acks / rooms / broadcast operators
   ▼
IAdapter (InMemoryAdapter | RedisClassicAdapter)
   │ Redis Pub/Sub channels / request-response
   ▼
Node/C# mixed Redis cluster peers (@socket.io/redis-adapter 8.1.0/8.3.0)
```

关键分层：
- **EngineIo** 负责连接、帧、传输、心跳、升级与路径/query/CORS 头部计算；不依赖 Socket.IO。
- **SocketIo** 负责 Socket.IO 协议与会话/事件/房间语义，通过 `IAdapter` 实现广播与远端操作。
- **AspNetCore** 负责协议栈与 HTTP/WebSocket 宿主之间适配，仅做路径匹配与请求透传，保留非目标路由/升级。
- **Redis** 实现 `IAdapter`，按 classic Redis adapter 线协议与 Node peers 通信。
- **TestHost** 提供消费者场景、官方协议套件模式与 Redis 模式供跨语言互操作验证。

### 4.3 复用与修正现有资产

- 保留 `MsgPack/*` notepack 兼容编解码与 DTO，Todo 26 扩展请求/响应/ack/fetch/broadcastWithAck 等形状。
- 修复当前快照缺陷：`SocketIoPacket` 二进制附件计数顺序错误、`3<id>[]` 空 ack 未 resolve、`EngineIoConnection` 心跳永不超时/close 帧死代码/持久化 60s 重置 bug、`EngineIoPacket` 1 字节 max 字节偏差、无 polling/upgrade、无二进制帧等。
- `Metrics/RegistryMetrics.cs` 保留为 legacy，不在新 EngineIo/SocketIo 代码路径静态耦合，改用可选注入 `ISocketIoDiagnostics`。
- 不引用/修改本地 C# 兄弟项目；Node 参考源码仅作为只读协议/行为依据（Todo 1 探针 fixture 固定）。

---

## 5. 关键设计

### 5.1 Engine.IO v4

- 帧类型 `0 open / 1 close / 2 ping / 3 pong / 4 message / 5 upgrade / 6 noop`；WebSocket 文本帧以类型数字前缀编码，二进制消息为原始 WS 二进制帧；polling 多包以 ASCII 30 (`\x1e`) 分隔，二进制消息用 `b` 前缀 base64；实现严格按 Node 4.8.4/Engine.IO 6.6.13 探针 fixture（Todo 1）校验边界。
- **握手**：path 归一化（trailing slash）、query 校验（`EIO=4`、`transport`、`sid`、GET 方法）、错误码 0–5 与 Node HTTP 状态/响应体/CORS 头一致；open 包 `{sid,upgrades,pingInterval,pingTimeout,maxPayload}`，`maxPayload` 对 Infinity/大值的具体序列化由 Todo 1 fixture 固定。
- **心跳**：服务端按 `pingInterval` 发 ping，等待 pong/任何包刷新（精确语义由 Todo 1 fixture 固定），超时以 `"ping timeout"` 关闭；`TimeProvider` 注入，fake-clock 边界 ±1ms 测试；支持 25s/20s、30s/60s、25s/6s 等配置及长间隔。
- **polling**：单 GET/单 POST 并发语义（重复 GET 或重复 POST 才 400；正常 GET+POST 可同时）、GET 长轮询队列、POST 200 `ok`、payload/base64、过期/取消请求清理、`maxHttpBufferSize` 413、`httpRequestBodyTimeout` 408、`maxBufferedChunks` 413；无真实等待。
- **WebSocket**：文本/二进制、分片重组、超限关闭 code/原因、close 握手/远端关闭原因、`perMessageDeflate` no-op 选项、`socket.conn.packet` 事件顺序；不把二进制帧当文本类型前缀。
- **升级**：polling 握手 `upgrades`、候选 WS sid 校验、`2probe→3probe`、升级中 100ms noop 间隔、`5` 切换/丢弃旧传输/刷缓冲、upgradeTimeout、重复/已升级/无效 sid 拒绝、旧 polling 400、定时器清理。
- **限制/会话**：`EngineIoServer` 管理连接 map/open-before-message 顺序/clientsCount/connection_error/优雅关闭/session 清理；传输/宿主对异常记录清晰日志。

### 5.2 Socket.IO v5

- **编解码**：类型 0–6；编码顺序 `<type>[<attachments>-][<nsp>,][<id>]<json>`；附件计数紧跟 type（修正现有错误顺序）；`ack id` 解析；按类型校验 payload（CONNECT 对象、DISCONNECT 未定义、CONNECT_ERROR string/object、EVENT 非空数组、ACK 数组）；空 ack `[]` 解码为 `[]`；畸形包抛类型化 parse error 并由上层以 `"parse error"` 关闭。
- **二进制**：递归遍历数组/对象将 `byte[]` 换为 `{_placeholder:true,num:i}`，发出附件；接收端按 num 重组（嵌套/多附件/无序），校验 placeholder 下标/数量/限制；WS 直接二进制帧，polling 经 base64；不跨包/连接泄漏 reconstructor 状态。
- **连接桥**：每 Engine.IO 连接一个 SocketIoClient，负责 decoder/encoder、静态 namespace CONNECT（未知 namespace 返回 CONNECT_ERROR `Invalid namespace`）、auth 提取进 handshake、多 namespace 共用连接、CONNECT ack `40{"sid":"..."}`（无 pid/offset）、socket.id 独立生成、connectTimeout（fake clock，成功连接取消，超时关闭）、传输关闭/错误映射并清理所有 namespace socket。
- **Namespace/Socket**：静态 registry（`Server.Of`、根 `Sockets`）；`server.use` 仅根 namespace，`namespace.use` 各自中间件链；`next()/next(null)/next(error)/抛异常/异步拒绝` 归一化；v5 CONNECT_ERROR `{message,data}`；connection/connect、disconnecting（rooms 保留）/disconnect（rooms 清理）顺序与原因字符串；socket.id 自动房间；handshake 字段（auth/headers/query/address/issued/url/secure/xdomain）；data 可变可替换；Conn 暴露 remoteAddress 与 packet 事件；监听器（on/once/off/listeners/ListenerCount/removeAllListeners/onAny）语义按 fixture。
- **事件/ACK**：EVENT/BINARY_EVENT 参数 JSON/二进制分发；ack responder 单次调用，空 ack 正确；出站 emit 支持多参数 JSON/二进制与可选 ack；入站 ACK 解析多参数并完成 pending；`EmitWithAckAsync` 超时错误文案 `"operation has timed out"`（按 fixture），支持本地消费者 `response[0]`/`response.errno` 语义；handler 异常行为按 fixture；未知事件忽略、保留事件拒绝、断连后不发包、pending map 清理。
- **rooms/broadcast**：`join/leave`；Server/Namespace/BroadcastOperator `To/In/Except/Local/Timeout`；rooms 去重/except 排除；`Local` 绕过 Redis；emit bool；广播 `EmitWithAckAsync` 超时/部分响应/零接收者/清理（4.8.4 语义）；`FetchSocketsAsync` 本地 Socket/RemoteSocket（id/handshake/rooms/data/disconnect(close)）与 timeout；`DisconnectSocketsAsync(close)`；sockets map 安全迭代；广播 flags 透传；不做公开 socket 级 API。
- **serverSideEmit**：`OnServerSideEvent`/`On` 处理器、`ServerSideEmitAsync`/`WithAckAsync`；JSON-only args；排除本地自身；零/一/多 peer；回调/超时（requestsTimeout，注入 TimeProvider）/清理；handler 内嵌套 serverSideEmit 支持；内存 adapter 基础行为按 fixture。
- **Server 顶层**：`Of/Sockets/Use/OnConnection/To.../Fetch/Disconnect/ServerSideEmit/OnServerSideEvent/SetAdapter/Engine/TimeProvider/CloseAsync`；`SetAdapter` 运行时重初始化；`CloseAsync` 关闭所有 socket（`"server shutting down"`）+ adapter 关闭 + engine 关闭；附加宿主下不关闭宿主管道。

### 5.3 Adapter 与 Redis Classic

- **IAdapter**：由 Todo 4 定义唯一契约：`AddAll/Del/DelAll/Broadcast/BroadcastWithAck/Sockets/SocketRooms/FetchSockets/AddSockets/DelSockets/DisconnectSockets/ServerSideEmit/ServerCountAsync/AllRooms`；本地 `Rooms`/`Sids` 只读视图（不合并远端）。
- **InMemoryAdapter**：房间/sid 映射线程安全，快照/安全迭代；join/leave 去重；广播/广播 ack 本地投递；fetch local；add/del sockets；disconnect close；serverSideEmit 基础行为；`ServerCountAsync()=1`；room 清理。
- **RedisClassicAdapter**：选项 `{Key="socket.io", RequestsTimeout=5000, PublishOnSpecificResponseChannel=false, TimeProvider=System}`；默认 notepack parser（无公开自定义 parser）。
  - 频道：广播 `${key}#${nsp}#`（单 room 后缀 `${room}#`）PSUBSCRIBE `${key}#${nsp}#*`；request `${key}-request#${nsp}#`；response `${key}-response#${nsp}#`；specific response `${key}-response#${nsp}#${uid}#`；订阅两 response 频道；uid 6 字符唯一；`ServerCountAsync` 通过 PUBSUB NUMSUB requestChannel。
  - 序列化：广播 `[uid,packet,rawOpts]` notepack；控制请求 JSON（首字节 `0x7b` 判定）除 BROADCAST(type7) 用 parser；响应大多数 JSON，BROADCAST_ACK 用 parser；`rawOpts {rooms,except,flags?}`；fetchSockets 响应 `{requestId,sockets:[{id,handshake(脱敏),rooms,data}]}`。
  - RequestType 0–9 完整处理：SOCKETS(0 legacy)、ALL_ROOMS(1)、REMOTE_JOIN(2)、REMOTE_LEAVE(3)、REMOTE_DISCONNECT(4)、REMOTE_FETCH(5)、SERVER_SIDE_EMIT(6，ack 响应固定共享 responseChannel 的 Node 行为)、BROADCAST(7)、BROADCAST_CLIENT_COUNT(8)、BROADCAST_ACK(9)；`PublishOnSpecificResponseChannel` 两模式及混合集群；ackRequests 超时清理（TimeProvider）；自 uid 忽略；二进制广播；重连/关闭清理。
- **MsgPack/Redis 字节 fixture**：Todo 1 从本地 Node notepack.io/redis-adapter 生成 `notepack-redis-wire.json`（标量/数组/map/bin/null/bool/float64/int、rawOpts、RequestType 0–9 envelope、client count/ack、fetchSockets detail、serverSideEmit ack、广播 payload），Todo 26 字节级比对。
- **协议测试与互操作**：Docker Redis `redis:7.4-alpine` + Node peers `socket.io 4.6.1/4.8.1/4.8.4` + `@socket.io/redis-adapter 8.1.0/8.3.0` 混合集群，覆盖两响应模式、自定义 key、ioredis keyPrefix、二进制、serverCount、RequestTypes 0–9、超时清理、重连/关闭。

### 5.4 ASP.NET Core 宿主

- **UseSocketIo**：按 server 的 path 归一化匹配；只接管匹配路径的 HTTP polling GET/POST 与 WebSocket upgrade；其他 HTTP 请求与 WebSocket upgrade 调用 next 透传（确保 tunnel HTTP 代理/升级、router 静态/CGI/health、其他 WS 端点不受影响）；支持一个 pipeline 多个 Socket.IO server/路径；在匹配请求上设置 Kestrel `IHttpMaxRequestBodySizeFeature.MaxRequestBodySize` 与 `maxHttpBufferSize` 对齐（null = 无上限），不污染其他路由；`UseWebSockets` 未配置时给出清晰错误；异步/取消令牌贯穿；不吞下游异常。
- **StandaloneHost**：`StartAsync` 支持 host/address/port/path，端口 0 回传 `BoundAddress`，HTTP 或 HTTPS（证书文件+key 或 `X509Certificate2`），Start/Stop/Rebind/Pause/Restart，绑定错误同步/可等待暴露且无宿主泄漏，停止后释放端口、关闭活动连接；支持 router 的共享 CGI server 挂载与独立监听两种模式。`Server.CloseAsync` 在 attached 模式仅解绑/清理 Socket.IO，不关闭宿主；standalone 停止自身 listener。
- **CORS/选项/观测**：核心（Todo 8）生成 preflight/响应头，宿主只透传/验证，不重复；对 `origin:false`、`origin:'*'`+credentials、origin 数组与 Node `cors` 包结果一致；非目标路径不加 CORS；`perMessageDeflate/httpCompression` 接受 no-op；`cookie:false`/`serveClient:false` 接受 no-op，true 拒绝并清晰报错；`ServeClient` 默认 false 有意偏离已写入 README；`Engine.ClientsCount`、`connection_error`、连接生命周期可观测；默认不打印 auth/headers/secret。
- **TestHost**：场景模式（router `/SDTU` + `/socket.io` + `/sdtus`；tunnel `/socket-tunnel` + `$stream` 流/二进制/ACK；gateway-device/admin/registry/RPC/terminal/electric 场景）+ 控制端点（start/stop/rebind、Redis adapter 模式/端口）+ 官方协议套件专用模式（`eio-protocol-suite`：`/engine.io/` 原始回显，端口 3000、pingInterval 300/pingTimeout 200/maxPayload 1e6/cors `*`；`sio-protocol-suite`：`/socket.io/`，端口 3000、connectTimeout 1000、pingInterval 300/pingTimeout 200/maxPayload 1e6/cors `*`、root + `/custom` namespace、连接 emit `auth`、`message` 回 `message-back`、`message-with-ack` ack 回显）；可配置 ready 文件/端口输出，确定性关闭。

### 5.5 公共 API 契约要点

- 项目边界与命名空间：核心 `SocketIo.Protocol.*`，宿主 `SocketIo.Protocol.AspNetCore`，Redis `SocketIo.Protocol.Redis`；保留既有 `SocketIo.Protocol.*` 惯例（非 C# 消费者兼容义务）。
- 选项：见 §3.1 公开 API 契约（`SocketIoServerOptions` 全部字段/默认值/校验，`MaxHttpBufferSize` 使用 `long?` null=Infinity；`Transports: IReadOnlyList<string>`；`Cors: SocketIoCorsOptions?`；`Diagnostics: ISocketIoDiagnostics`；`TimeProvider`；RedisOptions 同含 `TimeProvider`）。
- 事件模型：JSON `JsonNode`，二进制 `byte[]`，`object?[]` 参数；`SocketIoEventContext`/`ServerSideEventContext`；ack `Func<object?[], Task>` 单次调用；`Data` 可变可替换 `JsonObject`；`Handshake` 八字段；`Listeners`/`ListenerCount` 与 Node `socket.listeners(event).length` 等价。
- Server/Namespace/Socket/BroadcastOperator：见 §3.1；不提供 Node 风格小写 `emitWithAck` 别名（使用批准 `EmitWithAckAsync`）；不提供公开 socket 级 `to/in/except/local/timeout/broadcast/volatile/compress`。
- 宿主扩展：`UseSocketIo`、`SocketIoStandaloneHost`；Redis 工厂：`RedisClassicAdapterFactory.Create(...)`。

---

## 6. 测试与验证策略

- **TDD**：每个 todo 先写失败测试（RED 证据）再实现并转 GREEN；xunit 2.9.3；所有计时注入 `TimeProvider` 使用 fake clock 边界 ±1ms 验证（心跳/connectTimeout/upgradeTimeout/ack timeout/广播 ack/polling 408/Redis requestsTimeout），禁止真实 `Task.Delay`/sleep/long waits/真实中断。
- **证据**：每个 todo 记录命令/输出/断言到 `<attemptDir>/task-<N>-socketio-full-port.md`（无 ulw-loop 用 `.omo/evidence/`）；探针 fixture 纳入版本化证据。
- **官方协议套件**：vendor `socketio/socket.io` commit `c239eb5d8945cee40a696a26e4aca00016f9565f` 的 `docs/socket.io-protocol/v5-test-suite`（32 测试）与 `docs/engine.io-protocol/v4-test-suite`（25 测试），安装 pin 的 suite 依赖，经 TestHost 专用模式运行；不允许修改断言，仅对范围外特性记录明确跳过原因；期望通过数记录。
- **Node 客户端矩阵**：pin `socket.io-client` 4.4.1/4.6.0/4.6.1/4.6.2/4.7.0/4.7.2/4.8.1/4.8.3 + 4.8.4 参考；`engine.io-client` 6.6.9（选择 pin；本地 lock 解析 6.4.0–6.6.6）；server peers `socket.io` 4.6.1/4.8.1/4.8.4；`@socket.io/redis-adapter` 8.1.0/8.3.0；路径 `/`, `/SDTU`, `/socket.io`, `/socket-tunnel`, `/socket`；WebSocket/polling/upgrade。
- **tunnel 流互操作**：Node 客户端仿真 `@SSE`/`$stream`/`$stream-write`（二进制 + 双向 ACK）/`$stream-read`/`$stream-end`，多并发流、背压、断开清理、重复/不可用 subdomain 的 `tunnel_error`+disconnect。
- **浏览器/CORS**：Playwright 1.54.1 Chromium 测试 `withCredentials:true`、WS-first 与 polling/upgrade、`origin:false`/`origin:'*'`+credentials/origin 数组的 preflight/响应头对比 Node fixture；要求 `npx playwright install chromium`。
- **Redis 混合集群**：Docker Redis `redis:7.4-alpine`（脚本 `tests/interop/scripts/redis-up.sh` 健康检查/清理，端口 env `SOCKETIO_TEST_REDIS_PORT` 默认 6399），混合 Node/C# peers 覆盖 `publishOnSpecificResponseChannel` 两模式（含 type6 共享响应频道验证）、自定义 keys、ioredis keyPrefix、二进制广播、serverCount、RequestTypes 0–9、超时清理、重连/关闭。
- **缺陷与并发回归**：空 ack `3<id>[]`、畸形包 parse error、二进制顺序/多附件/限制、全部 disconnect 原因、保留事件、未知事件、handler 异常、listeners/removeAllListeners/onAny ack、middleware null/error/异步拒绝、60s 心跳等快照缺陷、adapter rooms/sids 并发、payload 边界 262144/1e8/104857600/Infinity exact/+1、`socket.conn.packet`/remoteAddress。
- **命令**：`dotnet build SocketIoServer.slnx`；`dotnet test tests/SocketIoServer.Tests`；`node tests/interop/protocol-suites/run-all.mjs`；`node tests/interop/clients/run-all.mjs`；`node tests/interop/tunnel-stream.mjs`；`node tests/interop/browser/run-browser.mjs`；Docker Redis 脚本。
- **最终验证波 F1–F4**：计划符合性审计、代码质量审查、真实手工 QA、IS-1..IS-7 逐行保真核对；全部 APPROVE 且用户确认后方为完成。

---

## 7. 实施波次与任务清单

> 完整 36 个 todo 的验收标准/QA 场景/证据路径/引用的权威明细见已评审工作计划 `.omo/plans/socketio-full-port.md`（SHA-256 `f0d2f1765f610344b11182b1781e1b4b1c381d0c69b5777455f43ea757d45d3f`）。摘要如下：

### Wave 0 — 基线、脚手架与契约
1. Node 4.8.4 / Engine.IO 6.6.13 行为探针与 fixture（`node-behavior.json`、`notepack-redis-wire.json`） - `deep`
2. 解决方案/项目脚手架（core/AspNetCore/Redis/Tests/TestHost，TestHost 引 Redis） - `unspecified-low`
3. Node interop harness、vendored 协议套件与依赖、Docker/Playwright/browser 脚本 - `unspecified-high`
4. 核心公开 API 契约/选项默认值与校验/TimeProvider/诊断/完整 IAdapter 契约 - `deep`
5. 协议值模型与 JSON/二进制转换helpers - `unspecified-low`

### Wave 1 — Engine.IO
6. Engine.IO v4 packet/负载编解码（文本/二进制/polling `\x1e`/base64/边界） - `deep`
7. Engine.IO 连接状态/握手 open/心跳/关闭语义 - `deep`
8. 握手校验/path/query/错误响应/CORS 头生成 - `deep`
9. HTTP long-polling 队列/限制/超时/响应头 - `unspecified-high`
10. WebSocket 传输/分片/二进制/超限/关闭/perMessageDeflate 选项 - `unspecified-high`
11. polling→WebSocket upgrade 状态机 - `unspecified-high`
12. Engine.IO server/session 管理/生命周期/clientsCount/events - `unspecified-high`

### Wave 2 — Socket.IO
13. InMemoryAdapter + 本地 rooms/sids 视图/serverCount - `deep`
14. Socket.IO v5 文本 packet 编解码/校验（附件计数顺序、空 ack 等） - `deep`
15. 二进制附件编码/重组与限制 - `deep`
16. Socket.IO client bridge/CONNECT/多 namespace/connectTimeout - `deep`
17. namespace/middleware/socket 生命周期/handshake/data/rooms - `deep`
18. 事件分发/ACK 回调/emit/timeout emit/onAny/listeners - `deep`
19. BroadcastOperator/rooms/fetchSockets/disconnectSockets/local/timeout/broadcast ack - `deep`
20. serverSideEmit/serverSideEmitWithAck/server.on 处理器 - `deep`
21. 顶层 SocketIoServer API/生命周期/adapter setter/视图/Close - `deep`

### Wave 3 — ASP.NET Core 宿主
22. UseSocketIo 中间件（polling/WS upgrade/path 隔离/Kestrel body 限制） - `unspecified-high`
23. 独立 HTTP/HTTPS listener（TLS/生命周期/重绑/暂停/绑定错误/端口 0） - `unspecified-high`
24. CORS 对齐/压缩&cookie&serveClient 选项/引擎观测 - `unspecified-high`

### Wave 4 — Redis Classic + TestHost
25. TestHost 场景宿主（含 Redis 模式与官方协议套件模式） - `unspecified-high`
26. MsgPack 编解码验证扩展 + Redis 适配器 DTO/字节 fixture - `deep`
27. Redis classic 适配器核心（选项/频道/订阅/uid/serverCount/close/reconnect） - `deep`
28. Redis classic RequestType 0–9 处理器与适配器操作（含 type6 共享响应频道） - `deep`
29. Redis mixed-cluster Node peer 集成矩阵（Docker） - `unspecified-high`

### Wave 5 — 互操作、回归与交付
30. 官方 Engine.IO v4 / Socket.IO v5 协议套件适配通过 - `deep`
31. Node 客户端版本/路径/传输/场景互操作矩阵 - `unspecified-high`
32. tunnel SocketIOStream 二进制+ACK 互操作场景 - `deep`
33. Playwright 浏览器客户端与 CORS 矩阵 - `unspecified-high`
34. 确定性 fake-clock/缺陷回归/并发边缘套件 - `unspecified-high`
35. Metrics 解耦/legacy 隔离/核心零依赖与项目边界审计 - `unspecified-low`
36. README.md / README.en.md 更新（功能/用法/非目标/测试前提/安全/sticky-session/有意偏离） - `writing`

最终验证波 F1–F4：计划符合性审计、代码质量审查、真实手工 QA、IS-1..IS-7 保真核对。

---

## 8. 风险、有意偏离与说明

- 本地未发现 Socket.IO v2/EIO3 客户端证据（本地依赖均为 4.x）；若现场存在历史 gen1 固件使用 v2/EIO3，后续需追加 `allowEIO3` 扩展，不在本次范围。
- Redis classic 混合集群需验证 msgpack/notepack 字节、JSON/msgpack 首字节判断、`publishOnSpecificResponseChannel` 双模式及 type6 共享响应频道、ioredis `keyPrefix`、StackExchange.Redis pSubscribe/NUMSUB 能力；已有 Todo 1/27/28/29 与 fixture 覆盖。
- `perMessageDeflate`/`httpCompression` 接受为 no-op；`Cookie`/`ServeClient` 仅接受 false，true 明确拒绝；`ServeClient` 默认 false（Node 默认 true），均已在 README 要求中说明为有意偏离。
- `MaxHttpBufferSize` Infinity 表示、错误边界与心跳/超时精确行为由 Todo 1 探针 fixture 钉死，不凭猜测实现。
- 大型 payload（1e8/100MiB/Infinity）在 C# 侧做边界/Kestrel 限制测试；Node 客户端矩阵避免 >100MB 分配，仅验证边界/句柄/握手行为。
- 本地 C# 项目未启用，全部排除；参考 Node 源码仅只读，不修改本地 Node 项目。
- 命名空间沿用 `SocketIo.Protocol.*` 作为仓库习惯，不作为旧 C# 消费者兼容义务。

---

## 9. 评审记录

| 轮次 | 评审 | 结果 | Session |
|---|---|---|---|
| Round 1 | Momus | `CHANGES_REQUESTED` | `ses_d7c5cb6d1ffe2tDFM5PyFilEp0` |
| Round 1 | 独立 Oracle | `CHANGES_REQUESTED` | `ses_d7c5cabfdffexHkbiscs5J5xEt` |
| Round 2 | Momus | `CHANGES_REQUESTED` | `ses_d7c502b7affe1r0eRgbu0idVnU` |
| Round 2 | 独立 Oracle | `CHANGES_REQUESTED` | `ses_d7c501b82ffe7P1J0pP2izKl8B` |
| Round 3 | Momus | `OKAY` | `ses_d7c49188effeBlM0B0UmEVjaLh` |
| Round 3 | 独立 Oracle | `OKAY` | `ses_d7c490a26ffet9nisRmt9l4UyG` |

- 最终评审轮次：`rr-socketio-full-port-20261217-03`
- 最终计划哈希：`f0d2f1765f610344b11182b1781e1b4b1c381d0c69b5777455f43ea757d45d3f`
- 评审中修复的 blocker：`EmitWithAckAsync` 与 `emitWithAck` 表述冲突；TestHost 缺官方协议套件模式/依赖与 Redis 项目引用；TestHost 与 Redis（Todo 27/28）依赖顺序矛盾；Todo 19 Server/Namespace/Socket 广播操作与公开 API 契约冲突；Redis adapter 缺 `TimeProvider`；MsgPack/Redis 字节 fixture 无产出方；依赖矩阵/Wave 元数据漂移。
- 评审通过后未修改计划文件；实时 SHA-256 与计划路径校验一致。
- 评审非阻塞备注（不要求修改计划）：Todo 9 中“单 GET+单 POST 重叠 400”的措辞澄清（正常 GET+POST 可并发，重复 GET/重复 POST 才 400）；`notepack.io` 在本地参考项目中实际 hoisted 至其 `node_modules/notepack.io`（按 Node 模块解析/固定安装解析）；Todo 23 的 attached `CloseAsync` 语义以公开 API 契约为准。
