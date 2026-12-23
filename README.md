# socket.io-server

[![NuGet](https://img.shields.io/nuget/v/Qingzhe1988.SocketIoServer?label=NuGet)](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer)
[![CI](https://github.com/qingzhe1988/socket.io-server/actions/workflows/ci.yml/badge.svg)](https://github.com/qingzhe1988/socket.io-server/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](LICENSE)

面向 .NET 10 的 Socket.IO 服务端实现，提供 Engine.IO v4（WebSocket、HTTP long-polling、polling 到 WebSocket 升级）、Socket.IO v5 应用层、与 `@socket.io/redis-adapter` 8.1.0/8.3.0 线兼容的 Redis classic 适配器，以及 ASP.NET Core 10 中间件与独立 HTTP/HTTPS 监听器宿主。

核心项目 `SocketIoServer` 零第三方 NuGet 依赖；`SocketIoServer.AspNetCore` 只使用 `FrameworkReference Microsoft.AspNetCore.App`；`SocketIoServer.Redis` 独立引用 `StackExchange.Redis 3.6.0`。命名空间沿用 `SocketIo.Protocol.*`。实现已通过官方 Engine.IO v4（25/25）与 Socket.IO v5（32/32）协议套件、Node 客户端矩阵、Playwright Chromium 浏览器矩阵以及 Docker Redis 混合集群矩阵验证。本地 C# 兄弟项目不在兼容与互操作范围内。

## NuGet 包

面向 `net10.0`，当前发布版本 `1.2.1`：

| 包 | 说明 |
| --- | --- |
| [`Qingzhe1988.SocketIoServer`](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer) | 核心 Engine.IO v4 / Socket.IO v5 服务端、InMemory 适配器与 MsgPack/Redis DTO；零第三方依赖 |
| [`Qingzhe1988.SocketIoServer.AspNetCore`](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer.AspNetCore) | ASP.NET Core 10 `UseSocketIo` 中间件与 `SocketIoStandaloneHost` HTTP/HTTPS 监听器 |
| [`Qingzhe1988.SocketIoServer.Redis`](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer.Redis) | 与 `@socket.io/redis-adapter` 8.1.0/8.3.0 线兼容的 Redis classic 适配器（依赖 `StackExchange.Redis 3.6.0`） |

```bash
dotnet add package Qingzhe1988.SocketIoServer
dotnet add package Qingzhe1988.SocketIoServer.AspNetCore
dotnet add package Qingzhe1988.SocketIoServer.Redis
```

本项目是非官方独立社区实现，与 Socket.IO 官方项目无关联，也未获得其背书；包 ID 统一使用 `Qingzhe1988.` 前缀以避免占用通用名称。每个包均包含 `README.nuget.md`、`LICENSE`（木兰宽松许可证第 2 版）与 XML 文档，并生成 `.snupkg` 符号包；NuGet 元数据统一维护在 `src/Directory.Build.props` 与各项目 `.csproj` 中。代码仓库以 GitHub 为主仓并自动镜像同步到 Gitee（`.github/workflows/mirror-to-gitee.yml`），发布通过 GitHub Actions Trusted Publishing（`.github/workflows/publish-nuget.yml`）完成，无需长期保存 NuGet API Key。变更记录见 [`CHANGELOG.md`](CHANGELOG.md)，完整发布流程（版本、Trusted Publishing、tag/Release）见 [`docs/RELEASING.md`](docs/RELEASING.md)。

## 架构与项目

```
SocketIoServer.slnx
├── src/
│   ├── SocketIoServer/                    # 核心 net10.0，零 PackageReference
│   │   ├── EngineIo/                      # Engine.IO v4：编解码、握手路由/校验/CORS、polling、WebSocket、升级、连接/心跳、server/session
│   │   ├── SocketIo/                      # Socket.IO v5：packet 编解码、二进制重组、client bridge、namespace/socket、middleware、events/acks、broadcast、serverSideEmit、server 生命周期
│   │   ├── Adapters/                      # IAdapter 契约、InMemoryAdapter、本地 rooms/sids 视图
│   │   ├── MsgPack/                       # notepack.io 兼容编解码与 Redis DTO
│   │   ├── Options/                       # SocketIoServerOptions、SocketIoCorsOptions 与校验
│   │   ├── Abstractions/                  # 值模型、HTTP/WS 抽象、握手、事件/ACK 上下文
│   │   ├── Diagnostics/                   # ISocketIoDiagnostics 与 NoOpSocketIoDiagnostics
│   │   └── Metrics/                       # RegistryMetrics（仅作为 legacy 保留，新 EngineIo/SocketIo 路径不静态耦合）
│   ├── SocketIoServer.AspNetCore/         # 宿主 net10.0，FrameworkReference Microsoft.AspNetCore.App
│   │   ├── UseSocketIo 中间件             # 按 path 挂载 polling + WebSocket upgrade，Kestrel 请求体上限对齐
│   │   ├── SocketIoStandaloneHost         # 独立 HTTP/HTTPS 监听器、TLS、绑定/重绑/暂停/重启生命周期
│   │   └── HostOptionsObservability       # CORS 复用与引擎观测
│   └── SocketIoServer.Redis/              # Redis classic 适配器，隔离引用 StackExchange.Redis 3.6.0
├── tests/
│   ├── SocketIoServer.Tests/              # xunit 2.9.3：单元、集成、契约、宿主、Redis、回归与 docs-check
│   ├── SocketIoServer.TestHost/           # 可配置场景宿主，支持场景模式、协议套件模式与 Redis 模式
│   └── interop/                           # 固定版本 Node 互操作 harness、官方协议套件、浏览器与 Docker Redis 脚本
├── docs/DESIGN.md
└── scripts/verify-project-boundaries.sh
```

命名空间：核心 `SocketIo.Protocol.{EngineIo,SocketIo,Adapters,MsgPack,Options,Abstractions,Diagnostics,Metrics}`；宿主 `SocketIo.Protocol.AspNetCore`；Redis `SocketIo.Protocol.Redis`。

数据流：客户端通过 HTTP polling 或 WebSocket 连接 `UseSocketIo`/`SocketIoStandaloneHost`，宿主把请求映射到 `EngineIoServer`，再由 `SocketIoClient` 桥接到静态 `SocketIoNamespace` 与 `SocketIoSocket`，房间与广播经由 `IAdapter`（`InMemoryAdapter` 或 `RedisClassicAdapter`）分发。

## 支持的功能

### Engine.IO v4.1（EIO=4）

- 传输：WebSocket（文本与二进制帧、分片重组、关闭握手）、HTTP long-polling（GET/POST、`\x1e` 负载分隔、base64 `b` 二进制、400/408/413 响应）、polling 到 WebSocket 升级（`2probe`/`3probe`/`6`/`5`、`upgradeTimeout`、`allowUpgrades`、重复或已升级 sid 拒绝）。
- 握手：open 负载 `{sid,upgrades,pingInterval,pingTimeout,maxPayload}`；path 归一化与 trailing slash、query 校验、错误码 0-5、CORS 头生成。
- 心跳：服务端 ping、pong 或任意包刷新、`pingTimeout` 以 `"ping timeout"` 关闭、`connectTimeout`、可注入 `TimeProvider`。
- 限制与选项：`MaxHttpBufferSize` 支持 262144、100000000（1e8）、104857600 与 `null` 表示 Infinity/无上限；`HttpRequestBodyTimeout`（408）、`MaxBufferedChunks`（413）；`InitialPacket` 在 open 后发送自定义 Engine.IO message，`AllowRequest`/异步 `AllowRequestAsync` 仅在新握手调用并可返回 `EngineIoHandshakeError.Forbidden(...)`；`EngineIoServer.Use` 提供 `EngineIoMiddleware` 握手中间件链；`HttpCompression` 对 ≥1024 字节 polling 响应按 `Accept-Encoding` 使用 gzip/deflate，`PerMessageDeflate` 启用 Kestrel WebSocket permessage-deflate 协商。
- 可观测：`Engine.ClientsCount`、`ConnectionOpened`/`ConnectionClosed`/`ConnectionError` 事件、`connection_error` 诊断、`socket.Conn.RemoteAddress` 与 `socket.Conn.Packet`。

### Socket.IO v5

- 编解码：包类型 0-6，文本与二进制附件，placeholder 重组/解构，多附件限制，payload 校验，空 ACK，畸形包 parse error 关闭。
- 命名空间：静态根 `/` 与 `Of(name)`；`server.Sockets` 为根命名空间；不支持动态命名空间。
- 中间件：`server.Use` 与 `namespace.Use` 异步中间件，支持 `next()`、`next(null)`、`next(error)`、抛异常与拒绝，CONNECT_ERROR `{message,data}`。
- 握手与 Socket：`Handshake` 暴露 `Auth`、`Headers`、`Query`、`Address`、`Issued`、`Url`、`Secure`、`Xdomain`；`SocketIoSocket` 暴露 `Id`、`Data`、`Rooms`、`Connected`、`Recovered`、`PrivateSessionId`、`Conn`。
- 事件与中间件：`On`/`Once`/`Off`/`RemoveAllListeners`/`Listeners`/`ListenerCount`/`OnAny`/`PrependAny`/`OffAny`/`ListenersAny`；出站 `OnAnyOutgoing`/`PrependAnyOutgoing`/`OffAnyOutgoing`/`ListenersAnyOutgoing`；`socket.use` 入站事件中间件（错误走 `error` 事件且不分发/不自动 ACK）；`connection`/`connect`/`disconnecting`/`disconnect`/`error` 与 Node 断开原因字符串；保留事件拒绝，未知事件忽略；JSON 与二进制事件；双向 ACK 回调单次调用；`EmitAsync`、`SendAsync`/`WriteAsync`（`message` 事件）；`EmitWithAckAsync` 与 Node 风格小写 `emitWithAck` 别名（超时错误 `"operation has timed out"`，返回 `SocketIoAckResult` 的 `IsSuccess`/`Args`/`TimedOut`/`Error`）。
- 房间与广播：`JoinAsync`/`LeaveAsync`，自动加入 socket id 房间；server/namespace/socket 级 `To`/`In`/`Except`/`Local`/`Timeout` 广播操作符（socket 级自动排除发送者）；`EmitAsync` 返回 bool；`EmitWithAckAsync` 与 `emitWithAck` 聚合、部分响应与超时清理；`FetchSocketsAsync` 返回本地/远端 socket；`DisconnectSocketsAsync(close)`；`SocketsJoinAsync`/`SocketsLeaveAsync` 让匹配 socket 加入/离开房间；`server.Sockets.Sockets` 安全快照；`adapter.Rooms`/`adapter.Sids` 本地只读视图与 `ServerCountAsync`。
- 连接状态恢复：`ConnectionStateRecovery`（`MaxDisconnectionDuration` 默认 `120000` ms、`SkipMiddlewares` 默认 `true`）启用时默认使用 `SessionAwareAdapter`；CONNECT auth 中的 `pid`/`offset` 可恢复 socket id、rooms、data，并补发 missed events，支持过期清理与中间件跳过。
- 服务端协调：`ServerSideEmitAsync`、`ServerSideEmitWithAckAsync`、`OnServerSideEvent`（`On` 为兼容别名）；JSON 参数、排除本节点、超时与清理。
- 生命周期：`SetAdapter` 运行时替换适配器；`CloseAsync` 关闭 socket（原因 `"server shutting down"`）、关闭 adapter 与 Engine.IO。

### Redis Classic 适配器

- 工厂：`RedisClassicAdapterFactory.Create(pubClient, subClient, options)` 返回 `Func<SocketIoNamespace, IAdapter>`，可传给 `SocketIoServerOptions.AdapterFactory` 或 `server.SetAdapter(...)`。
- 线兼容：`@socket.io/redis-adapter` 8.1.0/8.3.0 混合集群；频道与 pattern 订阅、6 字符 uid、JSON/msgpack 混合（首字节 `0x7b` 判定）、RequestType 0-9、二进制广播、fetchSockets 响应 handshake 脱敏、广播 ACK 客户端计数与逐客户端 ACK、serverCount（`PUBSUB NUMSUB`）、超时/ACK 清理、重连与关闭。
- 选项：`Key` 默认 `"socket.io"`；`RequestsTimeout` 默认 `5000`；`PublishOnSpecificResponseChannel` 默认 `false`（含 Node RequestType 6 固定共享 responseChannel 行为）；`TimeProvider` 默认 `TimeProvider.System`。
- 兼容点：支持自定义 key、ioredis `keyPrefix`（Redis pub/sub 频道保持未前缀）、两种 response channel 模式与混合模式。
- 序列化：默认仅 notepack 解析器，不提供公开自定义 parser 选项。

### ASP.NET Core 10 宿主

- 中间件：`app.UseWebSockets()` 后调用 `app.UseSocketIo(server[, pathOverride])`；仅接管匹配 path 的 polling GET/POST 与 WebSocket upgrade，其他 HTTP 路由与其他 WebSocket upgrade 原样透传；同一管道可挂载多个 Socket.IO server/路径；匹配请求的 Kestrel `IHttpMaxRequestBodySizeFeature` 上限与 `MaxHttpBufferSize` 对齐（100MB 或无上限）。
- 独立监听器：`SocketIoStandaloneHost.StartAsync(server, options, cancellationToken)`；`Host`/`Address`/`Port`/`Path` 可配，端口 0 通过 `BoundAddress`/`BoundPort` 获取；支持 HTTP/HTTPS、`StartAsync`/`StopAsync`/`RebindAsync`/`PauseAsync`/`RestartAsync`/`DisposeAsync`，`State`/`IsRunning`/`LastError` 可观测；未匹配路径返回 404。
- CORS：复用核心 preflight/响应头逻辑，支持 `Origin = false`、`"*"`、origin 字符串或字符串数组，`Methods`、`AllowedHeaders`、`Credentials`；非目标路径不添加 CORS 头。
- 观测：`Engine.ClientsCount`、`connection_error`、连接生命周期事件、`ISocketIoDiagnostics` 钩子；默认不记录 auth、headers 或 secret。

## 使用示例

### ASP.NET Core 中间件

```csharp
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.AspNetCore;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

var server = new SocketIoServer(new SocketIoServerOptions
{
    Path = "/socket.io/",
    MaxHttpBufferSize = 1_000_000,
    Cors = new SocketIoCorsOptions
    {
        Origin = new[] { "https://admin.example" },
        Methods = new[] { "GET", "POST" },
        Credentials = true,
    },
});

server.Use(async (socket, next) =>
{
    var token = socket.Handshake.Auth["token"]?.GetValue<string>();
    if (string.IsNullOrEmpty(token))
    {
        await next(new SocketIoMiddlewareException("unauthorized"));
        return;
    }

    await next();
});

server.OnConnection(socket =>
{
    socket.On("join", async context =>
    {
        var room = context.Args.Length > 0 ? context.Args[0]?.ToString() ?? "" : "";
        await socket.JoinAsync(room);
        if (context.Ack is not null)
        {
            await context.Ack(new object?[]
            {
                new JsonObject { ["ok"] = true, ["room"] = room },
            });
        }
    });

    socket.On("ping", async context =>
    {
        if (context.Ack is not null)
        {
            await context.Ack(new object?[] { "pong" });
        }
    });

    return Task.CompletedTask;
});

var app = WebApplication.CreateBuilder(args).Build();
app.UseWebSockets();
app.UseSocketIo(server);
app.MapGet("/health", () => "ok");
await app.RunAsync();
```

### 独立 HTTP/HTTPS 监听器

```csharp
using SocketIo.Protocol.AspNetCore;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

var server = new SocketIoServer(new SocketIoServerOptions
{
    Path = "/socket.io/",
    Cors = new SocketIoCorsOptions { Origin = "*" },
});

await using var host = await SocketIoStandaloneHost.StartAsync(
    server,
    new SocketIoStandaloneHostOptions
    {
        Host = "127.0.0.1",
        Port = 0,
        Path = "/socket.io/",
        // HTTPS 示例（三选一）：
        // UseTls = true,
        // CertificateFile = "/path/to/server.pem",
        // CertificateKeyFile = "/path/to/server.key",
        // 或 PfxFile = "/path/to/server.pfx", CertificatePassword = "secret",
    });

Console.WriteLine(host.BoundAddress); // 例如 http://127.0.0.1:54321

// 停止监听器并释放端口；不关闭 server。
await host.StopAsync();
```

### Redis Classic 适配器

```csharp
using SocketIo.Protocol.Options;
using SocketIo.Protocol.Redis;
using SocketIo.Protocol.SocketIo;
using StackExchange.Redis;

var pub = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");
var sub = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");

var adapterFactory = RedisClassicAdapterFactory.Create(
    pub,
    sub,
    new RedisClassicAdapterOptions
    {
        Key = "socket.io",
        RequestsTimeout = 5000,
        PublishOnSpecificResponseChannel = false,
        TimeProvider = TimeProvider.System,
    });

var server = new SocketIoServer(new SocketIoServerOptions
{
    AdapterFactory = adapterFactory,
});

// 也可在运行时替换：server.SetAdapter(adapterFactory);
```

### 命名空间、事件、房间与 ACK

```csharp
using System.Text.Json.Nodes;
using SocketIo.Protocol.SocketIo;

var sdtus = server.Of("/sdtus");

sdtus.OnConnection(socket =>
{
    socket.On("hello", async context =>
    {
        await socket.JoinAsync("online");
        if (context.Ack is not null)
        {
            await context.Ack(new object?[] { new JsonObject { ["ok"] = true } });
        }
    });

    return Task.CompletedTask;
});

// 单 socket 带超时 ACK（批准的 C# 异步 API）
var ack = await socket.EmitWithAckAsync("ping", new object?[] { 1 }, 5000);
if (ack.IsSuccess && ack.Args.Count > 0)
{
    Console.WriteLine(ack.Args[0]);
}

// 房间广播与广播 ACK
await server.To("online").Except(socket.Id).Timeout(5000).EmitAsync(
    "notice",
    new object?[] { new JsonObject { ["text"] = "hello" } });

var broadcastAck = await server.To("online").Timeout(5000).EmitWithAckAsync(
    "question",
    new object?[] { "payload" });
if (broadcastAck.IsSuccess)
{
    foreach (var response in broadcastAck.Responses)
    {
        Console.WriteLine(response.Length);
    }
}

// FetchSockets 与远端断开
var sockets = await server.To("online").FetchSocketsAsync();
foreach (var remote in sockets)
{
    await remote.DisconnectAsync();
}

// 服务端事件
server.OnServerSideEvent("sync", context => context.Ack(new object?[] { "ok" }));
await server.ServerSideEmitAsync("sync", new object?[] { "payload" });
```

## 配置与选项

### SocketIoServerOptions

| 选项 | 类型 | 默认值 | 校验与行为 |
| --- | --- | --- | --- |
| `Path` | `string` | `"/socket.io/"` | 须以 `/` 开头，不含空白、query、fragment 或控制字符 |
| `AddTrailingSlash` | `bool` | `true` | 归一化路径去掉末尾 `/` 后按此选项补回 |
| `Transports` | `IReadOnlyList<string>` | `["polling", "websocket"]` | 仅允许 `"polling"`、`"websocket"`，非空且不重复 |
| `AllowUpgrades` | `bool` | `true` | 是否允许 polling 升级 WebSocket |
| `MaxHttpBufferSize` | `long?` | `1000000` | `null` 表示 Infinity/无上限；非 null 必须 > 0；已验证 262144、100000000、104857600；超限返回 413 |
| `PingInterval` | `int` | `25000` | 毫秒，必须 > 0 |
| `PingTimeout` | `int` | `20000` | 毫秒，必须 > 0 |
| `UpgradeTimeout` | `int` | `10000` | 毫秒，必须 > 0 |
| `ConnectTimeout` | `int` | `45000` | 毫秒，必须 > 0 |
| `HttpRequestBodyTimeout` | `int` | `30000` | 毫秒，必须 > 0；超时返回 408 |
| `MaxBufferedChunks` | `int` | `10000` | 必须 > 0；超过缓冲上限返回 413 |
| `HttpCompression` | `bool` | `true` | 对 ≥1024 字节 polling 200 响应按 `Accept-Encoding` 使用 gzip/deflate 压缩，并设置 `Content-Encoding`/`Vary` |
| `PerMessageDeflate` | `bool` | `false` | 启用 ASP.NET Core/Kestrel WebSocket permessage-deflate 协商（客户端需提供扩展） |
| `AllowRequest` | `Func<EngineIoHttpRequest, EngineIoHandshakeError?>?` | `null` | 仅新握手调用；返回 null 放行或 `EngineIoHandshakeError.Forbidden(message)` 拒绝（403）；异常按 Forbidden 处理 |
| `AllowRequestAsync` | `Func<EngineIoHttpRequest, CancellationToken, ValueTask<EngineIoHandshakeError?>>?` | `null` | 同步校验/`AllowRequest` 通过后执行的异步握手授权；在 `EngineIoMiddleware` 之前运行 |
| `InitialPacket` | `string?` | `null` | open 握手后发送的 Engine.IO message 数据 |
| `ConnectionStateRecovery` | `ConnectionStateRecoveryOptions?` | `null` | 启用连接状态恢复；未配置 `AdapterFactory` 时默认使用 `SessionAwareAdapter` |
| `Cookie` | `bool` | `false` | 仅接受 `false`（no-op）；`true` 抛出 `ArgumentException` |
| `ServeClient` | `bool` | `false` | 仅接受 `false`（no-op）；`true` 抛出 `ArgumentException`；默认 `false` 是有意偏离 Node 默认 `true` |
| `Cors` | `SocketIoCorsOptions?` | `null` | `null` 禁用 CORS；详见下表 |
| `AdapterFactory` | `Func<SocketIoNamespace, IAdapter>?` | `null` | `null` 使用 `InMemoryAdapter`（启用 `ConnectionStateRecovery` 时使用 `SessionAwareAdapter`）；每个命名空间调用一次 |
| `TimeProvider` | `TimeProvider` | `TimeProvider.System` | 不能为 null；注入到计时、超时与 ACK 清理 |
| `Diagnostics` | `ISocketIoDiagnostics` | `NoOpSocketIoDiagnostics.Instance` | 不能为 null；默认不记录 auth/headers/secret |

### ConnectionStateRecoveryOptions

| 选项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `MaxDisconnectionDuration` | `int` | `120000` | 可恢复的最大断开时长（毫秒），必须 > 0 |
| `SkipMiddlewares` | `bool` | `true` | 恢复会话时跳过 namespace middleware |
| `MaxRetainedPackets` | `int` | `10000` | 最近事件包保留上限，超出驱逐最旧包，必须 > 0 |
| `MaxRetainedBytes` | `long` | `16777216` | 恢复事件估算字节上限（16 MiB），超出驱逐最旧包；超大单条不缓存，必须 > 0 |
| `MaxRetainedSessions` | `int` | `10000` | 断线会话保留上限，超出驱逐最旧会话，必须 > 0 |

### SocketIoCorsOptions

| 选项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `Origin` | `object?` | `"*"` | `false` 禁用 CORS；非空字符串（含 `"*"`）或非空字符串数组；`true` 被拒绝 |
| `Methods` | `IReadOnlyList<string>` | `GET, HEAD, PUT, PATCH, POST, DELETE` | preflight 允许方法，非空 |
| `AllowedHeaders` | `IReadOnlyList<string>?` | `null` | `null` 时反射请求头，行为对齐 Node `cors` |
| `Credentials` | `bool` | `false` | 是否输出 `Access-Control-Allow-Credentials: true` |

### RedisClassicAdapterOptions

| 选项 | 类型 | 默认值 | 校验与行为 |
| --- | --- | --- | --- |
| `Key` | `string` | `"socket.io"` | 非空且非纯空白 |
| `RequestsTimeout` | `int` | `5000` | 毫秒，必须 > 0 |
| `PublishOnSpecificResponseChannel` | `bool` | `false` | `true` 时响应发往 uid 专属 response channel；RequestType 6 按 Node 行为固定共享 responseChannel |
| `TimeProvider` | `TimeProvider` | `TimeProvider.System` | 不能为 null |

### SocketIoStandaloneHostOptions 与 TLS

| 选项 | 类型 | 默认值 | 说明 |
| --- | --- | --- | --- |
| `Host` | `string` | `"127.0.0.1"` | 绑定主机名或 IP 字面量；设置 `Address` 时忽略 |
| `Address` | `IPAddress?` | `null` | 显式 IPv4/IPv6 绑定地址，覆盖 `Host` |
| `Port` | `int` | `0` | 0..65535；`0` 选择临时端口，通过 `BoundPort`/`BoundAddress` 获取 |
| `Path` | `string?` | `null` | 监听器路径覆盖；`null` 使用 server 归一化路径 |
| `UseTls` / `Ssl` | `bool` | `false` | 启用 HTTPS/TLS；配置任意证书来源也会启用 |
| `Certificate` | `X509Certificate2?` | `null` | 调用方持有的证书（须含私钥），宿主不释放 |
| `CertificateFile` | `string?` | `null` | PEM（配合 `CertificateKeyFile`）或 PKCS#12/PFX；每次启动/重绑重新加载 |
| `CertificateKeyFile` | `string?` | `null` | PEM 私钥；必须配合 `CertificateFile`，且不能与 `PfxFile` 同用 |
| `CertificatePassword` | `string?` | `null` | PKCS#12 密码 |
| `PfxFile` | `string?` | `null` | PKCS#12（`.pfx`/`.p12`）；不能与 `CertificateFile` 同用 |

## 有意偏离（Intentional deviations）

- `ServeClient` 默认 `false`，这是有意的非 Node 默认值（Node 默认 `true`）；本项目不提供静态客户端资源托管。
- `Cookie = true` 与 `ServeClient = true` 会被明确拒绝并抛出带说明的 `ArgumentException`；只接受 `false` 作为 no-op，不静默偏离。
- 真实压缩：`HttpCompression` 默认启用（≥1024 字节 threshold，gzip 优先，其次 deflate，使用 `System.IO.Compression`）；`PerMessageDeflate` 默认 `false`，启用后由 Kestrel 协商 permessage-deflate。
- `AllowRequest` 是 C# 同步授权委托，`AllowRequestAsync` 是异步版本；`EngineIoServer.Use(EngineIoMiddleware)` 提供握手中间件链（按注册顺序、单次执行）；`InitialPacket` 与 Node 一样在 open 后发送；`ConnectionStateRecovery` 默认 `MaxDisconnectionDuration=120000`、`SkipMiddlewares=true`，自定义 adapter 可实现 `IConnectionStateRecoveryAdapter`。
- Redis 默认仅使用 notepack parser（含 JSON 首字节 `0x7b` 混合识别），不提供公开自定义 parser 选项。
- 同时提供批准的 `EmitWithAckAsync` 与 Node 风格小写 `emitWithAck` 别名；两者都返回 `SocketIoAckResult`。
- `MaxHttpBufferSize = null` 表示 Node 的 Infinity/无上限语义。
- 命名空间沿用 `SocketIo.Protocol.*`，不作为旧 C# 消费者兼容义务。

## 已验证的客户端与版本矩阵

- 协议参考：Node `socket.io` 4.8.4、`engine.io` 6.6.13；官方协议套件固定为 `socketio/socket.io` commit `c239eb5d8945cee40a696a26e4aca00016f9565f`。
- 官方协议套件：Engine.IO v4 **25/25**、Socket.IO v5 **32/32**，合计 **57/57**，0 pending、0 skipped。
- `socket.io-client`：4.4.1、4.6.0、4.6.1、4.6.2、4.7.0、4.7.2、4.8.1、4.8.3，以及参考版本 4.8.4；`engine.io-client` 6.6.9。
- 路径与传输：`/`、`/SDTU`、`/socket.io`、`/socket-tunnel`、`/socket`（另覆盖 `/sdtus` namespace 与 `/rpc`/`/LCCR_RPC`）；websocket、polling、polling-to-upgrade。
- Node 客户端互操作矩阵：12 个场景、10 个固定客户端版本（9 个 socket.io-client 加 engine.io-client 6.6.9）、565/565 测试通过；另有 2 个辅助校验对象（`node-behavior.json` fixture 与 raw HTTP wire）。
- Tunnel 流场景：9 个用例通过，覆盖双并发二进制流、双向 ACK、1901 字节、7 个 ACK、350ms withheld-ACK 超时返回 `"operation has timed out"` 与清理。
- Redis 混合集群：Node peer `socket.io` 4.6.1/4.8.1/4.8.4，`@socket.io/redis-adapter` 8.1.0/8.3.0，`ioredis` 5.3.1；8/8 场景、397/397 检查、24/24 矩阵单元（3 版本 × 2 adapter 版本 × 4 response-channel 模式），0 skipped；使用 Docker `redis:7.4-alpine`。
- 浏览器：Playwright 1.54.1 Chromium，26/26 场景通过，25 条响应头证据记录；`withCredentials: true`、WS-first、polling-only、polling 升级，以及 `origin:false`、`"*"`+credentials、origin 数组、自定义 methods/headers。

## 性能对比

与 Node.js `socket.io` 4.8.4 在同一台开发机、相同 WebSocket echo/广播场景下的本地 microbenchmark、内存与压力测试结果见 [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md)。摘要：1.1.0 P0 + byte-first 文本管线后，本轮 .NET 在握手、并发 64B/4KiB/64KiB 文本与二进制 echo、64 客户端广播及持续压力 echo/广播上领先（1.5×–3.3×），单连接 echo 吞吐略低于 Node（2568 vs 2759 ops/s，p50 0.206 vs 0.188 ms）；RSS 峰值除 64B echo 基本持平外整体低于 Node（.NET 109–156 MB vs Node 131–204 MB），4KiB/64KiB 文本 GC 累计分配较上一版下降约 68%–69%。结果受单机客户端竞争、系统负载和平台影响，详见文档与 `benchmarks/results/benchmark-latest.json`。复现：`npm ci --prefix tests/interop && node benchmarks/run-benchmarks.mjs`（支持 `--server csharp|node|both`、`--trials N`）。

## 构建、测试与前提

### 环境前提

- .NET SDK 10.0.401（验证脚本要求 major >= 10）
- Node >= 20（已验证 v24.18.0）
- npm >= 9（已验证 11.16.0）
- Docker 29.3.0（CLI 与 daemon 均可用），固定镜像 `redis:7.4-alpine`；脚本会在缺失时拉取，不需要本机 `redis-server`
- Playwright 1.54.1 Chromium（先执行 `npm ci --prefix tests/interop`，再执行 `tests/interop/node_modules/.bin/playwright install chromium`）
- Redis 测试默认监听 `127.0.0.1:6399`，可用 `SOCKETIO_TEST_REDIS_PORT` 覆盖；Redis 容器名为 `socketio-test-redis-<port>`

### 命令

```bash
# 构建、xunit 测试、docs-check 与项目边界检查
dotnet build SocketIoServer.slnx
dotnet test tests/SocketIoServer.Tests
dotnet test tests/SocketIoServer.Tests --filter Category=Docs
bash scripts/verify-project-boundaries.sh

# 安装固定版本 Node 依赖并检查环境前提
npm ci --prefix tests/interop
node tests/interop/verify-prereqs.mjs
tests/interop/node_modules/.bin/playwright install chromium

# 互操作与协议套件
node tests/interop/protocol-suites/run-all.mjs
node tests/interop/clients/run-all.mjs
node tests/interop/tunnel-stream.mjs
node tests/interop/browser/run-browser.mjs

# Redis classic 混合集群矩阵（Docker，默认端口 6399）
bash tests/interop/scripts/redis-up.sh && node tests/interop/redis-cluster/run-all.mjs; code=$?; bash tests/interop/scripts/redis-down.sh; exit $code
```

TestHost 可按场景单独运行，例如：

```bash
dotnet run --project tests/SocketIoServer.TestHost -- --mode all --urls http://127.0.0.1:0 --ready-file /tmp/socketio-ready.txt
```

`node tests/interop/verify-prereqs.mjs` 会输出 JSON 报告，缺失前提（Node、npm、.NET SDK、Docker、镜像、Chromium、vendored 套件文件、固定 npm 依赖）时非零退出并指明具体项；`npm test --prefix tests/interop` 等价于运行该前提检查。

### 可选互操作 CI（GitHub Actions）

普通 push / PR 只运行必需的 `CI / build-test`；完整互操作套件由可选的 `Interop CI` workflow（`.github/workflows/interop.yml`）运行，不属于分支保护必需检查：

- 触发方式：在 PR 上添加 `ci:interop` 标签，或在 GitHub **Actions → Interop CI → Run workflow** 手动运行。
- job 固定运行在 `ubuntu-24.04`（兼容固定的 Playwright 1.54.1），会安装固定版本 Node 依赖与 Playwright Chromium、拉取 `redis:7.4-alpine`，依次运行协议套件、Node 客户端矩阵、tunnel、浏览器矩阵和 Redis classic 混合集群。
- 无论成功或失败都会上传 `tests/interop/.tmp/` 结果 artifact（保留 14 天）；Redis 容器在测试结束后清理。

## 非目标与明确不做的功能

- 不实现 WebTransport、Engine.IO v3 / EIO3（`allowEIO3`、parser-v3）、JSONP、Socket.IO v2，也不运行 EIO v3 协议套件。
- 不实现 dynamic namespaces（正则或函数 `ParentNamespace`）、`cleanupEmptyChildNamespaces`。
- 不实现 Redis sharded adapter、`SSUBSCRIBE`/`SPUBLISH`、`ClusterAdapter`/`ClusterAdapterWithHeartbeat`。
- 不提供 `serveClient` 静态资源托管与 cookie 行为（`Cookie=true` 拒绝）。
- 不提供已废弃 `allSockets`、`socket.send`/`socket.write`、Node `volatile`/`compress` 修饰符、自定义 Redis parser、强类型泛型事件映射层、房间元数据事件或 registry 专用 metrics/DI/options-binding 框架；不提供 `broadcast`/`compress`/`volatile` 的 C# 修饰符 API。
- 不包含本地 C# 项目的兼容、互操作或迁移：不引用未启用的本地旧 C# registry/SDTU 重构项目或 `../scoket.io-client` 作为构建/测试依赖或对端；不提供 C# `SocketIOClient` 4.0.5 或 `TunnelProxy` 互操作测试，也不重写 registry 业务逻辑。
- 不包含 SignalR、uWebSockets `attachApp`、Node cluster IPC、OS 特定 API 或付费/云服务；NuGet 发布通过 GitHub Actions 手动作业与 Trusted Publishing 完成（见 `docs/RELEASING.md`），不做自动触发发布或自动版本递增。

## 运行与运维说明

### Sticky sessions

多节点 Redis classic 部署中，HTTP long-polling 会话有节点本地状态。负载均衡器必须为 polling 请求（以及 polling 升级前的握手）启用 sticky sessions（例如按源 IP 或 cookie 粘滞），否则后续轮询可能落到其他节点并因未知 sid 收到 400。Redis 适配器只负责跨节点房间/广播/ACK/serverSideEmit/fetch，不提供 HTTP 会话粘滞。仅 WebSocket 的场景可减少该风险，但混合 polling/upgrade 集群仍需 sticky sessions。

### CORS 注意

- 只有匹配 Socket.IO path 的 polling/handshake 与 WebSocket upgrade 响应应用 CORS；非目标路径不添加 CORS 头。
- `Origin = false` 不输出 CORS 头，跨域浏览器 polling 会被拦截。
- `Origin = "*"` 搭配 `Credentials = true` 时响应头与 Node fixture 对齐，但浏览器会拒绝带凭证的通配符请求；带 `withCredentials: true` 的前端应配置明确 origin 数组并设置 `Credentials = true`。
- origin 数组的 preflight 与响应头（含 `Vary: Origin`）已验证；WebSocket 不受浏览器 CORS 预检约束，但仍输出对应握手的 CORS 响应头以保持 Node 对齐。

### 安全、鉴权与 Redis 信任边界

- 不内置鉴权或 cookie；使用 `server.Use` / `namespace.Use` 中间件检查 `socket.Handshake.Auth`、`Headers`、`Query` 并以 `SocketIoMiddlewareException` 拒绝连接。
- 默认不记录 auth payload、headers 或 secret；`ISocketIoDiagnostics` 钩子不包含敏感负载。
- 假设 Redis 位于受信网络（本地或密码配置），不假设 Redis TLS；生产环境请自行隔离 Redis 网络并配置访问控制。
- TLS 证书只来自配置的证书文件或 `X509Certificate2`，不依赖外部 TLS 库；仓库不包含硬编码 secret。

### TLS 证书

独立监听器在 `UseTls=true`/`Ssl=true` 或提供证书源时启用 HTTPS。可用 `Certificate`（调用方持有、须含私钥，宿主不释放），或 `CertificateFile`（PEM 时配合 `CertificateKeyFile`，或 PKCS#12/PFX），或 `PfxFile`（配合 `CertificatePassword`）。`CertificateFile` 与 `PfxFile` 互斥；`CertificateKeyFile` 需要 `CertificateFile` 且不能与 `PfxFile` 同用。证书在每次 `StartAsync`/`RebindAsync`/`RestartAsync` 重新加载；文件不存在或缺少私钥会明确失败。附加到 ASP.NET Core 管道时由宿主的 Kestrel/HTTPS 配置处理 TLS。

### 关闭语义与清理

- 附加宿主模式：`server.CloseAsync()` 以 `"server shutting down"` 关闭所有 socket、adapter 与 Engine.IO，但不停止 ASP.NET Core 宿主管道；如需停止宿主由宿主自身完成。
- 独立监听器模式：`server.CloseAsync()` 只关闭 Socket.IO，监听器继续运行；使用 `host.StopAsync()` 或 `await using`/`DisposeAsync()` 停止监听器、关闭活动连接并释放端口。`StopAsync()` 不关闭被托管的 `SocketIoServer`。
- 优雅停机：先停止客户端连接，再关闭 server 与 standalone host，最后释放 Redis 连接（`ConnectionMultiplexer.Dispose()`）；关闭时清理 pending ACK、超时定时器、adapter 订阅与 socket 房间。
- 测试 harness 清理：TestHost 在 SIGTERM 后移除 ready file 并释放端口；Redis 脚本仅删除自己管理的 `socketio-test-redis-<port>` 容器；浏览器 harness 关闭 browser、context、page server 与 TestHost；`tests/interop/node_modules` 由开发者保留，脚本不会删除或修改固定依赖。
