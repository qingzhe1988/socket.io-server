# socket.io-server

[![NuGet](https://img.shields.io/nuget/v/Qingzhe1988.SocketIoServer?label=NuGet)](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer)
[![CI](https://github.com/qingzhe1988/socket.io-server/actions/workflows/ci.yml/badge.svg)](https://github.com/qingzhe1988/socket.io-server/actions/workflows/ci.yml)
[![License](https://img.shields.io/badge/license-MulanPSL--2.0-blue.svg)](LICENSE)

A .NET 10 Socket.IO server implementation with Engine.IO v4 (WebSocket, HTTP long-polling, polling-to-WebSocket upgrade), the Socket.IO v5 application layer, a Redis classic adapter wire-compatible with `@socket.io/redis-adapter` 8.1.0/8.3.0, and ASP.NET Core 10 middleware plus a standalone HTTP/HTTPS listener host.

The core project `SocketIoServer` has zero third-party NuGet dependencies. `SocketIoServer.AspNetCore` uses only `FrameworkReference Microsoft.AspNetCore.App`, and `SocketIoServer.Redis` isolates its `StackExchange.Redis 3.6.0` reference. Namespaces follow the `SocketIo.Protocol.*` convention. The implementation is verified by the official Engine.IO v4 (25/25) and Socket.IO v5 (32/32) protocol suites, a Node client matrix, a Playwright Chromium browser matrix, and a Docker Redis mixed-cluster matrix. Local C# sibling projects are out of compatibility and interop scope.

## NuGet packages

Targets `net10.0`; current release version `1.2.1`:

| Package | Description |
| --- | --- |
| [`Qingzhe1988.SocketIoServer`](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer) | Core Engine.IO v4 / Socket.IO v5 server, in-memory adapter, and MsgPack/Redis DTOs; zero third-party dependencies |
| [`Qingzhe1988.SocketIoServer.AspNetCore`](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer.AspNetCore) | ASP.NET Core 10 `UseSocketIo` middleware and `SocketIoStandaloneHost` HTTP/HTTPS listener |
| [`Qingzhe1988.SocketIoServer.Redis`](https://www.nuget.org/packages/Qingzhe1988.SocketIoServer.Redis) | Redis classic adapter wire-compatible with `@socket.io/redis-adapter` 8.1.0/8.3.0 (depends on `StackExchange.Redis` 3.6.0) |

```bash
dotnet add package Qingzhe1988.SocketIoServer
dotnet add package Qingzhe1988.SocketIoServer.AspNetCore
dotnet add package Qingzhe1988.SocketIoServer.Redis
```

This is an unofficial, independent community implementation and is not affiliated with or endorsed by the Socket.IO project; package IDs use the `Qingzhe1988.` prefix to avoid claiming generic names. Each package includes `README.nuget.md`, `LICENSE` (Mulan Permissive Software License v2), and XML documentation, and produces `.snupkg` symbol packages. NuGet metadata is maintained in `src/Directory.Build.props` and the project files. The repository uses GitHub as the canonical source and automatically mirrors to Gitee via `.github/workflows/mirror-to-gitee.yml`; publishing uses GitHub Actions Trusted Publishing (`.github/workflows/publish-nuget.yml`) without storing a long-lived NuGet API key. See [`CHANGELOG.md`](CHANGELOG.md) for release notes and [`docs/RELEASING.md`](docs/RELEASING.md) for the full release process (versioning, Trusted Publishing, tags and releases).

## Architecture and projects

```
SocketIoServer.slnx
├── src/
│   ├── SocketIoServer/                    # core net10.0, zero PackageReference
│   │   ├── EngineIo/                      # Engine.IO v4: codec, handshake routing/validation/CORS, polling, WebSocket, upgrade, connection/heartbeat, server/session
│   │   ├── SocketIo/                      # Socket.IO v5: packet codec, binary reconstruction, client bridge, namespace/socket, middleware, events/acks, broadcast, serverSideEmit, server lifecycle
│   │   ├── Adapters/                      # IAdapter contract, InMemoryAdapter, local rooms/sids views
│   │   ├── MsgPack/                       # notepack.io compatible codec and Redis DTOs
│   │   ├── Options/                       # SocketIoServerOptions, SocketIoCorsOptions and validation
│   │   ├── Abstractions/                  # value model, HTTP/WS abstractions, handshake, event/ack contexts
│   │   ├── Diagnostics/                   # ISocketIoDiagnostics and NoOpSocketIoDiagnostics
│   │   └── Metrics/                       # RegistryMetrics (legacy only; new EngineIo/SocketIo paths do not couple to it statically)
│   ├── SocketIoServer.AspNetCore/         # host net10.0, FrameworkReference Microsoft.AspNetCore.App
│   │   ├── UseSocketIo middleware         # mounts polling + WebSocket upgrade per path, aligns Kestrel body limit
│   │   ├── SocketIoStandaloneHost         # standalone HTTP/HTTPS listener, TLS, bind/rebind/pause/restart lifecycle
│   │   └── HostOptionsObservability       # CORS reuse and engine observability
│   └── SocketIoServer.Redis/              # Redis classic adapter, isolated StackExchange.Redis 3.6.0 reference
├── tests/
│   ├── SocketIoServer.Tests/              # xunit 2.9.3: unit, integration, contract, host, Redis, regression and docs-check
│   ├── SocketIoServer.TestHost/           # configurable scenario host for scenario, protocol-suite and Redis modes
│   └── interop/                           # pinned-version Node interop harness, official protocol suites, browser and Docker Redis scripts
├── docs/DESIGN.md
└── scripts/verify-project-boundaries.sh
```

Namespaces: core `SocketIo.Protocol.{EngineIo,SocketIo,Adapters,MsgPack,Options,Abstractions,Diagnostics,Metrics}`; host `SocketIo.Protocol.AspNetCore`; Redis `SocketIo.Protocol.Redis`.

Data flow: clients connect over HTTP polling or WebSocket to `UseSocketIo`/`SocketIoStandaloneHost`. The host maps requests to `EngineIoServer`, which bridges through `SocketIoClient` to static `SocketIoNamespace` and `SocketIoSocket` instances, and rooms and broadcasts are distributed through `IAdapter` (`InMemoryAdapter` or `RedisClassicAdapter`).

## Supported features

### Engine.IO v4.1 (EIO=4)

- Transports: WebSocket (text and binary frames, fragmentation reassembly, close handshake), HTTP long-polling (GET/POST, `\x1e` payload separator, base64 `b` binary, 400/408/413 responses), and polling-to-WebSocket upgrade (`2probe`/`3probe`/`6`/`5`, `upgradeTimeout`, `allowUpgrades`, duplicate or already-upgraded sid rejection).
- Handshake: open payload `{sid,upgrades,pingInterval,pingTimeout,maxPayload}`; path normalization and trailing slash, query validation, error codes 0-5, CORS header generation.
- Heartbeat: server ping, pong or any-packet refresh, `pingTimeout` closes with `"ping timeout"`, `connectTimeout`, injectable `TimeProvider`.
- Limits and options: `MaxHttpBufferSize` supports 262144, 100000000 (1e8), 104857600 and `null` for Infinity/unbounded; `HttpRequestBodyTimeout` (408), `MaxBufferedChunks` (413); `InitialPacket` sends a custom Engine.IO message after open, `AllowRequest`/async `AllowRequestAsync` run only for new handshakes and can return `EngineIoHandshakeError.Forbidden(...)`; `EngineIoServer.Use` adds an `EngineIoMiddleware` handshake middleware chain; `HttpCompression` compresses polling responses of at least 1024 bytes with gzip/deflate according to `Accept-Encoding`, and `PerMessageDeflate` enables Kestrel WebSocket permessage-deflate negotiation.
- Observability: `Engine.ClientsCount`, `ConnectionOpened`/`ConnectionClosed`/`ConnectionError` events, `connection_error` diagnostics, `socket.Conn.RemoteAddress` and `socket.Conn.Packet`.

### Socket.IO v5

- Codec: packet types 0-6, text and binary attachments, placeholder reconstruction/deconstruction, multi-attachment limits, payload validation, empty ACK, malformed packet parse error close.
- Namespaces: static root `/` and `Of(name)`; `server.Sockets` is the root namespace; dynamic namespaces are not supported.
- Middleware: `server.Use` and `namespace.Use` async middleware with `next()`, `next(null)`, `next(error)`, thrown exceptions and rejections, CONNECT_ERROR `{message,data}`.
- Handshake and socket: `Handshake` exposes `Auth`, `Headers`, `Query`, `Address`, `Issued`, `Url`, `Secure`, `Xdomain`; `SocketIoSocket` exposes `Id`, `Data`, `Rooms`, `Connected`, `Recovered`, `PrivateSessionId`, `Conn`.
- Events and middleware: `On`/`Once`/`Off`/`RemoveAllListeners`/`Listeners`/`ListenerCount`/`OnAny`/`PrependAny`/`OffAny`/`ListenersAny`; outgoing `OnAnyOutgoing`/`PrependAnyOutgoing`/`OffAnyOutgoing`/`ListenersAnyOutgoing`; `socket.use` inbound event middleware (errors go to `error` without dispatch or auto-ACK); `connection`/`connect`/`disconnecting`/`disconnect`/`error` with Node disconnect reason strings; reserved events rejected, unknown events ignored; JSON and binary events; bidirectional ACK callback invoked once; `EmitAsync`, `SendAsync`/`WriteAsync` (`message` event); `EmitWithAckAsync` and Node-style lowercase `emitWithAck` alias (timeout error `"operation has timed out"`, returns `SocketIoAckResult` with `IsSuccess`/`Args`/`TimedOut`/`Error`).
- Rooms and broadcast: `JoinAsync`/`LeaveAsync`, automatic socket id room; server/namespace/socket-level `To`/`In`/`Except`/`Local`/`Timeout` broadcast operators (socket-level excludes the sender); `EmitAsync` returns bool; `EmitWithAckAsync` and `emitWithAck` aggregation, partial responses and timeout cleanup; `FetchSocketsAsync` returns local/remote sockets; `DisconnectSocketsAsync(close)`; `SocketsJoinAsync`/`SocketsLeaveAsync` join or leave matching sockets; safe `server.Sockets.Sockets` snapshot; local read-only `adapter.Rooms`/`adapter.Sids` views and `ServerCountAsync`.
- Connection state recovery: `ConnectionStateRecovery` (`MaxDisconnectionDuration` defaults to `120000` ms, `SkipMiddlewares` defaults to `true`) uses `SessionAwareAdapter` by default; `pid`/`offset` in CONNECT auth restores socket id, rooms, data and replays missed events, with expiry cleanup and middleware skipping.
- Server coordination: `ServerSideEmitAsync`, `ServerSideEmitWithAckAsync`, `OnServerSideEvent` (`On` is a compatibility alias); JSON args, local self-exclusion, timeout and cleanup.
- Lifecycle: `SetAdapter` replaces adapters at runtime; `CloseAsync` closes sockets (reason `"server shutting down"`), adapters and Engine.IO.

### Redis classic adapter

- Factory: `RedisClassicAdapterFactory.Create(pubClient, subClient, options)` returns `Func<SocketIoNamespace, IAdapter>`, passed to `SocketIoServerOptions.AdapterFactory` or `server.SetAdapter(...)`.
- Wire compatibility: `@socket.io/redis-adapter` 8.1.0/8.3.0 mixed clusters; channels and pattern subscriptions, 6-character uid, JSON/msgpack hybrid (first byte `0x7b` detection), RequestType 0-9, binary broadcast, fetchSockets response handshake sanitization, broadcast ACK client count and per-client ACK, serverCount (`PUBSUB NUMSUB`), timeout/ACK cleanup, reconnect and close.
- Options: `Key` defaults to `"socket.io"`; `RequestsTimeout` defaults to `5000`; `PublishOnSpecificResponseChannel` defaults to `false` (including Node RequestType 6 fixed shared responseChannel behavior); `TimeProvider` defaults to `TimeProvider.System`.
- Compatibility points: custom keys, ioredis `keyPrefix` (Redis pub/sub channels remain unprefixed), both response-channel modes and mixed modes.
- Serialization: default notepack parser only; no public custom parser option.

### ASP.NET Core 10 host

- Middleware: call `app.UseSocketIo(server[, pathOverride])` after `app.UseWebSockets()`; it handles only polling GET/POST and WebSocket upgrades matching the path and passes other HTTP routes and WebSocket upgrades through unchanged; multiple Socket.IO servers/paths can coexist in one pipeline; matching requests align Kestrel `IHttpMaxRequestBodySizeFeature` with `MaxHttpBufferSize` (up to 100MB or unbounded).
- Standalone listener: `SocketIoStandaloneHost.StartAsync(server, options, cancellationToken)`; configurable `Host`/`Address`/`Port`/`Path`, port 0 reported via `BoundAddress`/`BoundPort`; supports HTTP/HTTPS, `StartAsync`/`StopAsync`/`RebindAsync`/`PauseAsync`/`RestartAsync`/`DisposeAsync`, with observable `State`/`IsRunning`/`LastError`; unmatched paths return 404.
- CORS: reuses core preflight/response header logic, supports `Origin = false`, `"*"`, origin string or string array, plus `Methods`, `AllowedHeaders`, `Credentials`; non-target paths receive no CORS headers.
- Observability: `Engine.ClientsCount`, `connection_error`, connection lifecycle events, `ISocketIoDiagnostics` hooks; auth, headers and secrets are not logged by default.

## Usage examples

### ASP.NET Core middleware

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

### Standalone HTTP/HTTPS listener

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
        // HTTPS examples (choose one):
        // UseTls = true,
        // CertificateFile = "/path/to/server.pem",
        // CertificateKeyFile = "/path/to/server.key",
        // Or PfxFile = "/path/to/server.pfx", CertificatePassword = "secret",
    });

Console.WriteLine(host.BoundAddress); // e.g. http://127.0.0.1:54321

// Stops the listener and releases the port; does not close the server.
await host.StopAsync();
```

### Redis classic adapter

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

// Runtime replacement is also supported: server.SetAdapter(adapterFactory);
```

### Namespaces, events, rooms and ACKs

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

// Single-socket ACK with timeout (approved C# async API)
var ack = await socket.EmitWithAckAsync("ping", new object?[] { 1 }, 5000);
if (ack.IsSuccess && ack.Args.Count > 0)
{
    Console.WriteLine(ack.Args[0]);
}

// Room broadcast and broadcast ACK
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

// FetchSockets and remote disconnect
var sockets = await server.To("online").FetchSocketsAsync();
foreach (var remote in sockets)
{
    await remote.DisconnectAsync();
}

// Server-side events
server.OnServerSideEvent("sync", context => context.Ack(new object?[] { "ok" }));
await server.ServerSideEmitAsync("sync", new object?[] { "payload" });
```

## Configuration and options

### SocketIoServerOptions

| Option | Type | Default | Validation and behavior |
| --- | --- | --- | --- |
| `Path` | `string` | `"/socket.io/"` | Must start with `/`, no whitespace, query, fragment or control characters |
| `AddTrailingSlash` | `bool` | `true` | Normalized path strips trailing `/` then re-adds it when enabled |
| `Transports` | `IReadOnlyList<string>` | `["polling", "websocket"]` | Only `"polling"` and `"websocket"` allowed; non-empty, no duplicates |
| `AllowUpgrades` | `bool` | `true` | Whether polling may upgrade to WebSocket |
| `MaxHttpBufferSize` | `long?` | `1000000` | `null` means Infinity/unbounded; non-null must be > 0; 262144, 100000000 and 104857600 verified; over-limit returns 413 |
| `PingInterval` | `int` | `25000` | Milliseconds, must be > 0 |
| `PingTimeout` | `int` | `20000` | Milliseconds, must be > 0 |
| `UpgradeTimeout` | `int` | `10000` | Milliseconds, must be > 0 |
| `ConnectTimeout` | `int` | `45000` | Milliseconds, must be > 0 |
| `HttpRequestBodyTimeout` | `int` | `30000` | Milliseconds, must be > 0; timeout returns 408 |
| `MaxBufferedChunks` | `int` | `10000` | Must be > 0; exceeding buffer limit returns 413 |
| `HttpCompression` | `bool` | `true` | Compresses polling 200 responses of at least 1024 bytes with gzip/deflate per `Accept-Encoding`, setting `Content-Encoding`/`Vary` |
| `PerMessageDeflate` | `bool` | `false` | Enables ASP.NET Core/Kestrel WebSocket permessage-deflate negotiation (client must offer the extension) |
| `AllowRequest` | `Func<EngineIoHttpRequest, EngineIoHandshakeError?>?` | `null` | Runs only for new handshakes; return null to allow or `EngineIoHandshakeError.Forbidden(message)` to reject (403); exceptions become Forbidden |
| `AllowRequestAsync` | `Func<EngineIoHttpRequest, CancellationToken, ValueTask<EngineIoHandshakeError?>>?` | `null` | Async handshake authorization after synchronous validation/`AllowRequest` and before `EngineIoMiddleware` |
| `InitialPacket` | `string?` | `null` | Engine.IO message data sent after the open handshake |
| `ConnectionStateRecovery` | `ConnectionStateRecoveryOptions?` | `null` | Enables connection state recovery; without `AdapterFactory` uses `SessionAwareAdapter` |
| `Cookie` | `bool` | `false` | Only `false` accepted (no-op); `true` throws `ArgumentException` |
| `ServeClient` | `bool` | `false` | Only `false` accepted (no-op); `true` throws `ArgumentException`; default `false` intentionally deviates from Node default `true` |
| `Cors` | `SocketIoCorsOptions?` | `null` | `null` disables CORS; see table below |
| `AdapterFactory` | `Func<SocketIoNamespace, IAdapter>?` | `null` | `null` uses `InMemoryAdapter` (or `SessionAwareAdapter` when `ConnectionStateRecovery` is enabled); invoked once per namespace |
| `TimeProvider` | `TimeProvider` | `TimeProvider.System` | Cannot be null; injected into timers, timeouts and ACK cleanup |
| `Diagnostics` | `ISocketIoDiagnostics` | `NoOpSocketIoDiagnostics.Instance` | Cannot be null; never logs auth/headers/secrets by default |

### ConnectionStateRecoveryOptions

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `MaxDisconnectionDuration` | `int` | `120000` | Maximum recoverable disconnection duration in milliseconds; must be > 0 |
| `SkipMiddlewares` | `bool` | `true` | Skip namespace middleware when restoring a session |
| `MaxRetainedPackets` | `int` | `10000` | Maximum recent event packets retained for replay; oldest evicted first; must be > 0 |
| `MaxRetainedBytes` | `long` | `16777216` | Maximum estimated retained event payload bytes (16 MiB); oldest evicted first; oversized single packets are not retained; must be > 0 |
| `MaxRetainedSessions` | `int` | `10000` | Maximum disconnected sessions retained; oldest evicted first; must be > 0 |

### SocketIoCorsOptions

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `Origin` | `object?` | `"*"` | `false` disables CORS; non-empty string (including `"*"`) or non-empty string array; `true` is rejected |
| `Methods` | `IReadOnlyList<string>` | `GET, HEAD, PUT, PATCH, POST, DELETE` | Preflight allowed methods, non-empty |
| `AllowedHeaders` | `IReadOnlyList<string>?` | `null` | `null` reflects request headers, matching Node `cors` |
| `Credentials` | `bool` | `false` | Whether to emit `Access-Control-Allow-Credentials: true` |

### RedisClassicAdapterOptions

| Option | Type | Default | Validation and behavior |
| --- | --- | --- | --- |
| `Key` | `string` | `"socket.io"` | Non-empty and not whitespace only |
| `RequestsTimeout` | `int` | `5000` | Milliseconds, must be > 0 |
| `PublishOnSpecificResponseChannel` | `bool` | `false` | When `true`, responses go to the uid-specific response channel; RequestType 6 stays on the shared responseChannel per Node behavior |
| `TimeProvider` | `TimeProvider` | `TimeProvider.System` | Cannot be null |

### SocketIoStandaloneHostOptions and TLS

| Option | Type | Default | Description |
| --- | --- | --- | --- |
| `Host` | `string` | `"127.0.0.1"` | Host name or IP literal to bind; ignored when `Address` is set |
| `Address` | `IPAddress?` | `null` | Explicit IPv4/IPv6 bind address overriding `Host` |
| `Port` | `int` | `0` | 0..65535; `0` selects an ephemeral port, discovered via `BoundPort`/`BoundAddress` |
| `Path` | `string?` | `null` | Listener path override; `null` uses the server normalized path |
| `UseTls` / `Ssl` | `bool` | `false` | Enables HTTPS/TLS; any configured certificate source also enables it |
| `Certificate` | `X509Certificate2?` | `null` | Caller-owned certificate (must include private key), not disposed by host |
| `CertificateFile` | `string?` | `null` | PEM (with `CertificateKeyFile`) or PKCS#12/PFX bundle; reloaded on every start/rebind |
| `CertificateKeyFile` | `string?` | `null` | PEM private key; requires `CertificateFile` and cannot be combined with `PfxFile` |
| `CertificatePassword` | `string?` | `null` | Password for PKCS#12 files |
| `PfxFile` | `string?` | `null` | PKCS#12 (`.pfx`/`.p12`); cannot be combined with `CertificateFile` |

## Intentional deviations

- `ServeClient` defaults to `false`, an intentional non-Node default (Node defaults to `true`); static client asset serving is not provided.
- `Cookie = true` and `ServeClient = true` are rejected with clear `ArgumentException` messages; only `false` is accepted as a no-op, with no silent divergence.
- Real compression: `HttpCompression` defaults to enabled (1024-byte threshold, gzip preferred then deflate, using `System.IO.Compression`); `PerMessageDeflate` defaults to `false` and lets Kestrel negotiate permessage-deflate when enabled.
- `AllowRequest` is a synchronous C# authorization delegate and `AllowRequestAsync` is its asynchronous counterpart; `EngineIoServer.Use(EngineIoMiddleware)` registers a single-execution handshake middleware chain in order; `InitialPacket` is sent after open like Node; `ConnectionStateRecovery` defaults to `MaxDisconnectionDuration=120000` and `SkipMiddlewares=true`, and custom adapters can implement `IConnectionStateRecoveryAdapter`.
- Redis uses the default notepack parser only (with JSON first-byte `0x7b` hybrid detection); there is no public custom parser option.
- Both the approved `EmitWithAckAsync` API and Node-style lowercase `emitWithAck` alias are provided; both return `SocketIoAckResult`.
- `MaxHttpBufferSize = null` represents Node Infinity/unbounded semantics.
- Namespaces keep the `SocketIo.Protocol.*` convention and do not imply compatibility obligations to old C# consumers.

## Verified client and version matrix

- Protocol references: Node `socket.io` 4.8.4 and `engine.io` 6.6.13; official protocol suites pinned to `socketio/socket.io` commit `c239eb5d8945cee40a696a26e4aca00016f9565f`.
- Official protocol suites: Engine.IO v4 **25/25**, Socket.IO v5 **32/32**, total **57/57**, 0 pending and 0 skipped.
- `socket.io-client`: 4.4.1, 4.6.0, 4.6.1, 4.6.2, 4.7.0, 4.7.2, 4.8.1, 4.8.3, plus reference 4.8.4; `engine.io-client` 6.6.9.
- Paths and transports: `/`, `/SDTU`, `/socket.io`, `/socket-tunnel`, `/socket` (also `/sdtus` namespace and `/rpc`/`/LCCR_RPC`); websocket, polling, polling-to-upgrade.
- Node client interop matrix: 12 scenarios, 10 pinned client versions (9 socket.io-client versions plus engine.io-client 6.6.9), 565/565 tests passed; plus 2 auxiliary subjects (`node-behavior.json` fixture and raw HTTP wire).
- Tunnel stream scenario: 9 cases passed, covering two concurrent binary streams, bidirectional ACKs, 1901 bytes, 7 ACKs, 350ms withheld-ACK timeout returning `"operation has timed out"`, and cleanup.
- Redis mixed cluster: Node peers `socket.io` 4.6.1/4.8.1/4.8.4, `@socket.io/redis-adapter` 8.1.0/8.3.0, `ioredis` 5.3.1; 8/8 scenarios, 397/397 checks, 24/24 matrix cells (3 versions x 2 adapter versions x 4 response-channel modes), 0 skipped, using Docker `redis:7.4-alpine`.
- Browser: Playwright 1.54.1 Chromium, 26/26 scenarios passed, 25 captured response-header evidence records; `withCredentials: true`, WS-first, polling-only, polling upgrade, plus `origin:false`, `"*"`+credentials, origin array, and custom methods/headers.

## Performance comparison

Local microbenchmark, memory and stress results comparing this .NET server with Node.js `socket.io` 4.8.4 over WebSocket echo and room broadcast workloads are in [`docs/PERFORMANCE.md`](docs/PERFORMANCE.md). After the 1.1.0 P0 + byte-first text pipeline changes, .NET led in this run on handshake, concurrent 64B/4KiB/64KiB text and binary echo, 64-client broadcast, and sustained stress echo/broadcast (1.5x–3.3x); single-client echo throughput was slightly lower than Node (2568 vs 2759 ops/s, p50 0.206 vs 0.188 ms). RSS peaks were lower than Node except 32-client 64B echo (roughly tied; .NET 109–156 MB vs Node 131–204 MB), and 4KiB/64KiB text echo GC allocation dropped ~68%–69% versus the previous build. Results are single-machine and sensitive to client contention, system load and platform (see `benchmarks/results/benchmark-latest.json`). Reproduce with `npm ci --prefix tests/interop && node benchmarks/run-benchmarks.mjs` (`--server csharp|node|both`, `--trials N` supported).

## Build, test and prerequisites

### Environment prerequisites

- .NET SDK 10.0.401 (verifier requires major >= 10)
- Node >= 20 (verified v24.18.0)
- npm >= 9 (verified 11.16.0)
- Docker 29.3.0 (CLI and daemon reachable), pinned image `redis:7.4-alpine`; scripts pull it when missing, and no local `redis-server` is required
- Playwright 1.54.1 Chromium (run `npm ci --prefix tests/interop`, then `tests/interop/node_modules/.bin/playwright install chromium`)
- Redis tests listen on `127.0.0.1:6399` by default, overridable with `SOCKETIO_TEST_REDIS_PORT`; container name is `socketio-test-redis-<port>`

### Commands

```bash
# Build, xunit tests, docs-check and project boundary verification
dotnet build SocketIoServer.slnx
dotnet test tests/SocketIoServer.Tests
dotnet test tests/SocketIoServer.Tests --filter Category=Docs
bash scripts/verify-project-boundaries.sh

# Install pinned Node dependencies and verify prerequisites
npm ci --prefix tests/interop
node tests/interop/verify-prereqs.mjs
tests/interop/node_modules/.bin/playwright install chromium

# Interop and protocol suites
node tests/interop/protocol-suites/run-all.mjs
node tests/interop/clients/run-all.mjs
node tests/interop/tunnel-stream.mjs
node tests/interop/browser/run-browser.mjs

# Redis classic mixed-cluster matrix (Docker, default port 6399)
bash tests/interop/scripts/redis-up.sh && node tests/interop/redis-cluster/run-all.mjs; code=$?; bash tests/interop/scripts/redis-down.sh; exit $code
```

TestHost can also run a single scenario, for example:

```bash
dotnet run --project tests/SocketIoServer.TestHost -- --mode all --urls http://127.0.0.1:0 --ready-file /tmp/socketio-ready.txt
```

`node tests/interop/verify-prereqs.mjs` prints a JSON report and exits non-zero naming the exact missing prerequisite (Node, npm, .NET SDK, Docker, image, Chromium, vendored suite files, pinned npm dependencies). `npm test --prefix tests/interop` is equivalent to that prerequisite check.

### Optional interop CI (GitHub Actions)

Normal push / PR runs execute only the required `CI / build-test` check. The full interop suite is available as an opt-in `Interop CI` workflow (`.github/workflows/interop.yml`), not a required branch-protection check:

- Trigger it by adding the `ci:interop` label to a PR, or manually via GitHub **Actions → Interop CI → Run workflow**.
- The job is pinned to `ubuntu-24.04` (required by the pinned Playwright 1.54.1), installs pinned Node dependencies and Playwright Chromium, pulls `redis:7.4-alpine`, and runs the protocol suites, Node client matrix, tunnel, browser matrix and Redis classic mixed-cluster matrix in sequence.
- `tests/interop/.tmp/` result artifacts are uploaded on success or failure (retained for 14 days); the Redis container is cleaned up after the test run.

## Non-goals and dropped features

- No WebTransport, Engine.IO v3 / EIO3 (`allowEIO3`, parser-v3), JSONP or Socket.IO v2, and no EIO v3 protocol suite.
- No dynamic namespaces (regex or function `ParentNamespace`) or `cleanupEmptyChildNamespaces`.
- No Redis sharded adapter, `SSUBSCRIBE`/`SPUBLISH`, `ClusterAdapter` or `ClusterAdapterWithHeartbeat`.
- No `serveClient` static asset serving or cookie behavior (`Cookie=true` rejected).
- No deprecated `allSockets`, `socket.send`/`socket.write`, Node `volatile`/`compress` modifiers, custom Redis parser, typed generic event-map layer, room metadata events, or registry-specific metrics/DI/options-binding framework; no C# modifier API for `broadcast`/`compress`/`volatile`.
- No local C# project compatibility, interop or migration: no references to inactive local C# registry/SDTU refactor projects or `../scoket.io-client` as build/test dependencies or peers; no C# `SocketIOClient` 4.0.5 or `TunnelProxy` interop tests, and no registry business logic rewrite.
- No SignalR, uWebSockets `attachApp`, Node cluster IPC, OS-specific APIs or paid/cloud services; NuGet publishing is available via the manual GitHub Actions Trusted Publishing workflow (see `docs/RELEASING.md`), with no automatic/tag-triggered release or automatic version bumping.

## Operational notes

### Sticky sessions

In multi-node Redis classic deployments, HTTP long-polling sessions have node-local state. The load balancer must enable sticky sessions (for example source-IP or cookie affinity) for polling requests and the pre-upgrade handshake; otherwise subsequent polls may hit another node and receive 400 for an unknown sid. The Redis adapter handles cross-node rooms, broadcasts, ACKs, serverSideEmit and fetch only; it does not provide HTTP session stickiness. WebSocket-only deployments reduce the risk, but mixed polling/upgrade clusters still require sticky sessions.

### CORS caveats

- CORS applies only to polling/handshake requests and WebSocket upgrade responses matching the Socket.IO path; non-target paths receive no CORS headers.
- `Origin = false` emits no CORS headers, so cross-origin browser polling is blocked.
- `Origin = "*"` with `Credentials = true` matches the Node fixture headers, but browsers reject credentialed wildcard requests; frontends using `withCredentials: true` should configure an explicit origin array and set `Credentials = true`.
- Origin-array preflight and response headers (including `Vary: Origin`) are verified; WebSocket is not subject to browser CORS preflight, but matching handshake CORS response headers are still emitted for Node parity.

### Security, auth and Redis trust boundary

- No built-in authentication or cookies; use `server.Use` / `namespace.Use` middleware to inspect `socket.Handshake.Auth`, `Headers`, `Query` and reject with `SocketIoMiddlewareException`.
- Auth payloads, headers and secrets are not logged by default; `ISocketIoDiagnostics` hooks carry no sensitive payloads.
- Redis is assumed to run on a trusted network (local or password-configured); Redis TLS is not assumed. Isolate the Redis network and configure access control in production.
- TLS certificates come only from configured certificate files or `X509Certificate2`; no external TLS library is required, and the repo contains no hardcoded secrets.

### TLS certificates

The standalone listener enables HTTPS when `UseTls=true`/`Ssl=true` or any certificate source is configured. Use `Certificate` (caller-owned, must include a private key, not disposed by host), or `CertificateFile` (PEM with `CertificateKeyFile`, or PKCS#12/PFX), or `PfxFile` (with `CertificatePassword`). `CertificateFile` and `PfxFile` are mutually exclusive; `CertificateKeyFile` requires `CertificateFile` and cannot be combined with `PfxFile`. Certificates reload on each `StartAsync`/`RebindAsync`/`RestartAsync`; missing files or private keys fail clearly. When attached to an ASP.NET Core pipeline, TLS is handled by the host Kestrel/HTTPS configuration.

### Shutdown semantics and cleanup

- Attached host mode: `server.CloseAsync()` closes all sockets with `"server shutting down"`, adapters and Engine.IO, but does not stop the ASP.NET Core host pipeline; stop the host through its own lifecycle.
- Standalone listener mode: `server.CloseAsync()` closes Socket.IO only and leaves the listener running; use `host.StopAsync()` or `await using`/`DisposeAsync()` to stop the listener, close active connections and release the port. `StopAsync()` does not close the hosted `SocketIoServer`.
- Graceful shutdown: stop client connections first, then close the server and standalone host, and finally release Redis clients (`ConnectionMultiplexer.Dispose()`); shutdown cleans pending ACKs, timeout timers, adapter subscriptions and socket rooms.
- Test harness cleanup: TestHost removes its ready file and releases the port on SIGTERM; Redis scripts remove only their own managed `socketio-test-redis-<port>` container; the browser harness closes the browser, contexts, page servers and TestHost; `tests/interop/node_modules` is kept by the developer and scripts do not delete or modify pinned dependencies.
