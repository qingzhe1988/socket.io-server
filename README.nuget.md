# Qingzhe1988.SocketIoServer

An unofficial community .NET 10 Socket.IO server implementation with Engine.IO v4 transports and Socket.IO v5 application semantics, plus ASP.NET Core 10 hosting and a Redis classic adapter. This project is not affiliated with or endorsed by the Socket.IO project.

## Packages

| Package | Description |
| --- | --- |
| `Qingzhe1988.SocketIoServer` | Core Engine.IO v4 / Socket.IO v5 server, in-memory adapter, and MsgPack/Redis wire DTOs. Zero third-party dependencies. |
| `Qingzhe1988.SocketIoServer.AspNetCore` | ASP.NET Core 10 `UseSocketIo` middleware and `SocketIoStandaloneHost` HTTP/HTTPS listener with TLS. |
| `Qingzhe1988.SocketIoServer.Redis` | Redis classic adapter wire-compatible with `@socket.io/redis-adapter` 8.1.0/8.3.0 mixed clusters (depends on `StackExchange.Redis` 3.6.0). |

Target framework: `net10.0` (.NET 10). `Qingzhe1988.SocketIoServer.AspNetCore` requires the `Microsoft.AspNetCore.App` shared framework. Package IDs use the `Qingzhe1988.` prefix to avoid claiming generic names.

## Installation

```bash
dotnet add package Qingzhe1988.SocketIoServer
dotnet add package Qingzhe1988.SocketIoServer.AspNetCore
dotnet add package Qingzhe1988.SocketIoServer.Redis
```

## Quick start

ASP.NET Core middleware:

```csharp
using Microsoft.AspNetCore.Builder;
using SocketIo.Protocol.AspNetCore;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

var server = new SocketIoServer(new SocketIoServerOptions
{
    Path = "/socket.io/",
    Cors = new SocketIoCorsOptions { Origin = "*" },
});

server.OnConnection(socket =>
{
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
await app.RunAsync();
```

Redis classic adapter (`Qingzhe1988.SocketIoServer.Redis`):

```csharp
using SocketIo.Protocol.Options;
using SocketIo.Protocol.Redis;
using SocketIo.Protocol.SocketIo;
using StackExchange.Redis;

var pub = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");
var sub = await ConnectionMultiplexer.ConnectAsync("127.0.0.1:6379");
var adapterFactory = RedisClassicAdapterFactory.Create(pub, sub, new RedisClassicAdapterOptions());

var server = new SocketIoServer(new SocketIoServerOptions { AdapterFactory = adapterFactory });
```

## Supported scope

- Engine.IO v4.1 over WebSocket, HTTP long-polling, and polling-to-WebSocket upgrade with Node-parity handshake, heartbeat, limits (`MaxHttpBufferSize`, `null` = Infinity), path routing, errors, CORS, `allowRequest` (`AllowRequest`/`AllowRequestAsync`), Engine.IO handshake middleware (`EngineIoServer.Use`), `initialPacket` (`InitialPacket`), gzip/deflate polling compression, and WebSocket permessage-deflate.
- Socket.IO v5 static namespaces, middleware (`CONNECT_ERROR`), JSON/binary events and ACKs, timeout emits, rooms, broadcasts, broadcast ACKs, `fetchSockets`, `serverSideEmit`/`serverSideEmitWithAck`, runtime `SetAdapter`, connection state recovery (`ConnectionStateRecovery`/`SessionAwareAdapter`, bounded retained packets/bytes/sessions), `socket.use`, any-event hooks (`PrependAny`/`OnAnyOutgoing`/`ListenersAnyOutgoing`), socket-level broadcast operators, `SocketsJoinAsync`/`SocketsLeaveAsync`, `SendAsync`/`WriteAsync`, and lowercase `emitWithAck`.
- Redis classic adapter wire-compatible with Node `@socket.io/redis-adapter` 8.1.0/8.3.0 mixed clusters.
- ASP.NET Core 10 path-scoped middleware, Kestrel body-limit alignment, and standalone HTTP/HTTPS listener host.

Intentional notes: `ServeClient` defaults to `false` (Node defaults to `true`); `Cookie = true` and `ServeClient = true` are rejected; `HttpCompression` compresses polling responses of at least 1024 bytes with gzip/deflate and `PerMessageDeflate` enables WebSocket permessage-deflate; `ConnectionStateRecovery` defaults to a 120000 ms window with middleware skipping enabled; the Redis classic adapter uses the default notepack parser only.

## Requirements and compatibility

- .NET 10 (`net10.0`).
- Verified against official Engine.IO v4 (25/25) and Socket.IO v5 (32/32) protocol suites; Node `socket.io-client` 4.4.1, 4.6.0, 4.6.1, 4.6.2, 4.7.0, 4.7.2, 4.8.1, 4.8.3, and 4.8.4; `engine.io-client` 6.6.9; Node peers with `@socket.io/redis-adapter` 8.1.0/8.3.0; and Playwright Chromium browser CORS/withCredentials tests.
- Multi-node polling deployments require sticky sessions at the load balancer.

## Documentation and license

- Full documentation (Chinese): <https://github.com/qingzhe1988/socket.io-server/blob/master/README.md>
- Full documentation (English): <https://github.com/qingzhe1988/socket.io-server/blob/master/README.en.md>
- Design document: <https://github.com/qingzhe1988/socket.io-server/blob/master/docs/DESIGN.md>
- Performance comparison vs Node.js socket.io 4.8.4: <https://github.com/qingzhe1988/socket.io-server/blob/master/docs/PERFORMANCE.md>
- Changelog: <https://github.com/qingzhe1988/socket.io-server/blob/master/CHANGELOG.md>
- Releasing process: <https://github.com/qingzhe1988/socket.io-server/blob/master/docs/RELEASING.md>
- License: Mulan Permissive Software License v2 (MulanPSL-2.0); see the `LICENSE` file in this package or the repository.
