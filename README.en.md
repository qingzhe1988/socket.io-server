# socket.io-service

#### Description
A socket.io server protocol layer rewritten in C#. This repository provides a **reusable socket.io server library** with a self-built Engine.IO v4 and Socket.IO v5 protocol stack, plus built-in cross-node MsgPack codec support. The entire protocol layer is **fully self-contained with zero external dependencies** (no NuGet packages, no internal abstraction libraries).

Key features:

- Engine.IO v4 protocol: connection, packet framing, heartbeat, upgrade, etc.
- Socket.IO v5 protocol: namespaces, events, ack callbacks, etc.
- Cross-node MsgPack codec for multi-instance server broadcast.
- Zero external dependencies, ready to use out of the box.

#### Software Architecture

```
src/SocketIoService/
├── EngineIo/    # Engine.IO v4 protocol layer (connection, packet, packet types)
├── SocketIo/    # Socket.IO v5 protocol layer (session, packet, server, ack registry)
├── Metrics/     # Runtime metrics
└── MsgPack/     # Cross-node MsgPack codec
```

Namespaces are uniformly `Queeny.Registry.Protocol.*` (EngineIo / SocketIo / Metrics / MsgPack), cross-referenced internally via `using`.

#### Installation

1.  Requirements: .NET 10 SDK.
2.  Build: `dotnet build SocketIoService.slnx`.
3.  Reference: use `<ProjectReference>` or link the produced `SocketIoService.dll`.

#### Instructions

1.  After referencing the `SocketIoService` project, use server types such as `Queeny.Registry.Protocol.SocketIo.SocketIoServer`.
2.  This library is a pure protocol layer without a transport (HTTP/WebSocket server) binding; the host application is responsible for wiring it up.

#### Contribution

1.  Fork the repository
2.  Create Feat_xxx branch
3.  Commit your code
4.  Create Pull Request

#### Gitee Feature

1.  You can use Readme\_XXX.md to support different languages, such as Readme\_en.md, Readme\_zh.md
2.  Gitee blog [blog.gitee.com](https://blog.gitee.com)
3.  Explore open source project [https://gitee.com/explore](https://gitee.com/explore)
4.  The most valuable open source project [GVP](https://gitee.com/gvp)
5.  The manual of Gitee [https://gitee.com/help](https://gitee.com/help)
6.  The most popular members  [https://gitee.com/gitee-stars/](https://gitee.com/gitee-stars/)
