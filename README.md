# socket.io-service

#### 介绍
socket.io 服务端协议层，采用 C# 重写。本仓库提供一个**可复用的 socket.io 服务端类库**，自研实现了 Engine.IO v4 与 Socket.IO v5 协议栈，并内置跨节点 MsgPack 编解码能力。整个协议层**完全自包含，零外部依赖**（不依赖任何 NuGet 包或其他内部抽象库）。

核心特性：

- Engine.IO v4 协议：连接、分包、心跳、升级等。
- Socket.IO v5 协议：命名空间、事件、ack 回调等。
- 跨节点 MsgPack 编解码：用于服务端多实例间的消息广播。
- 零外部依赖，开箱即用。

#### 软件架构

```
src/SocketIoService/
├── EngineIo/    # Engine.IO v4 协议层（连接、报文、报文类型）
├── SocketIo/    # Socket.IO v5 协议层（会话、报文、服务端、ack 注册表）
├── Metrics/     # 运行指标统计
└── MsgPack/     # 跨节点 MsgPack 编解码器
```

命名空间统一为 `Queeny.Registry.Protocol.*`（EngineIo / SocketIo / Metrics / MsgPack），内部通过 `using` 相互引用。

#### 安装教程

1.  环境要求：.NET 10 SDK。
2.  构建：`dotnet build SocketIoService.slnx`。
3.  引用：在其他项目中通过 `<ProjectReference>` 或直接引用生成的 `SocketIoService.dll`。

#### 使用说明

1.  引用 `SocketIoService` 项目后，直接使用 `Queeny.Registry.Protocol.SocketIo.SocketIoServer` 等服务端类型。
2.  该库为纯协议层，不含传输层（HTTP/WebSocket 服务器）绑定，由宿主应用负责接入。

#### 参与贡献

1.  Fork 本仓库
2.  新建 Feat_xxx 分支
3.  提交代码
4.  新建 Pull Request

#### 特技

1.  使用 Readme\_XXX.md 来支持不同的语言，例如 Readme\_en.md, Readme\_zh.md
2.  Gitee 官方博客 [blog.gitee.com](https://blog.gitee.com)
3.  你可以 [https://gitee.com/explore](https://gitee.com/explore) 这个地址来了解 Gitee 上的优秀开源项目
4.  [GVP](https://gitee.com/gvp) 全称是 Gitee 最有价值开源项目，是综合评定出的优秀开源项目
5.  Gitee 官方提供的使用手册 [https://gitee.com/help](https://gitee.com/help)
6.  Gitee 封面人物是一档用来展示 Gitee 会员风采的栏目 [https://gitee.com/gitee-stars/](https://gitee.com/gitee-stars/)
