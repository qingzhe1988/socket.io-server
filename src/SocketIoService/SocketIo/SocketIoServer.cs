// Socket.IO 服务端 — 命名空间管理、连接接入、事件分发
using Queeny.Registry.Protocol.EngineIo;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Socket.IO 服务端核心：管理 namespace、处理连接、事件路由。
/// </summary>
public class SocketIoServer
{
    /// <summary>已连接的 Engine.IO 连接（sid -> 连接）</summary>
    private readonly Dictionary<string, EngineIoConnection> _connections = new();

    /// <summary>默认命名空间</summary>
    public const string DefaultNamespace = "/";

    // TODO: 构造函数接受配置（pingInterval、pingTimeout 等）
    // TODO: OnConnection(EngineIoConnection conn) — 处理新连接接入
    // TODO: OnPacket(EngineIoConnection conn, SocketIoPacket packet) — 解析并分发事件
    // TODO: On(string eventName, Func<...> handler) — 注册事件处理器
    // TODO: SendEvent(string sid, string eventName, object[] args) — 发送事件到指定连接
    // TODO: BroadcastToNamespace(string ns, string eventName, object[] args) — 向命名空间广播
}
