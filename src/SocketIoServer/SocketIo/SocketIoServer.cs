// Socket.IO 服务端 — 命名空间管理、连接接入、事件分发
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Socket.IO 服务端核心：管理 namespace、处理连接、事件路由。
/// </summary>
public partial class SocketIoServer : ISocketIoClientNamespaceRegistry
{
    /// <summary>已连接的 Engine.IO 连接（sid -> 连接）</summary>
    private readonly Dictionary<string, EngineIoConnection> _connections = new();

    /// <summary>默认命名空间</summary>
    public const string DefaultNamespace = "/";

    private readonly object _namespacesGate = new();
    private readonly Dictionary<string, SocketIoNamespace> _namespaces = new(StringComparer.Ordinal);
    private readonly SocketIoServerOptions _options;
    private readonly SocketIoNamespace _rootNamespace;

    /// <summary>Creates a server with default options.</summary>
    public SocketIoServer()
        : this(new SocketIoServerOptions())
    {
    }

    /// <summary>Creates a server with explicit options.</summary>
    /// <param name="options">Server options supplying adapter factory, time source and diagnostics.</param>
    public SocketIoServer(SocketIoServerOptions options)
    {
        _options = (options ?? throw new ArgumentNullException(nameof(options))).Validate();
        _rootNamespace = new SocketIoNamespace(DefaultNamespace, _options);
        _namespaces[DefaultNamespace] = _rootNamespace;
    }

    /// <summary>Server options used by this instance and its namespaces.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Root (<c>/</c>) namespace.</summary>
    public SocketIoNamespace Sockets => _rootNamespace;

    /// <summary>Returns or creates a static namespace normalized to start with <c>/</c>.</summary>
    /// <param name="name">Namespace name such as <c>/</c> or <c>/sdtus</c>.</param>
    public SocketIoNamespace Of(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        var normalized = SocketIoClientNamespaceRegistry.NormalizeNamespace(name);
        if (!SocketIoParser.IsValidNamespace(normalized))
        {
            throw new ArgumentException($"Invalid namespace '{name}'.", nameof(name));
        }

        lock (_namespacesGate)
        {
            if (_namespaces.TryGetValue(normalized, out var existing))
            {
                return existing;
            }

            var created = new SocketIoNamespace(normalized, _options);
            _namespaces[normalized] = created;
            return created;
        }
    }

    /// <summary>Registers middleware on the root namespace only.</summary>
    /// <param name="middleware">Middleware executed for root namespace CONNECT requests.</param>
    public void Use(SocketIoMiddleware middleware) => Sockets.Use(middleware);

    /// <inheritdoc />
    public bool TryGetNamespace(string @namespace, out ISocketIoClientNamespaceHandler? handler)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            handler = null;
            return false;
        }

        var normalized = SocketIoClientNamespaceRegistry.NormalizeNamespace(@namespace);
        lock (_namespacesGate)
        {
            if (_namespaces.TryGetValue(normalized, out var found))
            {
                handler = found;
                return true;
            }
        }

        handler = null;
        return false;
    }

    // TODO: OnConnection(EngineIoConnection conn) — 处理新连接接入
    // TODO: OnPacket(EngineIoConnection conn, SocketIoPacket packet) — 解析并分发事件
    // TODO: On(string eventName, Func<...> handler) — 注册事件处理器
    // TODO: SendEvent(string sid, string eventName, object[] args) — 发送事件到指定连接
    // TODO: BroadcastToNamespace(string ns, string eventName, object[] args) — 向命名空间广播
}
