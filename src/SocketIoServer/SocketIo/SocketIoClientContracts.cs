using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Resolves static Socket.IO namespaces for the <see cref="SocketIoClient"/> bridge.
/// Dynamic namespaces are intentionally unsupported.
/// </summary>
public interface ISocketIoClientNamespaceRegistry
{
    /// <summary>
    /// Looks up a registered static namespace handler.
    /// </summary>
    /// <param name="namespace">Namespace name such as <c>/</c> or <c>/sdtus</c>.</param>
    /// <param name="handler">Registered handler when found.</param>
    /// <returns><see langword="true"/> when the namespace is registered.</returns>
    bool TryGetNamespace(string @namespace, out ISocketIoClientNamespaceHandler? handler);
}

/// <summary>
/// Default thread-safe registry of static Socket.IO namespaces. Namespaces are normalized to start
/// with <c>/</c> (for example <c>sdtus</c> registers as <c>/sdtus</c>).
/// </summary>
public sealed class SocketIoClientNamespaceRegistry : ISocketIoClientNamespaceRegistry
{
    private readonly object _gate = new();
    private readonly Dictionary<string, ISocketIoClientNamespaceHandler> _handlers = new(StringComparer.Ordinal);

    /// <summary>Creates an empty namespace registry.</summary>
    public SocketIoClientNamespaceRegistry()
    {
    }

    /// <summary>Creates a namespace registry pre-populated with handlers.</summary>
    /// <param name="handlers">Static namespace handlers.</param>
    public SocketIoClientNamespaceRegistry(IEnumerable<ISocketIoClientNamespaceHandler> handlers)
    {
        ArgumentNullException.ThrowIfNull(handlers);
        foreach (var handler in handlers)
        {
            Register(handler);
        }
    }

    /// <summary>Registered normalized namespace names (<c>/</c>, <c>/sdtus</c>, ...).</summary>
    public IReadOnlyCollection<string> Namespaces
    {
        get
        {
            lock (_gate)
            {
                return _handlers.Keys.ToArray();
            }
        }
    }

    /// <summary>Registers or replaces a static namespace handler.</summary>
    /// <param name="handler">Namespace handler whose <see cref="ISocketIoClientNamespaceHandler.Name"/> is normalized.</param>
    /// <returns>This registry for fluent registration.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="handler"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException">The namespace name is empty or invalid.</exception>
    public SocketIoClientNamespaceRegistry Register(ISocketIoClientNamespaceHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        if (string.IsNullOrWhiteSpace(handler.Name))
        {
            throw new ArgumentException("Namespace name must be a non-empty string.", nameof(handler));
        }

        var name = NormalizeNamespace(handler.Name);
        if (!SocketIoParser.IsValidNamespace(name))
        {
            throw new ArgumentException($"Invalid namespace '{handler.Name}'.", nameof(handler));
        }

        lock (_gate)
        {
            _handlers[name] = handler;
        }

        return this;
    }

    /// <inheritdoc />
    public bool TryGetNamespace(string @namespace, out ISocketIoClientNamespaceHandler? handler)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            handler = null;
            return false;
        }

        var name = NormalizeNamespace(@namespace);
        lock (_gate)
        {
            return _handlers.TryGetValue(name, out handler);
        }
    }

    /// <summary>
    /// Normalizes a namespace name to start with <c>/</c>; a null or empty value maps to the root
    /// namespace <c>/</c>.
    /// </summary>
    /// <param name="namespace">Namespace name.</param>
    /// <returns>Normalized namespace name.</returns>
    public static string NormalizeNamespace(string? @namespace)
    {
        if (string.IsNullOrEmpty(@namespace))
        {
            return "/";
        }

        return @namespace[0] == '/' ? @namespace : "/" + @namespace;
    }
}

/// <summary>
/// Namespace-layer hook used by <see cref="SocketIoClient"/> for static namespace CONNECT,
/// packet routing and disconnect cleanup. Todo 17 implements this hook on the namespace/socket
/// lifecycle layer; the client bridge owns packet framing, socket id generation, CONNECT ack and
/// connect timeout.
/// </summary>
public interface ISocketIoClientNamespaceHandler
{
    /// <summary>Namespace name; normalized when registered.</summary>
    string Name { get; }

    /// <summary>
    /// Runs the namespace middleware/socket creation pipeline for a CONNECT request. The bridge has
    /// already generated <see cref="SocketIoClientConnectContext.SocketId"/> and
    /// <see cref="SocketIoClientConnectContext.Handshake"/>.
    /// </summary>
    /// <param name="context">CONNECT context.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Accepted socket or middleware rejection.</returns>
    Task<SocketIoClientConnectResult> ConnectAsync(
        SocketIoClientConnectContext context,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Invoked after the bridge wrote the CONNECT acknowledgement, matching Node's ordering where
    /// the connection event fires after <c>socket._onconnect()</c>.
    /// </summary>
    /// <param name="client">Client bridge.</param>
    /// <param name="socket">Connected namespace socket.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task OnSocketConnectedAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        CancellationToken cancellationToken = default);

    /// <summary>Handles a non-CONNECT, non-DISCONNECT packet for a connected namespace socket.</summary>
    /// <param name="client">Client bridge.</param>
    /// <param name="socket">Target namespace socket.</param>
    /// <param name="packet">Decoded packet with reconstructed binary values.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task HandlePacketAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        SocketIoDecodedPacket packet,
        CancellationToken cancellationToken = default);

    /// <summary>Notifies the namespace that a connected socket closed.</summary>
    /// <param name="client">Client bridge.</param>
    /// <param name="socket">Closed namespace socket.</param>
    /// <param name="reason">Node-compatible disconnect reason.</param>
    /// <param name="description">Optional close description.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        string reason,
        string? description,
        CancellationToken cancellationToken = default);

    /// <summary>
    /// Cleans up a socket whose middleware completed after the client connection closed. The socket
    /// was never acknowledged or registered as connected.
    /// </summary>
    /// <param name="client">Client bridge.</param>
    /// <param name="socket">Socket returned by a late <see cref="ConnectAsync"/> completion.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task AbandonConnectAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        CancellationToken cancellationToken = default);
}

/// <summary>Context passed to <see cref="ISocketIoClientNamespaceHandler.ConnectAsync"/>.</summary>
public sealed class SocketIoClientConnectContext
{
    /// <summary>Creates a CONNECT context.</summary>
    /// <param name="client">Client bridge.</param>
    /// <param name="namespace">Normalized namespace name.</param>
    /// <param name="socketId">Bridge-generated socket identifier.</param>
    /// <param name="handshake">Handshake metadata including the CONNECT auth payload.</param>
    public SocketIoClientConnectContext(
        SocketIoClient client,
        string @namespace,
        string socketId,
        SocketIoHandshake handshake)
    {
        Client = client ?? throw new ArgumentNullException(nameof(client));
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            throw new ArgumentException("Namespace must be a non-empty string.", nameof(@namespace));
        }

        if (string.IsNullOrWhiteSpace(socketId))
        {
            throw new ArgumentException("Socket id must be a non-empty string.", nameof(socketId));
        }

        Namespace = @namespace;
        SocketId = socketId;
        Handshake = handshake ?? throw new ArgumentNullException(nameof(handshake));
    }

    /// <summary>Client bridge handling the CONNECT.</summary>
    public SocketIoClient Client { get; }

    /// <summary>Normalized namespace name.</summary>
    public string Namespace { get; }

    /// <summary>Generated Socket.IO socket id.</summary>
    public string SocketId { get; }

    /// <summary>Handshake metadata including the CONNECT auth payload.</summary>
    public SocketIoHandshake Handshake { get; }
}

/// <summary>Result of namespace CONNECT handling returned to the client bridge.</summary>
public sealed class SocketIoClientConnectResult
{
    private SocketIoClientConnectResult(SocketIoSocket? socket, SocketIoMiddlewareException? error)
    {
        Socket = socket;
        Error = error;
    }

    /// <summary>Whether the namespace accepted the connection.</summary>
    public bool IsAccepted => Error is null;

    /// <summary>Connected socket instance when <see cref="IsAccepted"/> is <see langword="true"/>.</summary>
    public SocketIoSocket? Socket { get; }

    /// <summary>Middleware error when rejected.</summary>
    public SocketIoMiddlewareException? Error { get; }

    /// <summary>Accepts a CONNECT with the created socket.</summary>
    /// <param name="socket">Socket instance created by the namespace layer.</param>
    /// <returns>Accepted result.</returns>
    public static SocketIoClientConnectResult Accept(SocketIoSocket socket) =>
        new(socket ?? throw new ArgumentNullException(nameof(socket)), null);

    /// <summary>Rejects a CONNECT with a middleware error.</summary>
    /// <param name="error">Middleware error.</param>
    /// <returns>Rejected result.</returns>
    public static SocketIoClientConnectResult Reject(SocketIoMiddlewareException error) =>
        new(null, error ?? throw new ArgumentNullException(nameof(error)));

    /// <summary>Rejects a CONNECT with a message and optional structured data.</summary>
    /// <param name="message">Error message.</param>
    /// <param name="data">Optional structured error data.</param>
    /// <returns>Rejected result.</returns>
    public static SocketIoClientConnectResult Reject(string message, JsonNode? data = null) =>
        new(null, new SocketIoMiddlewareException(message, data));
}

/// <summary>
/// Connected namespace/socket pair tracked by <see cref="SocketIoClient"/>.
/// </summary>
public sealed class SocketIoClientNamespaceConnection
{
    internal SocketIoClientNamespaceConnection(
        ISocketIoClientNamespaceHandler handler,
        string @namespace,
        string socketId,
        SocketIoSocket socket,
        SocketIoHandshake handshake)
    {
        Handler = handler;
        Namespace = @namespace;
        SocketId = socketId;
        Socket = socket;
        Handshake = handshake;
    }

    internal ISocketIoClientNamespaceHandler Handler { get; }

    /// <summary>Normalized namespace name.</summary>
    public string Namespace { get; }

    /// <summary>Socket.IO socket identifier.</summary>
    public string SocketId { get; }

    /// <summary>Connected namespace socket.</summary>
    public SocketIoSocket Socket { get; }

    /// <summary>Handshake metadata captured for this namespace socket.</summary>
    public SocketIoHandshake Handshake { get; }
}
