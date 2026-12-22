using System.Buffers;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.SocketIo;

/// <summary>
/// Socket.IO client bridge for one Engine.IO connection: decodes Socket.IO text/binary frames,
/// handles static namespace CONNECT (ack <c>40{"sid":"..."}</c>, unknown namespace
/// <c>CONNECT_ERROR "Invalid namespace"</c>), multiplexes namespace sockets and enforces
/// <see cref="SocketIoServerOptions.ConnectTimeout"/> using the injected <see cref="TimeProvider"/>.
/// </summary>
/// <remarks>
/// <para>
/// Inbound Engine.IO <c>message</c> packets feed a per-connection <see cref="BinaryReconstructor"/>
/// (backed by <see cref="SocketIoParser"/>); reconstructed packets are routed to the namespace layer
/// through <see cref="ISocketIoClientNamespaceHandler"/>. Outbound CONNECT/CONNECT_ERROR packets are
/// encoded with <see cref="SocketIoPacket.Encode"/>, while events/acks use
/// <see cref="BinaryEncoder"/> and emit ordered text header + raw binary Engine.IO message frames.
/// </para>
/// <para>
/// Socket ids are independently generated 20-character URL-safe ids (never the Engine.IO sid) and are
/// distinct across namespaces of the same connection. The connect timeout timer is created with the
/// injected <see cref="TimeProvider"/> and disposed on the first successful namespace connect or on
/// close, so no real timers are used and no timers leak. Transport close/error, parse errors and
/// server-forced closes clean up all namespace sockets, the binary reconstructor and the timer.
/// </para>
/// </remarks>
public sealed class SocketIoClient : IAsyncDisposable
{
    /// <summary>Node Socket.IO CONNECT_ERROR message for an unregistered static namespace.</summary>
    public const string InvalidNamespaceMessage = "Invalid namespace";

    /// <summary>Node Socket.IO disconnect reason when the server closes the client.</summary>
    public const string ForcedServerCloseReason = "forced server close";

    /// <summary>Node Socket.IO disconnect reason for a client namespace DISCONNECT packet.</summary>
    public const string ClientNamespaceDisconnectReason = "client namespace disconnect";

    private readonly object _gate = new();
    private readonly EngineIoConnection _connection;
    private readonly SocketIoServerOptions _options;
    private readonly ISocketIoClientNamespaceRegistry _namespaces;
    private readonly SocketIoHandshake _handshakeTemplate;
    private readonly BinaryReconstructor _reconstructor = new();
    private readonly Dictionary<string, SocketIoClientNamespaceConnection> _connectionsByNamespace =
        new(StringComparer.Ordinal);
    private readonly Dictionary<string, SocketIoClientNamespaceConnection> _connectionsBySocketId =
        new(StringComparer.Ordinal);
    private readonly HashSet<string> _pendingSocketIds = new(StringComparer.Ordinal);
    private readonly HashSet<string> _connectingNamespaces = new(StringComparer.Ordinal);
    private readonly TaskCompletionSource _shutdownCompletion =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly CancellationTokenSource _closeCts = new();
    private readonly Func<EngineIoPacket, Task> _messageHandler;
    private readonly Func<ReadOnlyMemory<byte>, Task> _utf8MessageHandler;
    private readonly Action<string, string?> _closedHandler;
    private ITimer? _connectTimer;
    private int _closeCtsDisposed;
    private bool _closed;
    private string? _closeReason;
    private string? _closeDescription;

    /// <summary>Creates a bridge wired to an Engine.IO connection, options, namespace registry and optional handshake metadata.</summary>
    /// <param name="connection">Engine.IO connection whose message/close events are observed.</param>
    /// <param name="options">Server options supplying connect timeout and time source.</param>
    /// <param name="namespaces">Static namespace registry.</param>
    /// <param name="handshakeMetadata">
    /// Optional base handshake metadata (headers/query/url/secure/xdomain/address) captured from the
    /// Engine.IO handshake request. <see cref="SocketIoHandshake.Auth"/> is populated per CONNECT packet.
    /// </param>
    public SocketIoClient(
        EngineIoConnection connection,
        SocketIoServerOptions options,
        ISocketIoClientNamespaceRegistry namespaces,
        SocketIoHandshake? handshakeMetadata = null)
    {
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _namespaces = namespaces ?? throw new ArgumentNullException(nameof(namespaces));
        _handshakeTemplate = handshakeMetadata ?? new SocketIoHandshake
        {
            Address = connection.RemoteAddress ?? string.Empty,
        };

        _messageHandler = HandleEngineIoMessageAsync;
        _utf8MessageHandler = HandleEngineIoUtf8MessageAsync;
        _closedHandler = HandleConnectionClosed;
        _connection.OnMessagePacket += _messageHandler;
        _connection.OnMessageUtf8 += _utf8MessageHandler;
        _connection.Closed += _closedHandler;

        if (_connection.IsClosed)
        {
            HandleConnectionClosed(
                _connection.CloseReason ?? "forced close",
                _connection.CloseDescription);
            return;
        }

        lock (_gate)
        {
            if (!_closed)
            {
                _connectTimer = _options.TimeProvider.CreateTimer(
                    ConnectTimeoutElapsed,
                    this,
                    TimeSpan.FromMilliseconds(_options.ConnectTimeout),
                    Timeout.InfiniteTimeSpan);
            }
        }
    }

    /// <summary>Creates a bridge using the options carried by the Engine.IO connection.</summary>
    /// <param name="connection">Engine.IO connection whose message/close events are observed.</param>
    /// <param name="namespaces">Static namespace registry.</param>
    /// <param name="handshakeMetadata">Optional base handshake metadata.</param>
    public SocketIoClient(
        EngineIoConnection connection,
        ISocketIoClientNamespaceRegistry namespaces,
        SocketIoHandshake? handshakeMetadata = null)
        : this(
            connection,
            connection?.Options ?? throw new ArgumentNullException(nameof(connection)),
            namespaces,
            handshakeMetadata)
    {
    }

    /// <summary>
    /// Creates a bridge whose handshake template is hydrated from the originating Engine.IO HTTP
    /// request (headers normalized to lower-case, URL query parameters and secure/xdomain flags).
    /// </summary>
    /// <param name="connection">Engine.IO connection whose message/close events are observed.</param>
    /// <param name="options">Server options supplying connect timeout and time source.</param>
    /// <param name="namespaces">Static namespace registry.</param>
    /// <param name="request">Engine.IO handshake request metadata.</param>
    public SocketIoClient(
        EngineIoConnection connection,
        SocketIoServerOptions options,
        ISocketIoClientNamespaceRegistry namespaces,
        EngineIoHttpRequest request)
        : this(
            connection ?? throw new ArgumentNullException(nameof(connection)),
            options,
            namespaces,
            CreateHandshakeTemplate(request, connection))
    {
    }

    /// <summary>Engine.IO connection id (Node <c>client.id = conn.id</c>).</summary>
    public string Id => _connection.Sid;

    /// <summary>Underlying Engine.IO connection.</summary>
    public EngineIoConnection Connection => _connection;

    /// <summary>Server options used by this bridge.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Time source injected through the options.</summary>
    public TimeProvider TimeProvider => _options.TimeProvider;

    /// <summary>Whether the client is closed (transport close/error, parse error, timeout or server close).</summary>
    public bool IsClosed
    {
        get
        {
            lock (_gate)
            {
                return _closed;
            }
        }
    }

    /// <summary>Close reason once closed; otherwise <see langword="null"/>.</summary>
    public string? CloseReason
    {
        get
        {
            lock (_gate)
            {
                return _closeReason;
            }
        }
    }

    /// <summary>Optional close description once closed.</summary>
    public string? CloseDescription
    {
        get
        {
            lock (_gate)
            {
                return _closeDescription;
            }
        }
    }

    /// <summary>Completes after the connection closed and all namespace disconnect hooks finished.</summary>
    public Task ShutdownTask => _shutdownCompletion.Task;

    /// <summary>Snapshot of connected sockets keyed by socket id (Node <c>client.sockets</c> view).</summary>
    public IReadOnlyDictionary<string, SocketIoSocket> Sockets
    {
        get
        {
            lock (_gate)
            {
                var snapshot = new Dictionary<string, SocketIoSocket>(
                    _connectionsBySocketId.Count,
                    StringComparer.Ordinal);
                foreach (var pair in _connectionsBySocketId)
                {
                    snapshot[pair.Key] = pair.Value.Socket;
                }

                return snapshot;
            }
        }
    }

    /// <summary>Snapshot of connected sockets keyed by namespace name (Node <c>client.nsps</c> view).</summary>
    public IReadOnlyDictionary<string, SocketIoSocket> NamespaceSockets
    {
        get
        {
            lock (_gate)
            {
                var snapshot = new Dictionary<string, SocketIoSocket>(
                    _connectionsByNamespace.Count,
                    StringComparer.Ordinal);
                foreach (var pair in _connectionsByNamespace)
                {
                    snapshot[pair.Key] = pair.Value.Socket;
                }

                return snapshot;
            }
        }
    }

    /// <summary>Snapshot of connected namespace/socket bindings keyed by namespace name.</summary>
    public IReadOnlyDictionary<string, SocketIoClientNamespaceConnection> Connections
    {
        get
        {
            lock (_gate)
            {
                return new Dictionary<string, SocketIoClientNamespaceConnection>(
                    _connectionsByNamespace,
                    StringComparer.Ordinal);
            }
        }
    }

    /// <summary>Raised after the CONNECT acknowledgement is sent and the namespace connected hook completed.</summary>
    public event Action<SocketIoClientNamespaceConnection>? SocketConnected;

    /// <summary>Raised after a connected namespace socket is disconnected/cleaned up.</summary>
    public event Action<SocketIoClientNamespaceConnection, string, string?>? SocketDisconnected;

    /// <summary>Raised once after the client closed and namespace cleanup completed.</summary>
    public event Action<string, string?>? Closed;

    /// <summary>Returns the connected socket for a namespace, or <see langword="null"/> when not connected.</summary>
    /// <param name="namespace">Namespace name.</param>
    public SocketIoSocket? GetSocket(string @namespace)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            return null;
        }

        lock (_gate)
        {
            return _connectionsByNamespace.TryGetValue(
                SocketIoClientNamespaceRegistry.NormalizeNamespace(@namespace),
                out var connection)
                ? connection.Socket
                : null;
        }
    }

    /// <summary>Returns the socket id for a connected namespace, or <see langword="null"/> when not connected.</summary>
    /// <param name="namespace">Namespace name.</param>
    public string? GetSocketId(string @namespace)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            return null;
        }

        lock (_gate)
        {
            return _connectionsByNamespace.TryGetValue(
                SocketIoClientNamespaceRegistry.NormalizeNamespace(@namespace),
                out var connection)
                ? connection.SocketId
                : null;
        }
    }

    /// <summary>Returns the handshake captured for a connected namespace, or <see langword="null"/> when not connected.</summary>
    /// <param name="namespace">Namespace name.</param>
    public SocketIoHandshake? GetHandshake(string @namespace)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            return null;
        }

        lock (_gate)
        {
            return _connectionsByNamespace.TryGetValue(
                SocketIoClientNamespaceRegistry.NormalizeNamespace(@namespace),
                out var connection)
                ? connection.Handshake
                : null;
        }
    }

    /// <summary>
    /// Sends a Socket.IO packet whose payload is entirely encoded in <see cref="SocketIoPacket.Data"/>
    /// (CONNECT, DISCONNECT, CONNECT_ERROR, text EVENT/ACK). Binary packets with attachments must use
    /// <see cref="SendEncodedAsync"/>, <see cref="SendEventAsync"/> or <see cref="SendAckAsync"/>.
    /// </summary>
    /// <param name="packet">Packet to encode and send.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task SendPacketAsync(SocketIoPacket packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        cancellationToken.ThrowIfCancellationRequested();
        if (packet.Attachments != 0)
        {
            throw new ArgumentException(
                "Use SendEncodedAsync, SendEventAsync or SendAckAsync to send binary attachments.",
                nameof(packet));
        }

        if (IsClosed)
        {
            return;
        }

        var enginePacket = new EngineIoPacket(EngineIoPacketType.Message, packet.Encode());
        await _connection.SendFrameAsync(enginePacket).ConfigureAwait(false);
    }

    /// <summary>Sends a pre-encoded Socket.IO header followed by its binary attachments in wire order.</summary>
    /// <param name="encodedPacket">Encoded header and attachments.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task SendEncodedAsync(
        SocketIoEncodedPacket encodedPacket,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(encodedPacket);
        cancellationToken.ThrowIfCancellationRequested();

        if (IsClosed)
        {
            return Task.CompletedTask;
        }

        var headerTask = _connection.SendFrameAsync(
            new EngineIoPacket(EngineIoPacketType.Message, encodedPacket.Header));
        if (encodedPacket.Attachments.Count == 0)
        {
            return headerTask;
        }

        return SendAttachmentsAsync(encodedPacket, headerTask, cancellationToken);
    }

    private async Task SendAttachmentsAsync(
        SocketIoEncodedPacket encodedPacket,
        Task headerTask,
        CancellationToken cancellationToken)
    {
        await headerTask.ConfigureAwait(false);
        foreach (var attachment in encodedPacket.Attachments)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (IsClosed)
            {
                return;
            }

            await _connection.SendFrameAsync(
                new EngineIoPacket(EngineIoPacketType.Message, attachment)).ConfigureAwait(false);
        }
    }

    /// <summary>Encodes and sends an EVENT or BINARY_EVENT in the namespace.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="namespace">Target namespace; <c>/</c> is omitted on the wire.</param>
    /// <param name="id">Optional acknowledgement id.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task SendEventAsync(
        string eventName,
        object?[]? args = null,
        string @namespace = "/",
        int? id = null,
        CancellationToken cancellationToken = default) =>
        SendEventUtf8Async(eventName, args, @namespace, id, cancellationToken);

    internal Task SendEventUtf8Async(
        string eventName,
        object?[]? args,
        string @namespace,
        int? id,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (IsClosed)
        {
            return Task.CompletedTask;
        }

        if (SocketIoUtf8Encoder.TryEncodeEvent(
                eventName,
                args,
                @namespace,
                id,
                out var buffer,
                out var length))
        {
            return SendOwnedUtf8FrameAsync(buffer!, length);
        }

        var encoded = BinaryEncoder.EncodeEvent(eventName, args, @namespace, id);
        return SendEncodedAsync(encoded, cancellationToken);
    }

    /// <summary>Encodes and sends an ACK or BINARY_ACK in the namespace.</summary>
    /// <param name="args">Acknowledgement arguments in wire order.</param>
    /// <param name="namespace">Target namespace; <c>/</c> is omitted on the wire.</param>
    /// <param name="id">Acknowledgement id.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task SendAckAsync(
        object?[]? args = null,
        string @namespace = "/",
        int? id = null,
        CancellationToken cancellationToken = default) =>
        SendAckUtf8Async(args, @namespace, id, cancellationToken);

    internal Task SendAckUtf8Async(
        object?[]? args,
        string @namespace,
        int? id,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (IsClosed)
        {
            return Task.CompletedTask;
        }

        if (SocketIoUtf8Encoder.TryEncodeAck(args, @namespace, id, out var buffer, out var length))
        {
            return SendOwnedUtf8FrameAsync(buffer!, length);
        }

        var encoded = BinaryEncoder.EncodeAck(args, @namespace, id);
        return SendEncodedAsync(encoded, cancellationToken);
    }

    internal async Task SendOwnedUtf8FrameAsync(
        byte[] buffer,
        int length,
        CancellationToken cancellationToken = default)
    {
        try
        {
            await _connection
                .SendRawTextFrameAsync(buffer.AsMemory(0, length), cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>
    /// Closes the client and its Engine.IO connection using Node's <c>Client.close()</c> semantics:
    /// connected sockets are disconnected with <paramref name="reason"/> (default
    /// <c>"forced server close"</c>) and the transport is closed.
    /// </summary>
    /// <param name="reason">Disconnect reason for connected sockets.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task CloseAsync(
        string reason = ForcedServerCloseReason,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await CloseCoreAsync(reason).ConfigureAwait(false);
        await _shutdownCompletion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async ValueTask DisposeAsync()
    {
        if (!IsClosed)
        {
            await CloseCoreAsync(ForcedServerCloseReason).ConfigureAwait(false);
        }

        _connection.OnMessagePacket -= _messageHandler;
        _connection.OnMessageUtf8 -= _utf8MessageHandler;
        _connection.Closed -= _closedHandler;
        await _shutdownCompletion.Task.ConfigureAwait(false);
        DisposeCloseCts();
    }

    private async Task HandleEngineIoMessageAsync(EngineIoPacket packet)
    {
        if (packet.Type != EngineIoPacketType.Message)
        {
            return;
        }

        SocketIoDecodedPacket? decoded;
        try
        {
            lock (_gate)
            {
                if (_closed)
                {
                    return;
                }

                decoded = _reconstructor.Add(packet);
            }
        }
        catch (SocketIoParseException)
        {
            await HandleParseErrorAsync().ConfigureAwait(false);
            return;
        }

        if (decoded is null)
        {
            return;
        }

        await HandleDecodedPacketAsync(decoded).ConfigureAwait(false);
    }

    private async Task HandleEngineIoUtf8MessageAsync(ReadOnlyMemory<byte> socketIoFrame)
    {
        SocketIoDecodedPacket? decoded;
        try
        {
            lock (_gate)
            {
                if (_closed)
                {
                    return;
                }

                decoded = _reconstructor.AddUtf8(socketIoFrame);
            }
        }
        catch (SocketIoParseException)
        {
            await HandleParseErrorAsync().ConfigureAwait(false);
            return;
        }

        if (decoded is null)
        {
            return;
        }

        await HandleDecodedPacketAsync(decoded).ConfigureAwait(false);
    }

    private async Task HandleDecodedPacketAsync(SocketIoDecodedPacket decoded)
    {
        if (IsClosed)
        {
            return;
        }

        if (decoded.Type == SocketIoPacketType.ConnectError)
        {
            await CloseCoreAsync(ForcedServerCloseReason).ConfigureAwait(false);
            return;
        }

        if (decoded.Type == SocketIoPacketType.Connect)
        {
            await HandleConnectAsync(decoded).ConfigureAwait(false);
            return;
        }

        var @namespace = SocketIoClientNamespaceRegistry.NormalizeNamespace(decoded.Namespace);
        SocketIoClientNamespaceConnection? connection;
        lock (_gate)
        {
            if (_closed)
            {
                return;
            }

            _connectionsByNamespace.TryGetValue(@namespace, out connection);
        }

        if (connection is null)
        {
            // Node Client.ondecoded closes on packets for unknown/unconnected namespaces.
            await CloseCoreAsync(ForcedServerCloseReason).ConfigureAwait(false);
            return;
        }

        if (decoded.Type == SocketIoPacketType.Disconnect)
        {
            await HandleClientNamespaceDisconnectAsync(connection).ConfigureAwait(false);
            return;
        }

        await connection.Handler
            .HandlePacketAsync(this, connection.Socket, decoded, CancellationToken.None)
            .ConfigureAwait(false);
    }

    private async Task HandleConnectAsync(SocketIoDecodedPacket packet)
    {
        var @namespace = SocketIoClientNamespaceRegistry.NormalizeNamespace(packet.Namespace);
        if (!_namespaces.TryGetNamespace(@namespace, out var handler) || handler is null)
        {
            await SendConnectErrorAsync(
                @namespace,
                new SocketIoMiddlewareException(InvalidNamespaceMessage)).ConfigureAwait(false);
            return;
        }

        var handshake = CreateHandshake(packet);
        string socketId;
        bool invalidState;
        lock (_gate)
        {
            if (_closed)
            {
                return;
            }

            invalidState = _connectionsByNamespace.ContainsKey(@namespace)
                || _connectingNamespaces.Contains(@namespace);
            if (invalidState)
            {
                socketId = string.Empty;
            }
            else
            {
                _connectingNamespaces.Add(@namespace);
                socketId = EngineIoSidGenerator.GenerateUniqueId(id =>
                    string.Equals(id, _connection.Sid, StringComparison.Ordinal)
                    || _connectionsBySocketId.ContainsKey(id)
                    || _pendingSocketIds.Contains(id));
                _pendingSocketIds.Add(socketId);
            }
        }

        if (invalidState)
        {
            // Node Client.ondecoded closes when a CONNECT targets an already connected namespace.
            await CloseCoreAsync(ForcedServerCloseReason).ConfigureAwait(false);
            return;
        }

        var context = new SocketIoClientConnectContext(this, @namespace, socketId, handshake);
        var connectToken = _closeCts.Token;
        Task<SocketIoClientConnectResult>? connectTask = null;
        SocketIoClientConnectResult result;
        try
        {
            connectTask = handler.ConnectAsync(context, connectToken)
                ?? throw new InvalidOperationException("Namespace handler returned a null connect task.");
            result = await connectTask.WaitAsync(connectToken).ConfigureAwait(false)
                ?? throw new InvalidOperationException("Namespace handler returned a null connect result.");
        }
        catch (OperationCanceledException) when (IsClosed || connectToken.IsCancellationRequested)
        {
            ClearPendingConnect(@namespace, socketId);
            ObserveLateConnect(handler, connectTask);
            return;
        }
        catch
        {
            ClearPendingConnect(@namespace, socketId);
            throw;
        }

        if (result.IsAccepted && result.Socket is not null)
        {
            var actualSocketId = string.IsNullOrEmpty(result.Socket.Id) ? socketId : result.Socket.Id;
            SocketIoClientNamespaceConnection? connection = null;
            lock (_gate)
            {
                _connectingNamespaces.Remove(@namespace);
                _pendingSocketIds.Remove(socketId);
                if (!_closed
                    && !_connectionsBySocketId.ContainsKey(actualSocketId)
                    && !_connectionsByNamespace.ContainsKey(@namespace))
                {
                    connection = new SocketIoClientNamespaceConnection(
                        handler,
                        @namespace,
                        actualSocketId,
                        result.Socket,
                        handshake);
                    _connectionsByNamespace[@namespace] = connection;
                    _connectionsBySocketId[actualSocketId] = connection;
                }
            }

            if (connection is null)
            {
                await AbandonConnectSafeAsync(handler, result.Socket).ConfigureAwait(false);
                return;
            }

            DisposeConnectTimer();
            foreach (var missedPacket in result.Socket.MissedPackets)
            {
                var data = missedPacket.Data;
                if (data.Length == 0 || data[0] is not string missedEvent)
                {
                    continue;
                }

                var missedArgs = data.Length > 1
                    ? data[1..]
                    : Array.Empty<object?>();
                await SendEventUtf8Async(
                        missedEvent,
                        missedArgs,
                        @namespace,
                        id: null,
                        CancellationToken.None)
                    .ConfigureAwait(false);
            }

            await SendConnectAckAsync(@namespace, actualSocketId, result.Socket.PrivateSessionId)
                .ConfigureAwait(false);
            await handler
                .OnSocketConnectedAsync(this, result.Socket, CancellationToken.None)
                .ConfigureAwait(false);
            bool stillConnected;
            lock (_gate)
            {
                stillConnected = _connectionsBySocketId.TryGetValue(socketId, out var current)
                    && ReferenceEquals(current, connection);
            }

            if (stillConnected)
            {
                SocketConnected?.Invoke(connection);
            }

            return;
        }

        ClearPendingConnect(@namespace, socketId);
        if (result.Error is not null && !IsClosed)
        {
            await SendConnectErrorAsync(@namespace, result.Error).ConfigureAwait(false);
        }
    }

    private async Task HandleClientNamespaceDisconnectAsync(SocketIoClientNamespaceConnection connection)
    {
        var removed = false;
        lock (_gate)
        {
            if (!_closed
                && _connectionsByNamespace.TryGetValue(connection.Namespace, out var current)
                && ReferenceEquals(current, connection))
            {
                _connectionsByNamespace.Remove(connection.Namespace);
                _connectionsBySocketId.Remove(connection.SocketId);
                removed = true;
            }
        }

        if (!removed)
        {
            return;
        }

        try
        {
            await connection.Handler
                .DisconnectAsync(
                    this,
                    connection.Socket,
                    ClientNamespaceDisconnectReason,
                    null,
                    CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Disconnect cleanup must not crash packet processing.
        }

        SocketDisconnected?.Invoke(connection, ClientNamespaceDisconnectReason, null);
    }

    private async Task HandleParseErrorAsync()
    {
        if (IsClosed)
        {
            return;
        }

        try
        {
            await _connection.HandleParseErrorAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Malformed Socket.IO input must never crash the server.
        }

        if (!IsClosed && _connection.IsClosed)
        {
            var reason = _connection.CloseReason ?? SocketIoParseException.DefaultCloseReason;
            var connections = TryBeginClose(reason, _connection.CloseDescription);
            if (connections is not null)
            {
                await CompleteClosedAsync(connections, reason, _connection.CloseDescription)
                    .ConfigureAwait(false);
            }
        }
    }

    private async Task CloseCoreAsync(string reason)
    {
        var connections = TryBeginClose(reason, null);
        if (connections is null)
        {
            await _shutdownCompletion.Task.ConfigureAwait(false);
            return;
        }

        try
        {
            await _connection.CloseAsync().ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Close is best-effort; state cleanup below still completes.
        }

        await CompleteClosedAsync(connections, reason, null).ConfigureAwait(false);
    }

    private void HandleConnectionClosed(string reason, string? description)
    {
        var connections = TryBeginClose(reason, description);
        if (connections is null)
        {
            return;
        }

        _ = CompleteClosedAsync(connections, reason, description);
    }

    private List<SocketIoClientNamespaceConnection>? TryBeginClose(string reason, string? description)
    {
        ITimer? timer;
        List<SocketIoClientNamespaceConnection> connections;
        lock (_gate)
        {
            if (_closed)
            {
                return null;
            }

            _closed = true;
            _closeReason = reason;
            _closeDescription = description;
            timer = _connectTimer;
            _connectTimer = null;
            _reconstructor.Reset();
            connections = _connectionsByNamespace.Values.ToList();
            _connectionsByNamespace.Clear();
            _connectionsBySocketId.Clear();
            _pendingSocketIds.Clear();
            _connectingNamespaces.Clear();
        }

        CancelCloseCts();
        timer?.Dispose();
        return connections;
    }

    private async Task CompleteClosedAsync(
        IReadOnlyList<SocketIoClientNamespaceConnection> connections,
        string reason,
        string? description)
    {
        var tasks = new List<Task>(connections.Count);
        foreach (var connection in connections)
        {
            try
            {
                var task = connection.Handler.DisconnectAsync(
                    this,
                    connection.Socket,
                    reason,
                    description,
                    CancellationToken.None);
                if (task is not null)
                {
                    tasks.Add(task);
                }
            }
            catch (Exception)
            {
                // A failing namespace cleanup hook must not block the remaining closures.
            }
        }

        if (tasks.Count > 0)
        {
            try
            {
                await Task.WhenAll(tasks).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Disconnect cleanup failures are best-effort and already isolated per task.
            }
        }

        foreach (var connection in connections)
        {
            try
            {
                SocketDisconnected?.Invoke(connection, reason, description);
            }
            catch (Exception)
            {
                // Event subscriber failures must not leave the shutdown task incomplete.
            }
        }

        try
        {
            Closed?.Invoke(reason, description);
        }
        catch (Exception)
        {
            // Event subscriber failures must not leave the shutdown task incomplete.
        }

        _shutdownCompletion.TrySetResult();
        DisposeCloseCts();
    }

    private void CancelCloseCts()
    {
        try
        {
            _closeCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
        catch (AggregateException)
        {
        }
    }

    private void DisposeCloseCts()
    {
        if (Interlocked.Exchange(ref _closeCtsDisposed, 1) != 0)
        {
            return;
        }

        try
        {
            _closeCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private void ObserveLateConnect(
        ISocketIoClientNamespaceHandler handler,
        Task<SocketIoClientConnectResult>? connectTask)
    {
        if (connectTask is null)
        {
            return;
        }

        if (connectTask.IsCompletedSuccessfully)
        {
            if (connectTask.Result is { IsAccepted: true, Socket: not null } lateResult)
            {
                _ = AbandonConnectSafeAsync(handler, lateResult.Socket);
            }

            return;
        }

        _ = ObserveLateConnectAsync(handler, connectTask);
    }

    private async Task ObserveLateConnectAsync(
        ISocketIoClientNamespaceHandler handler,
        Task<SocketIoClientConnectResult> connectTask)
    {
        try
        {
            var result = await connectTask.ConfigureAwait(false);
            if (result is { IsAccepted: true, Socket: not null })
            {
                await AbandonConnectSafeAsync(handler, result.Socket).ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            // Late completion/faults after cancellation are observed but must not surface as unobserved exceptions.
        }
    }

    private void ConnectTimeoutElapsed(object? state) =>
        ((SocketIoClient)state!).HandleConnectTimeout();

    private void HandleConnectTimeout()
    {
        lock (_gate)
        {
            if (_closed || _connectionsByNamespace.Count > 0)
            {
                return;
            }
        }

        _ = CloseCoreAsync(ForcedServerCloseReason);
    }

    private void DisposeConnectTimer()
    {
        ITimer? timer;
        lock (_gate)
        {
            timer = _connectTimer;
            _connectTimer = null;
        }

        timer?.Dispose();
    }

    private void ClearPendingConnect(string @namespace, string socketId)
    {
        lock (_gate)
        {
            _connectingNamespaces.Remove(@namespace);
            _pendingSocketIds.Remove(socketId);
        }
    }

    private SocketIoHandshake CreateHandshake(SocketIoDecodedPacket packet)
    {
        var auth = new JsonObject();
        if (packet.Payload is JsonObject jsonObject)
        {
            auth = (JsonObject)jsonObject.DeepClone();
        }
        else if (packet.Payload is not null)
        {
            auth = ProtocolValue.ToJsonObject(packet.Payload);
        }

        var template = _handshakeTemplate;
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var pair in template.Headers)
        {
            headers[pair.Key.ToLowerInvariant()] = pair.Value;
        }

        var query = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in template.Query)
        {
            query[pair.Key] = pair.Value;
        }

        return new SocketIoHandshake
        {
            Auth = auth,
            Headers = headers,
            Query = query,
            Address = string.IsNullOrEmpty(template.Address)
                ? _connection.RemoteAddress
                : template.Address,
            Issued = _options.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds(),
            Url = template.Url,
            Secure = template.Secure,
            Xdomain = template.Xdomain,
        };
    }

    private static SocketIoHandshake CreateHandshakeTemplate(
        EngineIoHttpRequest request,
        EngineIoConnection connection)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(connection);

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var pair in request.Headers)
        {
            headers[pair.Key.ToLowerInvariant()] = pair.Value;
        }

        var query = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in EngineIoRequestQuery.GetQuery(request))
        {
            query[pair.Key] = pair.Value;
        }

        var xdomain = headers.TryGetValue("origin", out var origin) && !string.IsNullOrEmpty(origin);
        var address = string.IsNullOrEmpty(request.RemoteAddress)
            ? connection.RemoteAddress ?? string.Empty
            : request.RemoteAddress;
        return new SocketIoHandshake
        {
            Auth = new JsonObject(),
            Headers = headers,
            Query = query,
            Address = address,
            Issued = connection.TimeProvider.GetUtcNow().ToUnixTimeMilliseconds(),
            Url = request.Url,
            Secure = request.Secure,
            Xdomain = xdomain,
        };
    }

    internal SocketIoClientNamespaceConnection? RemoveConnectionForSocket(SocketIoSocket socket)
    {
        ArgumentNullException.ThrowIfNull(socket);
        lock (_gate)
        {
            if (!_connectionsBySocketId.TryGetValue(socket.Id, out var connection)
                || !ReferenceEquals(connection.Socket, socket))
            {
                return null;
            }

            _connectionsBySocketId.Remove(socket.Id);
            if (_connectionsByNamespace.TryGetValue(connection.Namespace, out var current)
                && ReferenceEquals(current, connection))
            {
                _connectionsByNamespace.Remove(connection.Namespace);
            }

            return connection;
        }
    }

    internal void NotifySocketDisconnected(
        SocketIoClientNamespaceConnection connection,
        string reason,
        string? description)
    {
        try
        {
            SocketDisconnected?.Invoke(connection, reason, description);
        }
        catch (Exception)
        {
            // Subscriber failures must not break server-initiated cleanup.
        }
    }

    internal async Task DisconnectAllSocketsAndCloseAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        List<SocketIoSocket> sockets;
        lock (_gate)
        {
            if (_closed)
            {
                return;
            }

            sockets = _connectionsByNamespace.Values
                .Select(connection => connection.Socket)
                .Distinct()
                .ToList();
        }

        foreach (var socket in sockets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await socket.ServerDisconnectAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Continue disconnecting the remaining namespace sockets.
            }
        }

        await CloseAsync(ForcedServerCloseReason, cancellationToken).ConfigureAwait(false);
    }

    private Task SendConnectAckAsync(string @namespace, string socketId, string? privateSessionId)
    {
        var payload = new JsonObject
        {
            ["sid"] = socketId,
        };
        if (!string.IsNullOrEmpty(privateSessionId))
        {
            payload["pid"] = privateSessionId;
        }

        return SendPacketAsync(new SocketIoPacket(
            SocketIoPacketType.Connect,
            @namespace,
            payload.ToJsonString(),
            null,
            0));
    }

    private Task SendConnectErrorAsync(string @namespace, SocketIoMiddlewareException error)
    {
        var payload = new JsonObject
        {
            ["message"] = error.Message,
        };
        if (error.Data is not null)
        {
            payload["data"] = error.Data.DeepClone();
        }

        return SendPacketAsync(new SocketIoPacket(
            SocketIoPacketType.ConnectError,
            @namespace,
            payload.ToJsonString(),
            null,
            0));
    }

    private async Task AbandonConnectSafeAsync(
        ISocketIoClientNamespaceHandler handler,
        SocketIoSocket socket)
    {
        try
        {
            await handler.AbandonConnectAsync(this, socket, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Late middleware completion cleanup is best-effort.
        }
    }
}
