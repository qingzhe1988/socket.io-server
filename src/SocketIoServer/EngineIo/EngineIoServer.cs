// Engine.IO server/session manager: registry, handshake flow, transport attach/upgrade,
// lifecycle events, observability and graceful shutdown.
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.EngineIo;

/// <summary>
/// Concrete Engine.IO v4 server/session manager implementing <see cref="IEngineIoServer"/> for the
/// Socket.IO bridge and host adapters.
/// </summary>
/// <remarks>
/// <para>
/// Each instance owns an isolated session registry and a <see cref="EngineIoRequestRouter"/>; there is no
/// shared mutable state between servers. New polling and WebSocket handshakes create a session
/// (<see cref="PollingTransport"/> or <see cref="WebSocketTransport"/> plus <see cref="EngineIoConnection"/>),
/// send/queue the <c>open</c> handshake before any inbound message can be dispatched and expose event hooks
/// in a deterministic order:
/// <see cref="ConnectionOpened"/> (after the open packet is queued/sent) -&gt;
/// <see cref="PacketReceived"/> / <see cref="ConnectionClosed"/>.
/// </para>
/// <para>
/// Polling requests with an existing <c>sid</c> attach to the session transport; WebSocket requests with an
/// existing <c>sid</c> validate and drive <see cref="EngineIoUpgradeStateMachine"/>. All timers and
/// heartbeats use the injected <see cref="TimeProvider"/>. Closing the server is idempotent, closes every
/// active transport/session and waits for session cleanup so no timers, connections or registry entries leak.
/// </para>
/// <para>
/// <see cref="ProcessHttpRequestAsync"/> accepts polling GET/POST requests as well as WebSocket upgrade
/// probes (requests carrying an <c>Upgrade: websocket</c> header). For a probe it returns an error response
/// when Engine.IO validation/policy rejects the upgrade, or a <c>200</c> empty response when the host may
/// accept the WebSocket and call <see cref="ProcessWebSocketAsync"/> with the same request. Requests whose
/// path does not match return <c>404</c> without emitting validation events or CORS headers; hosts should
/// leave non-matching requests untouched.
/// </para>
/// </remarks>
public sealed class EngineIoServer : IEngineIoServer
{
    private readonly object _gate = new();
    private readonly SocketIoServerOptions _options;
    private readonly EngineIoRequestRouter _router;
    private readonly Dictionary<string, Session> _sessions = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Session> _draining = new(StringComparer.Ordinal);
    private readonly HashSet<Session> _pendingSessions = new();
    private readonly HashSet<string> _pendingSessionIds = new(StringComparer.Ordinal);
    private readonly HashSet<Task> _cleanupTasks = new();
    private readonly object _middlewareGate = new();
    private readonly List<EngineIoMiddleware> _middlewares = new();
    private readonly Dictionary<EngineIoConnection, Action<EngineIoPacket>> _packetForwarders = new();
    private Action<EngineIoConnection, EngineIoPacket>? _packetReceived;
    private Task? _closeTask;
    private TaskCompletionSource? _closeCompletion;
    private bool _closed;

    /// <summary>Creates an Engine.IO server with the supplied options and time source.</summary>
    /// <param name="options">Server options (path, transports, heartbeat, limits, diagnostics, time source).</param>
    /// <exception cref="ArgumentNullException"><paramref name="options"/> is <see langword="null"/>.</exception>
    public EngineIoServer(SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options.Validate();
        _router = new EngineIoRequestRouter(_options);
        _router.Validator.ConnectionError += RelayConnectionError;
    }

    /// <summary>Server options used by this Engine.IO server.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Registers handshake middleware matching Node <c>engine.use()</c>.</summary>
    /// <param name="middleware">Middleware executed once for each allowed new handshake.</param>
    public void Use(EngineIoMiddleware middleware)
    {
        ArgumentNullException.ThrowIfNull(middleware);
        lock (_middlewareGate)
        {
            _middlewares.Add(middleware);
        }
    }

    /// <summary>Number of currently connected Engine.IO clients.</summary>
    public int ClientsCount
    {
        get
        {
            lock (_gate)
            {
                return _sessions.Count;
            }
        }
    }

    /// <summary>Time source injected into Engine.IO timers and handshake timestamps.</summary>
    public TimeProvider TimeProvider => _options.TimeProvider;

    /// <summary>Whether <see cref="CloseAsync"/> was called and the server is shutting down or closed.</summary>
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

    /// <summary>Snapshot of the currently active Engine.IO connections (per-instance registry).</summary>
    public IReadOnlyList<EngineIoConnection> Connections
    {
        get
        {
            lock (_gate)
            {
                var result = new List<EngineIoConnection>(_sessions.Count);
                foreach (var session in _sessions.Values)
                {
                    result.Add(session.Connection);
                }

                return result;
            }
        }
    }

    /// <summary>
    /// Raised once for a new Engine.IO session after the open handshake packet has been queued/sent and before
    /// any inbound packet is dispatched. Socket.IO bridges subscribe here to attach <c>conn.packet</c> / message
    /// listeners without losing the client's first Socket.IO CONNECT packet.
    /// </summary>
    public event Action<EngineIoConnection>? ConnectionOpened;

    /// <summary>
    /// Raised for every inbound Engine.IO packet (matching Node <c>conn.packet</c>) after
    /// <see cref="ConnectionOpened"/> and before message dispatch completes.
    /// </summary>
    public event Action<EngineIoConnection, EngineIoPacket>? PacketReceived
    {
        add
        {
            ArgumentNullException.ThrowIfNull(value);
            List<EngineIoConnection>? attach = null;
            lock (_gate)
            {
                var wasEmpty = _packetReceived is null;
                _packetReceived += value;
                if (wasEmpty)
                {
                    attach = CollectConnectionsLocked()
                        .Where(connection => !_packetForwarders.ContainsKey(connection))
                        .ToList();
                }
            }

            if (attach is not null)
            {
                foreach (var connection in attach)
                {
                    AttachPacketForwarder(connection);
                }
            }
        }
        remove
        {
            List<(EngineIoConnection Connection, Action<EngineIoPacket> Forwarder)>? detach = null;
            lock (_gate)
            {
                _packetReceived -= value;
                if (_packetReceived is null && _packetForwarders.Count > 0)
                {
                    detach = _packetForwarders
                        .Select(pair => (pair.Key, pair.Value))
                        .ToList();
                    _packetForwarders.Clear();
                }
            }

            if (detach is not null)
            {
                foreach (var (connection, forwarder) in detach)
                {
                    connection.Packet -= forwarder;
                }
            }
        }
    }

    internal event Action<EngineIoConnection, EngineIoPacketType>? PacketTypeObserved;

    /// <summary>
    /// Raised once when a session closes, with the Node-compatible reason (for example
    /// <c>transport close</c>, <c>transport error</c>, <c>parse error</c>, <c>ping timeout</c>,
    /// <c>forced close</c>) and optional description.
    /// </summary>
    public event Action<EngineIoConnection, string, string?>? ConnectionClosed;

    /// <summary>
    /// Raised for every rejected Engine.IO handshake, polling request or WebSocket upgrade, matching Node's
    /// <c>connection_error</c> event with the Engine.IO error code (0-5), message and context.
    /// </summary>
    public event Action<EngineIoConnectionErrorEventArgs>? ConnectionError;

    /// <summary>Whether <paramref name="request"/> targets the configured Engine.IO path.</summary>
    /// <param name="request">Incoming request.</param>
    /// <returns><see langword="true"/> when the request belongs to this Engine.IO endpoint.</returns>
    public bool MatchesPath(EngineIoHttpRequest request) => _router.MatchesPath(request);

    /// <summary>Looks up the active connection for an Engine.IO session identifier.</summary>
    /// <param name="sid">Engine.IO session identifier.</param>
    /// <param name="connection">The connection when found.</param>
    /// <returns><see langword="true"/> when an active session exists for <paramref name="sid"/>.</returns>
    public bool TryGetConnection(string sid, out EngineIoConnection? connection)
    {
        ArgumentNullException.ThrowIfNull(sid);
        lock (_gate)
        {
            if (_sessions.TryGetValue(sid, out var session))
            {
                connection = session.Connection;
                return true;
            }
        }

        connection = null;
        return false;
    }

    /// <summary>
    /// Processes an HTTP polling request (GET/POST) or a WebSocket upgrade probe and produces the HTTP
    /// response. Non-matching paths return <c>404</c> untouched; invalid requests emit
    /// <see cref="ConnectionError"/> and return Node-compatible error responses.
    /// </summary>
    /// <param name="request">Host-agnostic request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task<EngineIoHttpResponse> ProcessHttpRequestAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        bool closed;
        lock (_gate)
        {
            closed = _closed;
        }

        if (closed)
        {
            return CreateClosedResponse();
        }

        var isUpgradeProbe = IsWebSocketUpgradeRequest(request);
        var route = _router.Route(
            request,
            isUpgradeProbe,
            LookupSessionForValidation,
            CreateAllowRequestHook(request));
        switch (route.Action)
        {
            case EngineIoRouteAction.PassThrough:
                return CreateNotFoundResponse();

            case EngineIoRouteAction.Preflight:
            case EngineIoRouteAction.Error:
                return route.Response!;

            case EngineIoRouteAction.Valid:
                var validation = route.Validation!;
                if (validation.IsHandshake
                    && await EvaluateHandshakeGateAsync(request, cancellationToken).ConfigureAwait(false)
                        is { } gateError)
                {
                    return BuildConnectionErrorResponse(request, gateError, isUpgradeProbe);
                }

                if (isUpgradeProbe)
                {
                    return await HandleUpgradeProbeAsync(request, validation).ConfigureAwait(false);
                }

                if (validation.IsHandshake)
                {
                    return await HandlePollingHandshakeAsync(request, cancellationToken).ConfigureAwait(false);
                }

                return await HandleExistingPollingRequestAsync(request, validation.Sid!, cancellationToken)
                    .ConfigureAwait(false);

            default:
                return CreateNotFoundResponse();
        }
    }

    /// <summary>
    /// Processes an upgraded WebSocket connection: creates a WebSocket-handshake session when no
    /// <c>sid</c> is present, or validates/starts a polling-to-WebSocket upgrade candidate for an existing
    /// session. Runs until the WebSocket/session ends and then awaits session cleanup.
    /// </summary>
    /// <param name="request">Host-agnostic upgrade request.</param>
    /// <param name="webSocket">Host-agnostic WebSocket transport.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task ProcessWebSocketAsync(
        EngineIoHttpRequest request,
        IEngineIoWebSocket webSocket,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(webSocket);

        bool closed;
        lock (_gate)
        {
            closed = _closed;
        }

        if (closed)
        {
            await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                .ConfigureAwait(false);
            return;
        }

        var route = _router.Route(
            request,
            isUpgrade: true,
            LookupSessionForValidation,
            CreateAllowRequestHook(request));
        if (route.Action == EngineIoRouteAction.PassThrough)
        {
            return;
        }

        if (route.Action is EngineIoRouteAction.Error or EngineIoRouteAction.Preflight || route.Validation is null)
        {
            await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                .ConfigureAwait(false);
            return;
        }

        var validation = route.Validation;
        if (validation.IsHandshake)
        {
            if (!string.Equals(validation.Transport, WebSocketTransport.TransportName, StringComparison.Ordinal))
            {
                var error = EngineIoHandshakeError.Create(
                    EngineIoErrorCode.UnknownTransport,
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["transport"] = validation.Transport,
                    });
                RaiseConnectionError(request, error, isUpgrade: true);
                await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                    .ConfigureAwait(false);
                return;
            }

            if (await EvaluateHandshakeGateAsync(request, cancellationToken).ConfigureAwait(false)
                is { } gateError)
            {
                RaiseConnectionError(request, gateError, isUpgrade: true);
                await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                    .ConfigureAwait(false);
                return;
            }

            await HandleWebSocketHandshakeAsync(request, webSocket, cancellationToken).ConfigureAwait(false);
            return;
        }

        await HandleWebSocketUpgradeAsync(request, validation, webSocket, cancellationToken).ConfigureAwait(false);
    }

    /// <summary>
    /// Closes all active Engine.IO sessions and releases server resources. Idempotent: repeated/concurrent
    /// calls return the same completion task and no new sessions are accepted afterwards.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        Task closeTask;
        TaskCompletionSource? starter = null;
        lock (_gate)
        {
            if (_closeTask is null)
            {
                _closed = true;
                starter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _closeCompletion = starter;
                _closeTask = starter.Task;
            }

            closeTask = _closeTask;
        }

        if (starter is not null)
        {
            _ = RunCloseAsync(starter);
        }

        return cancellationToken.CanBeCanceled ? closeTask.WaitAsync(cancellationToken) : closeTask;
    }

    private async Task<EngineIoHttpResponse> HandlePollingHandshakeAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken)
    {
        Session? session;
        lock (_gate)
        {
            session = CreatePollingSessionLocked(request);
        }

        if (session is null)
        {
            return CreateClosedResponse();
        }

        WireSessionEvents(session);

        try
        {
            await session.Connection.OpenAsync().ConfigureAwait(false);

            bool accepted;
            lock (_gate)
            {
                _pendingSessions.Remove(session);
                _pendingSessionIds.Remove(session.Sid);
                accepted = !_closed && !session.Connection.IsClosed;
                if (accepted)
                {
                    _sessions[session.Sid] = session;
                }
            }

            if (!accepted)
            {
                await CloseAndCleanupSessionAsync(session).ConfigureAwait(false);
                return CreateClosedResponse();
            }

            RaiseConnectionOpened(session);

            var response = await session.PollingTransport!.HandleRequestAsync(request, cancellationToken)
                .ConfigureAwait(false);
            if (session.Connection.IsClosed)
            {
                await EnsureCleanupStarted(session).ConfigureAwait(false);
            }

            return response ?? CreateNotFoundResponse();
        }
        catch
        {
            RemoveSessionFromRegistry(session);
            await CloseAndCleanupSessionAsync(session).ConfigureAwait(false);
            throw;
        }
    }

    private async Task<EngineIoHttpResponse> HandleExistingPollingRequestAsync(
        EngineIoHttpRequest request,
        string sid,
        CancellationToken cancellationToken)
    {
        Session? session;
        Session? drainingSession = null;
        lock (_gate)
        {
            if (!_sessions.TryGetValue(sid, out session))
            {
                _draining.TryGetValue(sid, out drainingSession);
            }
        }

        if (session is null && drainingSession is not null)
        {
            return await HandleDrainingPollingRequestAsync(drainingSession, request, cancellationToken)
                .ConfigureAwait(false);
        }

        if (session is null)
        {
            var unknownSid = EngineIoHandshakeError.Create(
                EngineIoErrorCode.UnknownSid,
                new Dictionary<string, object?>(StringComparer.Ordinal) { ["sid"] = sid });
            return BuildConnectionErrorResponse(request, unknownSid, isUpgrade: false);
        }

        if (session.PollingTransport is null
            || !string.Equals(session.Connection.TransportName, PollingTransport.TransportName, StringComparison.Ordinal))
        {
            var query = EngineIoRequestQuery.GetQuery(request);
            query.TryGetValue("transport", out var requestedTransport);
            var mismatch = EngineIoHandshakeError.Create(
                EngineIoErrorCode.BadRequest,
                new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["name"] = "TRANSPORT_MISMATCH",
                    ["transport"] = requestedTransport,
                    ["previousTransport"] = session.Connection.TransportName,
                });
            return BuildConnectionErrorResponse(request, mismatch, isUpgrade: false);
        }

        var response = await session.PollingTransport.HandleRequestAsync(request, cancellationToken)
            .ConfigureAwait(false);
        if (session.Connection.IsClosed)
        {
            await EnsureCleanupStarted(session).ConfigureAwait(false);
        }

        return response ?? CreateNotFoundResponse();
    }

    private async Task<EngineIoHttpResponse> HandleDrainingPollingRequestAsync(
        Session session,
        EngineIoHttpRequest request,
        CancellationToken cancellationToken)
    {
        var transport = session.PollingTransport!;
        var response = await transport.HandleRequestAsync(request, cancellationToken).ConfigureAwait(false);
        if (!transport.HasPendingCloseFlush)
        {
            var removed = false;
            lock (_gate)
            {
                if (_draining.TryGetValue(session.Sid, out var current) && ReferenceEquals(current, session))
                {
                    _draining.Remove(session.Sid);
                    removed = true;
                }
            }

            if (removed)
            {
                try
                {
                    await transport.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Final polling flush cleanup is best-effort.
                }
            }
        }

        return response ?? new EngineIoHttpResponse
        {
            StatusCode = 400,
            Body = Array.Empty<byte>(),
        };
    }

    private Task<EngineIoHttpResponse> HandleUpgradeProbeAsync(
        EngineIoHttpRequest request,
        EngineIoHandshakeValidationResult validation)
    {
        if (validation.IsHandshake)
        {
            if (!string.Equals(validation.Transport, WebSocketTransport.TransportName, StringComparison.Ordinal))
            {
                var invalidTransport = EngineIoHandshakeError.Create(
                    EngineIoErrorCode.UnknownTransport,
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["transport"] = validation.Transport,
                    });
                return Task.FromResult(BuildConnectionErrorResponse(request, invalidTransport, isUpgrade: true));
            }

            return Task.FromResult(CreateUpgradeProbeOkResponse());
        }

        Session? session;
        lock (_gate)
        {
            _sessions.TryGetValue(validation.Sid!, out session);
        }

        if (session is null)
        {
            var unknownSid = EngineIoHandshakeError.Create(
                EngineIoErrorCode.UnknownSid,
                new Dictionary<string, object?>(StringComparer.Ordinal) { ["sid"] = validation.Sid });
            return Task.FromResult(BuildConnectionErrorResponse(request, unknownSid, isUpgrade: true));
        }

        var rejection = session.UpgradeMachine.ValidateCandidate(validation.Sid, validation.Transport);
        var handshakeError = EngineIoUpgradePolicy.ToHandshakeError(rejection, validation.Sid, validation.Transport);
        if (handshakeError is not null)
        {
            return Task.FromResult(BuildConnectionErrorResponse(request, handshakeError, isUpgrade: true));
        }

        return Task.FromResult(CreateUpgradeProbeOkResponse());
    }

    private async Task HandleWebSocketHandshakeAsync(
        EngineIoHttpRequest request,
        IEngineIoWebSocket webSocket,
        CancellationToken cancellationToken)
    {
        Session? session;
        lock (_gate)
        {
            session = CreateWebSocketSessionLocked(request, webSocket);
        }

        if (session is null)
        {
            await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                .ConfigureAwait(false);
            return;
        }

        WireSessionEvents(session);

        try
        {
            await session.Connection.OpenAsync().ConfigureAwait(false);

            bool accepted;
            lock (_gate)
            {
                _pendingSessions.Remove(session);
                _pendingSessionIds.Remove(session.Sid);
                accepted = !_closed && !session.Connection.IsClosed;
                if (accepted)
                {
                    _sessions[session.Sid] = session;
                }
            }

            if (!accepted)
            {
                await CloseAndCleanupSessionAsync(session).ConfigureAwait(false);
                await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                    .ConfigureAwait(false);
                return;
            }

            RaiseConnectionOpened(session);

            await session.Connection.ReceiveLoopAsync(cancellationToken).ConfigureAwait(false);

            if (!session.Connection.IsClosed)
            {
                try
                {
                    await session.Connection.HandleTransportCloseAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Cleanup below still closes and disposes the session.
                }
            }

            if (session.Connection.IsClosed)
            {
                await EnsureCleanupStarted(session).ConfigureAwait(false);
            }
            else
            {
                await CloseAndCleanupSessionAsync(session).ConfigureAwait(false);
            }
        }
        catch
        {
            RemoveSessionFromRegistry(session);
            await CloseAndCleanupSessionAsync(session).ConfigureAwait(false);
            throw;
        }
    }

    private async Task HandleWebSocketUpgradeAsync(
        EngineIoHttpRequest request,
        EngineIoHandshakeValidationResult validation,
        IEngineIoWebSocket webSocket,
        CancellationToken cancellationToken)
    {
        Session? session;
        lock (_gate)
        {
            _sessions.TryGetValue(validation.Sid!, out session);
        }

        if (session is null)
        {
            var unknownSid = EngineIoHandshakeError.Create(
                EngineIoErrorCode.UnknownSid,
                new Dictionary<string, object?>(StringComparer.Ordinal) { ["sid"] = validation.Sid });
            RaiseConnectionError(request, unknownSid, isUpgrade: true);
            await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                .ConfigureAwait(false);
            return;
        }

        if (session.PollingTransport is null
            || !string.Equals(session.Connection.TransportName, PollingTransport.TransportName, StringComparison.Ordinal))
        {
            await CloseWebSocketSafeAsync(webSocket, EngineIoUpgradeStateMachine.NoStatusCloseCode, null)
                .ConfigureAwait(false);
            return;
        }

        var candidate = new WebSocketTransport(webSocket, _options);
        var rejection = await session.UpgradeMachine
            .BeginUpgradeAsync(validation.Sid, validation.Transport, candidate, cancellationToken)
            .ConfigureAwait(false);
        if (rejection != EngineIoUpgradeRejection.None)
        {
            var handshakeError = EngineIoUpgradePolicy.ToHandshakeError(
                rejection,
                validation.Sid,
                validation.Transport);
            if (handshakeError is not null)
            {
                RaiseConnectionError(request, handshakeError, isUpgrade: true);
            }

            return;
        }

        try
        {
            await session.UpgradeMachine.RunCandidateReceiveLoopAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            // Handled by the cancellation cleanup below.
        }

        if (cancellationToken.IsCancellationRequested)
        {
            try
            {
                if (session.UpgradeMachine.Status == EngineIoUpgradeStatus.Upgrading)
                {
                    await session.UpgradeMachine.HandleCandidateTransportErrorAsync().ConfigureAwait(false);
                }
                else if (session.UpgradeMachine.Status == EngineIoUpgradeStatus.Upgraded
                    && !session.Connection.IsClosed)
                {
                    await session.Connection.HandleTransportCloseAsync().ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // Session cleanup below still releases resources.
            }
        }

        if (session.Connection.IsClosed)
        {
            await EnsureCleanupStarted(session).ConfigureAwait(false);
        }
    }

    private Session? CreatePollingSessionLocked(EngineIoHttpRequest request)
    {
        if (_closed)
        {
            return null;
        }

        var sid = EngineIoSidGenerator.GenerateUniqueId(
            id => _sessions.ContainsKey(id) || _pendingSessionIds.Contains(id));
        var transport = new PollingTransport(_options);
        var connection = new EngineIoConnection(sid, transport, _options, request.RemoteAddress)
        {
            HandshakeRequest = request,
        };
        transport.Connection = connection;
        var machine = new EngineIoUpgradeStateMachine(connection);
        var session = new Session(sid, connection, transport, machine);
        _pendingSessions.Add(session);
        _pendingSessionIds.Add(sid);
        return session;
    }

    private Session? CreateWebSocketSessionLocked(EngineIoHttpRequest request, IEngineIoWebSocket webSocket)
    {
        if (_closed)
        {
            return null;
        }

        var sid = EngineIoSidGenerator.GenerateUniqueId(
            id => _sessions.ContainsKey(id) || _pendingSessionIds.Contains(id));
        var transport = new WebSocketTransport(webSocket, _options);
        var connection = new EngineIoConnection(sid, (IEngineIoConnectionTransport)transport, _options, request.RemoteAddress)
        {
            HandshakeRequest = request,
        };
        var machine = new EngineIoUpgradeStateMachine(connection);
        var session = new Session(sid, connection, null, machine);
        _pendingSessions.Add(session);
        _pendingSessionIds.Add(sid);
        return session;
    }

    private void WireSessionEvents(Session session)
    {
        var connection = session.Connection;
        connection.PacketTypeObserved += type =>
        {
            var handler = PacketTypeObserved;
            handler?.Invoke(connection, type);
        };
        AttachPacketForwarder(connection);
        connection.Closed += (reason, description) => HandleConnectionClosed(session, reason, description);
    }

    private void AttachPacketForwarder(EngineIoConnection connection)
    {
        Action<EngineIoPacket> forwarder = packet =>
        {
            var handler = _packetReceived;
            handler?.Invoke(connection, packet);
        };
        lock (_gate)
        {
            if (_packetReceived is null || _packetForwarders.ContainsKey(connection))
            {
                return;
            }

            _packetForwarders[connection] = forwarder;
        }

        connection.Packet += forwarder;
        lock (_gate)
        {
            if (_packetForwarders.TryGetValue(connection, out var current)
                && ReferenceEquals(current, forwarder))
            {
                return;
            }
        }

        connection.Packet -= forwarder;
    }

    private IEnumerable<EngineIoConnection> CollectConnectionsLocked()
    {
        var seen = new HashSet<EngineIoConnection>();
        foreach (var session in _sessions.Values)
        {
            if (seen.Add(session.Connection))
            {
                yield return session.Connection;
            }
        }

        foreach (var session in _pendingSessions)
        {
            if (seen.Add(session.Connection))
            {
                yield return session.Connection;
            }
        }
    }

    private void DetachPacketForwarder(EngineIoConnection connection, Action<EngineIoPacket>? forwarder)
    {
        if (forwarder is not null)
        {
            connection.Packet -= forwarder;
        }
    }

    private void HandleConnectionClosed(Session session, string reason, string? description)
    {
        Action<EngineIoPacket>? packetForwarder = null;
        lock (_gate)
        {
            _pendingSessions.Remove(session);
            _pendingSessionIds.Remove(session.Sid);
            if (_sessions.TryGetValue(session.Sid, out var current) && ReferenceEquals(current, session))
            {
                _sessions.Remove(session.Sid);
            }

            _packetForwarders.Remove(session.Connection, out packetForwarder);
            if (!_closed
                && session.PollingTransport is { HasPendingCloseFlush: true })
            {
                session.DeferredPollingClose = true;
                _draining[session.Sid] = session;
            }
        }

        DetachPacketForwarder(session.Connection, packetForwarder);
        EnsureCleanupStarted(session);
        if (session.Opened)
        {
            var handler = ConnectionClosed;
            if (handler is not null)
            {
                handler(session.Connection, reason, description);
            }
        }
    }

    private void RemoveSessionFromRegistry(Session session)
    {
        Action<EngineIoPacket>? packetForwarder = null;
        lock (_gate)
        {
            _pendingSessions.Remove(session);
            _pendingSessionIds.Remove(session.Sid);
            if (_sessions.TryGetValue(session.Sid, out var current) && ReferenceEquals(current, session))
            {
                _sessions.Remove(session.Sid);
            }

            _packetForwarders.Remove(session.Connection, out packetForwarder);
        }

        DetachPacketForwarder(session.Connection, packetForwarder);
    }

    private void RaiseConnectionOpened(Session session)
    {
        session.Opened = true;
        ConnectionOpened?.Invoke(session.Connection);
    }

    private Task EnsureCleanupStarted(Session session)
    {
        TaskCompletionSource? starter = null;
        Task cleanupTask;
        lock (_gate)
        {
            if (session.CleanupCompletion is null)
            {
                starter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                session.CleanupCompletion = starter;
                _cleanupTasks.Add(starter.Task);
            }

            cleanupTask = session.CleanupCompletion.Task;
        }

        if (starter is not null)
        {
            _ = RunCleanupAsync(session, starter);
            _ = starter.Task.ContinueWith(
                completed =>
                {
                    lock (_gate)
                    {
                        _cleanupTasks.Remove(completed);
                    }
                },
                CancellationToken.None,
                TaskContinuationOptions.None,
                TaskScheduler.Default);
        }

        return cleanupTask;
    }

    private async Task RunCleanupAsync(Session session, TaskCompletionSource completion)
    {
        try
        {
            try
            {
                await session.UpgradeMachine.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Cleanup is best-effort and must continue releasing the remaining resources.
            }

            try
            {
                await session.Connection.DisposeAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Connection disposal is best-effort during close cleanup.
            }

            if (session.PollingTransport is not null && !session.DeferredPollingClose)
            {
                try
                {
                    await session.PollingTransport.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Polling transport disposal is best-effort during close cleanup.
                }
            }
        }
        finally
        {
            completion.TrySetResult();
        }
    }

    private async Task CloseAndCleanupSessionAsync(Session session)
    {
        try
        {
            await session.Connection.CloseAsync(discard: true).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Close is best-effort; cleanup still releases the session resources.
        }

        try
        {
            await EnsureCleanupStarted(session).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Cleanup tasks never fault; guard against unexpected exceptions during shutdown.
        }
    }

    private async Task RunCloseAsync(TaskCompletionSource completion)
    {
        try
        {
            List<Session> sessions;
            lock (_gate)
            {
                sessions = new List<Session>(_sessions.Count + _pendingSessions.Count);
                var seen = new HashSet<Session>();
                foreach (var session in _sessions.Values)
                {
                    if (seen.Add(session))
                    {
                        sessions.Add(session);
                    }
                }

                foreach (var session in _pendingSessions)
                {
                    if (seen.Add(session))
                    {
                        sessions.Add(session);
                    }
                }
            }

            var closeTasks = new List<Task>(sessions.Count);
            foreach (var session in sessions)
            {
                closeTasks.Add(CloseSessionConnectionAsync(session));
            }

            if (closeTasks.Count > 0)
            {
                await Task.WhenAll(closeTasks).ConfigureAwait(false);
            }

            while (true)
            {
                Task[] pending;
                lock (_gate)
                {
                    _cleanupTasks.RemoveWhere(task => task.IsCompleted);
                    if (_cleanupTasks.Count == 0)
                    {
                        break;
                    }

                    pending = _cleanupTasks.ToArray();
                }

                await Task.WhenAll(pending).ConfigureAwait(false);
            }

            Session[] draining;
            lock (_gate)
            {
                draining = _draining.Values.ToArray();
                _draining.Clear();
            }

            foreach (var session in draining)
            {
                if (session.PollingTransport is null)
                {
                    continue;
                }

                try
                {
                    await session.PollingTransport.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Draining transport disposal is best-effort during server shutdown.
                }
            }
        }
        finally
        {
            completion.TrySetResult();
        }
    }

    private static async Task CloseSessionConnectionAsync(Session session)
    {
        try
        {
            await session.Connection.CloseAsync(discard: true).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // A single failing connection close must not prevent closing the remaining sessions.
        }
    }

    private EngineIoHandshakeSession? LookupSessionForValidation(string sid)
    {
        lock (_gate)
        {
            if ((_sessions.TryGetValue(sid, out var session) || _draining.TryGetValue(sid, out session))
                && session is not null)
            {
                return new EngineIoHandshakeSession(sid, session.Connection.TransportName, 4);
            }
        }

        return null;
    }

    private void RelayConnectionError(EngineIoConnectionErrorEventArgs args) => ConnectionError?.Invoke(args);

    private async ValueTask<EngineIoHandshakeError?> EvaluateHandshakeGateAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken)
    {
        if (request.HandshakeGateEvaluated)
        {
            return request.HandshakeGateError;
        }

        request.HandshakeGateEvaluated = true;
        EngineIoHandshakeError? error;
        try
        {
            error = _options.AllowRequestAsync is { } asyncAllowRequest
                ? await asyncAllowRequest(request, cancellationToken).ConfigureAwait(false)
                : null;
            if (error is null)
            {
                error = await RunMiddlewaresAsync(request, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            throw;
        }
        catch (Exception)
        {
            error = EngineIoHandshakeError.Forbidden();
        }

        request.HandshakeGateError = error;
        return error;
    }

    private async Task<EngineIoHandshakeError?> RunMiddlewaresAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken)
    {
        EngineIoMiddleware[] snapshot;
        lock (_middlewareGate)
        {
            if (_middlewares.Count == 0)
            {
                return null;
            }

            snapshot = _middlewares.ToArray();
        }

        foreach (var middleware in snapshot)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var nextCompletion = new TaskCompletionSource<EngineIoHandshakeError?>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            var nextCalled = 0;

            Task Next(EngineIoHandshakeError? error = null)
            {
                if (Interlocked.Exchange(ref nextCalled, 1) == 0)
                {
                    nextCompletion.TrySetResult(error);
                }

                return Task.CompletedTask;
            }

            Task middlewareTask;
            try
            {
                middlewareTask = middleware(request, Next) ?? Task.CompletedTask;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception)
            {
                return EngineIoHandshakeError.Forbidden();
            }

            if (middlewareTask.IsFaulted || middlewareTask.IsCanceled)
            {
                if (middlewareTask.IsCanceled)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                }

                return EngineIoHandshakeError.Forbidden();
            }

            if (middlewareTask.IsCompletedSuccessfully && Volatile.Read(ref nextCalled) == 0)
            {
                continue;
            }

            var completed = await Task.WhenAny(middlewareTask, nextCompletion.Task).ConfigureAwait(false);
            if (ReferenceEquals(completed, middlewareTask))
            {
                if (middlewareTask.IsFaulted || middlewareTask.IsCanceled)
                {
                    if (middlewareTask.IsCanceled)
                    {
                        cancellationToken.ThrowIfCancellationRequested();
                    }

                    return EngineIoHandshakeError.Forbidden();
                }

                if (Volatile.Read(ref nextCalled) == 0)
                {
                    continue;
                }
            }
            else
            {
                _ = ObserveMiddlewareTaskAsync(middlewareTask);
            }

            var error = await nextCompletion.Task.ConfigureAwait(false);
            if (error is not null)
            {
                return error;
            }
        }

        return null;
    }

    private static async Task ObserveMiddlewareTaskAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }

    private Func<EngineIoHttpRequest, EngineIoHandshakeError?>? CreateAllowRequestHook(
        EngineIoHttpRequest request)
    {
        var callback = _options.AllowRequest;
        if (callback is null || request.AllowRequestEvaluated)
        {
            return null;
        }

        return handshakeRequest =>
        {
            if (handshakeRequest.AllowRequestEvaluated)
            {
                return null;
            }

            handshakeRequest.AllowRequestEvaluated = true;
            try
            {
                return callback(handshakeRequest);
            }
            catch (Exception)
            {
                return EngineIoHandshakeError.Forbidden();
            }
        };
    }

    private EngineIoHttpResponse BuildConnectionErrorResponse(
        EngineIoHttpRequest request,
        EngineIoHandshakeError error,
        bool isUpgrade)
    {
        RaiseConnectionError(request, error, isUpgrade);
        var response = isUpgrade
            ? EngineIoErrorResponses.CreateUpgradeRejectionResponse(error)
            : EngineIoErrorResponses.CreateHttpResponse(error);
        if (!isUpgrade)
        {
            EngineIoCors.ApplyResponseHeaders(response, request, _options.Cors);
        }

        return response;
    }

    private void RaiseConnectionError(
        EngineIoHttpRequest request,
        EngineIoHandshakeError error,
        bool isUpgrade)
    {
        _options.Diagnostics.ConnectionError(request.RemoteAddress, error.CodeValue, error.Message);
        ConnectionError?.Invoke(new EngineIoConnectionErrorEventArgs(request, error, isUpgrade));
    }

    private static bool IsWebSocketUpgradeRequest(EngineIoHttpRequest request)
    {
        var upgrade = EngineIoRequestHeaders.Get(request, "Upgrade");
        if (string.IsNullOrEmpty(upgrade))
        {
            return false;
        }

        foreach (var token in upgrade.Split(','))
        {
            if (string.Equals(token.Trim(), "websocket", StringComparison.OrdinalIgnoreCase))
            {
                return true;
            }
        }

        return false;
    }

    private static async Task CloseWebSocketSafeAsync(
        IEngineIoWebSocket webSocket,
        int statusCode,
        string? reason)
    {
        try
        {
            if (webSocket.IsOpen)
            {
                await webSocket.CloseAsync(statusCode, reason, CancellationToken.None).ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            // Rejection/cleanup is best-effort and must not mask the original outcome.
        }
    }

    private static EngineIoHttpResponse CreateNotFoundResponse() => new()
    {
        StatusCode = 404,
        Body = Array.Empty<byte>(),
    };

    private static EngineIoHttpResponse CreateClosedResponse() => new()
    {
        StatusCode = 503,
        Body = Array.Empty<byte>(),
    };

    private static EngineIoHttpResponse CreateUpgradeProbeOkResponse() => new()
    {
        StatusCode = 200,
        Body = Array.Empty<byte>(),
    };

    private sealed class Session
    {
        private int _opened;
        private int _deferredPollingClose;

        public Session(
            string sid,
            EngineIoConnection connection,
            PollingTransport? pollingTransport,
            EngineIoUpgradeStateMachine upgradeMachine)
        {
            Sid = sid;
            Connection = connection;
            PollingTransport = pollingTransport;
            UpgradeMachine = upgradeMachine;
        }

        public string Sid { get; }

        public EngineIoConnection Connection { get; }

        public PollingTransport? PollingTransport { get; }

        public EngineIoUpgradeStateMachine UpgradeMachine { get; }

        public bool Opened
        {
            get => Volatile.Read(ref _opened) != 0;
            set => Volatile.Write(ref _opened, value ? 1 : 0);
        }

        public bool DeferredPollingClose
        {
            get => Volatile.Read(ref _deferredPollingClose) != 0;
            set => Volatile.Write(ref _deferredPollingClose, value ? 1 : 0);
        }

        public TaskCompletionSource? CleanupCompletion { get; set; }
    }
}
