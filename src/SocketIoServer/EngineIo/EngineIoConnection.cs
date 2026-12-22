// Engine.IO connection state machine, open handshake, heartbeat and close semantics.
using System.Net.WebSockets;
using System.Text;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 connection state machine matching Node Engine.IO 6.6.13 behavior for the
/// <c>opening</c>/<c>open</c>/<c>closing</c>/<c>closed</c> lifecycle, open handshake packet,
/// server-initiated heartbeat (<c>pingInterval</c>/<c>pingTimeout</c>, any-packet refresh once per ping
/// cycle), and close reasons/timers.
/// </summary>
/// <remarks>
/// All timing uses the injected <see cref="TimeProvider"/>; no <c>PeriodicTimer</c>, <c>Task.Delay</c> or
/// <c>DateTime.UtcNow</c> is used. The transport seam is host-agnostic: new code passes an
/// <see cref="IEngineIoWebSocket"/> (or <see cref="IEngineIoConnectionTransport"/>), while the legacy
/// <see cref="WebSocket"/> constructors wrap the old socket for compile compatibility.
/// </remarks>
public class EngineIoConnection : IAsyncDisposable, ISocketIoConnection
{
    private readonly object _sync = new();
    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly SocketIoServerOptions _options;
    private readonly ISocketIoDiagnostics _diagnostics;
    private IEngineIoConnectionTransport _transport;
    private IEngineIoWebSocket? _webSocket;
    private readonly IReadOnlyList<string> _upgrades;
    private readonly CancellationTokenSource _disposeCts = new();
    private readonly CancellationTokenSource _closeSignalCts = new();

    private EngineIoConnectionState _state = EngineIoConnectionState.Opening;
    private ITimer? _pingIntervalTimer;
    private ITimer? _pingTimeoutTimer;
    private bool _hasRefreshedPingTimeout;
    private bool _closedSignaled;
    private TaskCompletionSource? _closeCompletion;
    private string? _closeReason;
    private string? _closeDescription;
    private int _disposeRequested;
    private DateTime _lastActive;

    /// <summary>Engine.IO session identifier.</summary>
    public string Sid { get; }

    /// <summary>Legacy WebSocket instance when constructed through the compatibility overload; otherwise null.</summary>
    public WebSocket? WebSocket { get; }

    /// <summary>Time source injected through the server options.</summary>
    public TimeProvider TimeProvider => _options.TimeProvider;

    internal SocketIoServerOptions Options => _options;

    internal IEngineIoConnectionTransport CurrentTransport => _transport;

    /// <summary>Originating HTTP upgrade/handshake request metadata captured by <see cref="EngineIoServer"/>.</summary>
    internal EngineIoHttpRequest? HandshakeRequest { get; set; }

    /// <summary>Transport name used for this connection (<c>polling</c> or <c>websocket</c>).</summary>
    public string TransportName => _transport.Name;

    /// <summary>Remote peer address captured for the connection.</summary>
    public string RemoteAddress { get; }

    /// <summary>Current lifecycle state.</summary>
    public EngineIoConnectionState State
    {
        get
        {
            lock (_sync)
            {
                return _state;
            }
        }
    }

    /// <summary>Whether the connection reached the <c>closed</c> state.</summary>
    public bool IsClosed => State == EngineIoConnectionState.Closed;

    /// <summary>Whether the current ping timeout has already been extended by a non-pong packet.</summary>
    public bool HasRefreshedPingTimeout
    {
        get
        {
            lock (_sync)
            {
                return _hasRefreshedPingTimeout;
            }
        }
    }

    /// <summary>Timestamp (UTC) of the last inbound packet or construction/open initialization.</summary>
    public DateTime LastActive
    {
        get
        {
            lock (_sync)
            {
                return _lastActive;
            }
        }
    }

    /// <summary>Node-compatible close reason once closed (for example <c>ping timeout</c>, <c>forced close</c>).</summary>
    public string? CloseReason
    {
        get
        {
            lock (_sync)
            {
                return _closeReason;
            }
        }
    }

    /// <summary>Optional close description (for example <c>invalid heartbeat direction</c>).</summary>
    public string? CloseDescription
    {
        get
        {
            lock (_sync)
            {
                return _closeDescription;
            }
        }
    }

    /// <summary>
    /// Raised for inbound packets observed on the connection (message, pong, etc.), matching Node's
    /// <c>conn.packet</c> event semantics. Server-sent pings are not included.
    /// </summary>
    public event Action<EngineIoPacket>? Packet;

    /// <summary>Raised once when the connection closes, with Node-compatible reason and optional description.</summary>
    public event Action<string, string?>? Closed;

    /// <summary>Raised on a valid heartbeat exchange (Node emits this for pong in protocol v4).</summary>
    public event Action? Heartbeat;

    /// <summary>Raised when a candidate WebSocket passes the upgrade probe (Node <c>upgrading</c> event).</summary>
    public event Action<string>? Upgrading;

    /// <summary>Raised when the connection adopts an upgraded WebSocket transport (Node <c>upgrade</c> event).</summary>
    public event Action<string>? Upgrade;

    /// <summary>Legacy message dispatch callback (invoked for inbound <c>message</c> packets).</summary>
    public event Func<EngineIoPacket, Task>? OnMessageReceived;

    internal event Func<EngineIoPacket, Task>? OnMessagePacket;

    internal event Func<ReadOnlyMemory<byte>, Task>? OnMessageUtf8;

    internal event Action<EngineIoPacketType>? PacketTypeObserved;

    /// <summary>
    /// Creates a connection over an <see cref="IEngineIoWebSocket"/> transport abstraction.
    /// </summary>
    /// <param name="sid">Session identifier.</param>
    /// <param name="webSocket">Host-agnostic WebSocket transport.</param>
    /// <param name="options">Server options supplying heartbeat values, payload limit, time source and diagnostics.</param>
    /// <param name="remoteAddress">Remote peer address.</param>
    /// <param name="upgrades">Explicit upgrades list; when null it is derived from options/transport.</param>
    public EngineIoConnection(
        string sid,
        IEngineIoWebSocket webSocket,
        SocketIoServerOptions options,
        string? remoteAddress = null,
        IReadOnlyList<string>? upgrades = null)
        : this(sid, CreateWebSocketTransport(webSocket, options), options, remoteAddress, upgrades, null)
    {
    }

    /// <summary>
    /// Creates a connection over a host-agnostic outbound/close transport seam. The caller feeds inbound
    /// packets through <see cref="ReceivePacketAsync"/>.
    /// </summary>
    /// <param name="sid">Session identifier.</param>
    /// <param name="transport">Outbound/close transport.</param>
    /// <param name="options">Server options supplying heartbeat values, payload limit, time source and diagnostics.</param>
    /// <param name="remoteAddress">Remote peer address.</param>
    /// <param name="upgrades">Explicit upgrades list; when null it is derived from options/transport.</param>
    public EngineIoConnection(
        string sid,
        IEngineIoConnectionTransport transport,
        SocketIoServerOptions options,
        string? remoteAddress = null,
        IReadOnlyList<string>? upgrades = null)
        : this(sid, transport, options, remoteAddress, upgrades, null)
    {
    }

    /// <summary>Legacy constructor wrapping a <see cref="WebSocket"/> with Node default options.</summary>
    /// <param name="sid">Session identifier.</param>
    /// <param name="webSocket">Legacy WebSocket.</param>
    public EngineIoConnection(string sid, WebSocket webSocket)
        : this(sid, webSocket, new SocketIoServerOptions())
    {
    }

    /// <summary>Legacy constructor wrapping a <see cref="WebSocket"/> with explicit options.</summary>
    /// <param name="sid">Session identifier.</param>
    /// <param name="webSocket">Legacy WebSocket.</param>
    /// <param name="options">Server options.</param>
    public EngineIoConnection(string sid, WebSocket webSocket, SocketIoServerOptions options)
        : this(sid, CreateLegacyTransport(webSocket), options, null, null, webSocket)
    {
    }

    private EngineIoConnection(
        string sid,
        IEngineIoConnectionTransport transport,
        SocketIoServerOptions options,
        string? remoteAddress,
        IReadOnlyList<string>? upgrades,
        WebSocket? legacyWebSocket)
    {
        ArgumentException.ThrowIfNullOrEmpty(sid);
        ArgumentNullException.ThrowIfNull(transport);
        ArgumentNullException.ThrowIfNull(options);

        Sid = sid;
        _transport = transport;
        _webSocket = transport as IEngineIoWebSocket;
        WebSocket = legacyWebSocket;
        _options = options;
        _diagnostics = options.Diagnostics;
        RemoteAddress = remoteAddress ?? string.Empty;
        _upgrades = ResolveUpgrades(options, transport.Name, upgrades);
        _lastActive = options.TimeProvider.GetUtcNow().UtcDateTime;
    }

    /// <summary>
    /// Builds the Engine.IO <c>open</c> handshake packet with Node field order
    /// (<c>sid, upgrades, pingInterval, pingTimeout, maxPayload</c>); a null
    /// <see cref="SocketIoServerOptions.MaxHttpBufferSize"/> (Node <c>Infinity</c>) serializes as JSON
    /// <c>null</c>.
    /// </summary>
    /// <returns>The open packet.</returns>
    public EngineIoPacket CreateOpenPacket()
    {
        var upgrades = new JsonArray();
        foreach (var upgrade in _upgrades)
        {
            upgrades.Add(JsonValue.Create(upgrade));
        }

        var payload = new JsonObject
        {
            ["sid"] = JsonValue.Create(Sid),
            ["upgrades"] = upgrades,
            ["pingInterval"] = JsonValue.Create(_options.PingInterval),
            ["pingTimeout"] = JsonValue.Create(_options.PingTimeout),
            ["maxPayload"] = _options.MaxHttpBufferSize.HasValue
                ? JsonValue.Create(_options.MaxHttpBufferSize.Value)
                : null,
        }.ToJsonString();

        return new EngineIoPacket(EngineIoPacketType.Open, payload);
    }

    /// <summary>
    /// Transitions from <c>opening</c> to <c>open</c>, sends the open handshake packet and schedules the first
    /// heartbeat ping after <see cref="SocketIoServerOptions.PingInterval"/>.
    /// </summary>
    /// <returns>A task that completes when the open packet has been sent.</returns>
    public Task OpenAsync()
    {
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Opening)
            {
                return Task.CompletedTask;
            }

            _state = EngineIoConnectionState.Open;
        }

        var sendTask = SendOpenAndInitialPacketsAsync();
        SchedulePingInterval();
        _diagnostics.ConnectionOpened(Sid, _transport.Name);
        return sendTask;
    }

    private async Task SendOpenAndInitialPacketsAsync()
    {
        await SendFrameCoreAsync(CreateOpenPacket()).ConfigureAwait(false);
        if (!string.IsNullOrEmpty(_options.InitialPacket))
        {
            await SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, _options.InitialPacket))
                .ConfigureAwait(false);
        }
    }

    /// <summary>Legacy alias for <see cref="OpenAsync"/>.</summary>
    /// <returns>A task that completes when the open packet has been sent.</returns>
    public Task SendOpenPacketAsync() => OpenAsync();

    /// <summary>
    /// Sends a packet while the connection is opening/open. Sends during <c>closing</c>/<c>closed</c> are
    /// no-ops, matching Node <c>sendPacket</c>.
    /// </summary>
    /// <param name="packet">Packet to send.</param>
    /// <returns>A task that completes when the packet has been sent or ignored.</returns>
    public Task SendFrameAsync(EngineIoPacket packet)
    {
        ArgumentNullException.ThrowIfNull(packet);

        lock (_sync)
        {
            if (_state is EngineIoConnectionState.Closing or EngineIoConnectionState.Closed)
            {
                return Task.CompletedTask;
            }
        }

        return SendFrameCoreAsync(packet);
    }

    internal async Task SendRawTextFrameAsync(
        ReadOnlyMemory<byte> engineIoTextFrame,
        CancellationToken cancellationToken = default)
    {
        await _writeLock.WaitAsync().ConfigureAwait(false);
        try
        {
            lock (_sync)
            {
                if (_state is EngineIoConnectionState.Closing or EngineIoConnectionState.Closed)
                {
                    return;
                }
            }

            if (_transport is IEngineIoConnectionUtf8Transport utf8Transport)
            {
                await utf8Transport.SendUtf8TextFrameAsync(engineIoTextFrame, cancellationToken).ConfigureAwait(false);
            }
            else
            {
                var socketIoText = Encoding.UTF8.GetString(engineIoTextFrame.Span[1..]);
                await _transport.SendPacketAsync(
                        new EngineIoPacket(EngineIoPacketType.Message, socketIoText),
                        cancellationToken)
                    .ConfigureAwait(false);
            }

            _diagnostics.PacketSent(Sid, PacketTypeName(EngineIoPacketType.Message));
        }
        finally
        {
            _writeLock.Release();
        }
    }

    /// <summary>
    /// Feeds one decoded inbound Engine.IO packet into the connection state machine.
    /// </summary>
    /// <param name="packet">Inbound packet.</param>
    /// <returns>A task that completes when packet handling finishes.</returns>
    public Task ReceivePacketAsync(EngineIoPacket packet) => ReceivePacketCoreAsync(packet, CancellationToken.None);

    internal async Task ReceivePacketCoreAsync(EngineIoPacket packet, CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(packet);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open)
            {
                return;
            }

            _lastActive = _options.TimeProvider.GetUtcNow().UtcDateTime;
        }

        _diagnostics.PacketReceived(Sid, PacketTypeName(packet.Type));
        PacketTypeObserved?.Invoke(packet.Type);
        Packet?.Invoke(packet);

        if (packet.Type != EngineIoPacketType.Pong)
        {
            RefreshPingTimeoutOnce();
        }

        switch (packet.Type)
        {
            case EngineIoPacketType.Pong:
                HandlePong();
                break;

            case EngineIoPacketType.Ping:
                // Protocol v4: client -> server ping is an invalid heartbeat direction.
                await CompleteCloseAsync("transport error", "invalid heartbeat direction", closeTransport: true)
                    .ConfigureAwait(false);
                break;

            case EngineIoPacketType.Message:
                var handler = OnMessageReceived;
                if (handler is not null)
                {
                    await AwaitHandlerTaskAsync(handler(packet), cancellationToken).ConfigureAwait(false);
                }

                var internalHandler = OnMessagePacket;
                if (internalHandler is not null)
                {
                    await AwaitHandlerTaskAsync(internalHandler(packet), cancellationToken).ConfigureAwait(false);
                }

                break;

            case EngineIoPacketType.Close:
                await CompleteCloseAsync("transport close", null, closeTransport: true).ConfigureAwait(false);
                break;
        }
    }

    private static void ObserveLateHandlerFault(Task handlerTask)
    {
        if (handlerTask.IsCompleted)
        {
            _ = handlerTask.Exception;
            return;
        }

        _ = handlerTask.ContinueWith(
            static task => { _ = task.Exception; },
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static async Task AwaitHandlerTaskAsync(Task? handlerTask, CancellationToken cancellationToken)
    {
        if (handlerTask is null)
        {
            return;
        }

        if (cancellationToken.CanBeCanceled)
        {
            try
            {
                await handlerTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                ObserveLateHandlerFault(handlerTask);
                throw;
            }
        }
        else
        {
            await handlerTask.ConfigureAwait(false);
        }
    }

    private async Task ReceiveMessageUtf8Async(ReadOnlyMemory<byte> frame, CancellationToken cancellationToken)
    {
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open)
            {
                return;
            }

            _lastActive = _options.TimeProvider.GetUtcNow().UtcDateTime;
        }

        _diagnostics.PacketReceived(Sid, PacketTypeName(EngineIoPacketType.Message));
        PacketTypeObserved?.Invoke(EngineIoPacketType.Message);

        var packetSubscribers = Packet;
        var publicMessageHandler = OnMessageReceived;
        if (packetSubscribers is not null || publicMessageHandler is not null)
        {
            var packet = EngineIoParser.DecodeTextFrame(
                Encoding.UTF8.GetString(frame.Span),
                _options.MaxHttpBufferSize);
            packetSubscribers?.Invoke(packet);
            RefreshPingTimeoutOnce();
            if (publicMessageHandler is not null)
            {
                await AwaitHandlerTaskAsync(publicMessageHandler(packet), cancellationToken).ConfigureAwait(false);
            }
        }
        else
        {
            RefreshPingTimeoutOnce();
        }

        var utf8Handler = OnMessageUtf8;
        if (utf8Handler is not null)
        {
            await AwaitHandlerTaskAsync(utf8Handler(frame[1..]), cancellationToken).ConfigureAwait(false);
        }
    }

    /// <summary>
    /// Reads and decodes frames from the underlying <see cref="IEngineIoWebSocket"/> until the connection
    /// closes or the token is cancelled. Requires a transport constructed from an
    /// <see cref="IEngineIoWebSocket"/>.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the receive loop ends.</returns>
    public async Task ReceiveLoopAsync(CancellationToken cancellationToken = default)
    {
        if (_webSocket is null)
        {
            throw new InvalidOperationException(
                "ReceiveLoopAsync requires a connection created from an IEngineIoWebSocket transport.");
        }

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(
            cancellationToken,
            _disposeCts.Token,
            _closeSignalCts.Token);
        var token = linkedCts.Token;

        while (true)
        {
            var state = State;
            if (state is EngineIoConnectionState.Closing or EngineIoConnectionState.Closed)
            {
                return;
            }

            EngineIoWebSocketMessage? message;
            try
            {
                message = await _webSocket.ReceiveAsync(token).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                return;
            }
            catch (Exception)
            {
                await HandleTransportErrorAsync().ConfigureAwait(false);
                return;
            }

            if (message is null || message.Type == EngineIoWebSocketMessageType.Close)
            {
                await HandleTransportCloseAsync().ConfigureAwait(false);
                return;
            }

            try
            {
                if (message.Type == EngineIoWebSocketMessageType.Text
                    && message.HasUtf8Text
                    && message.Utf8TextLength > 1
                    && message.Utf8TextBuffer is { } utf8Buffer
                    && utf8Buffer[0] == (byte)'4')
                {
                    try
                    {
                        await ReceiveMessageUtf8Async(
                                utf8Buffer.AsMemory(0, message.Utf8TextLength),
                                token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (token.IsCancellationRequested)
                    {
                        return;
                    }
                    catch (FormatException)
                    {
                        await HandleParseErrorAsync().ConfigureAwait(false);
                        return;
                    }
                    catch (InvalidDataException)
                    {
                        await HandleTransportErrorAsync().ConfigureAwait(false);
                        return;
                    }

                    continue;
                }

                EngineIoPacket packet;
                try
                {
                    if (message.Type == EngineIoWebSocketMessageType.Text)
                    {
                        packet = EngineIoParser.DecodeTextFrame(
                            message.Text ?? string.Empty,
                            _options.MaxHttpBufferSize);
                    }
                    else if (message.Type == EngineIoWebSocketMessageType.Binary)
                    {
                        EngineIoParser.EnsureWithinMaxPayload(message.Data.Length, _options.MaxHttpBufferSize);
                        packet = EngineIoPacket.CreateOwnedBinary(message.Data);
                    }
                    else
                    {
                        continue;
                    }
                }
                catch (FormatException)
                {
                    await HandleParseErrorAsync().ConfigureAwait(false);
                    return;
                }
                catch (InvalidDataException)
                {
                    await HandleTransportErrorAsync().ConfigureAwait(false);
                    return;
                }

                try
                {
                    await ReceivePacketCoreAsync(packet, token).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (token.IsCancellationRequested)
                {
                    return;
                }
            }
            finally
            {
                message.Release();
            }
        }
    }

    /// <summary>
    /// Maps a transport error to Node's <c>transport error</c> close reason and closes the connection.
    /// </summary>
    /// <param name="description">Optional transport error description.</param>
    /// <returns>A task that completes when close handling finishes.</returns>
    public Task HandleTransportErrorAsync(string? description = null) =>
        CompleteCloseAsync("transport error", description, closeTransport: true);

    /// <summary>
    /// Maps a remote transport close to Node's <c>transport close</c> reason.
    /// </summary>
    /// <returns>A task that completes when close handling finishes.</returns>
    public Task HandleTransportCloseAsync() =>
        CompleteCloseAsync("transport close", null, closeTransport: false);

    /// <summary>
    /// Maps a malformed frame to Node's <c>parse error</c> reason and closes the connection/transport.
    /// </summary>
    /// <returns>A task that completes when close handling finishes.</returns>
    public Task HandleParseErrorAsync() =>
        CompleteCloseAsync("parse error", null, closeTransport: true);

    /// <summary>
    /// Server-initiated close: transitions to <c>closing</c>, sends the Engine.IO close frame while the state
    /// is still <c>closing</c> (fixing the legacy dead close-frame path), closes the transport, then enters
    /// <c>closed</c> and emits <c>forced close</c>. Subsequent calls return the same close task/no-op.
    /// </summary>
    /// <returns>A task that completes when the connection is closed.</returns>
    public Task CloseAsync() => CloseAsync(discard: false);

    internal Task CloseAsync(bool discard)
    {
        TaskCompletionSource completion;
        ITimer? pingIntervalTimer;
        ITimer? pingTimeoutTimer;

        lock (_sync)
        {
            if (_state == EngineIoConnectionState.Closed)
            {
                return _closeCompletion?.Task ?? Task.CompletedTask;
            }

            if (_state == EngineIoConnectionState.Closing && _closeCompletion is not null)
            {
                return _closeCompletion.Task;
            }

            _state = EngineIoConnectionState.Closing;
            _hasRefreshedPingTimeout = false;
            pingIntervalTimer = _pingIntervalTimer;
            _pingIntervalTimer = null;
            pingTimeoutTimer = _pingTimeoutTimer;
            _pingTimeoutTimer = null;
            completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _closeCompletion = completion;
        }

        pingIntervalTimer?.Dispose();
        pingTimeoutTimer?.Dispose();
        return RunServerCloseAsync(completion, discard);
    }

    /// <summary>Closes the connection (including a best-effort close frame) and disposes resources.</summary>
    public async ValueTask DisposeAsync()
    {
        if (Interlocked.Exchange(ref _disposeRequested, 1) != 0)
        {
            return;
        }

        try
        {
            await _disposeCts.CancelAsync().ConfigureAwait(false);
        }
        catch (ObjectDisposedException)
        {
        }

        await CloseAsync(discard: true).ConfigureAwait(false);
        CancelCloseSignal();

        WebSocket?.Dispose();
        _disposeCts.Dispose();
        try
        {
            _closeSignalCts.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }

        _writeLock.Dispose();
    }

    private static IEngineIoConnectionTransport CreateWebSocketTransport(
        IEngineIoWebSocket webSocket,
        SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(webSocket);
        return new WebSocketTransport(webSocket, options);
    }

    private static IEngineIoConnectionTransport CreateLegacyTransport(WebSocket webSocket)
    {
        ArgumentNullException.ThrowIfNull(webSocket);
        return new LegacyWebSocketAdapter(webSocket);
    }

    private static IReadOnlyList<string> ResolveUpgrades(
        SocketIoServerOptions options,
        string transportName,
        IReadOnlyList<string>? upgrades)
    {
        if (upgrades is not null)
        {
            return Array.AsReadOnly(upgrades.ToArray());
        }

        return EngineIoUpgradePolicy.GetAvailableUpgrades(options, transportName);
    }

    internal void RaiseUpgrading(string transportName) => Upgrading?.Invoke(transportName);

    internal void RaiseUpgrade(string transportName) => Upgrade?.Invoke(transportName);

    internal async Task AdoptUpgradeTransportAsync(
        IEngineIoConnectionTransport newTransport,
        Action? onTransportAdopted = null)
    {
        ArgumentNullException.ThrowIfNull(newTransport);

        await _writeLock.WaitAsync().ConfigureAwait(false);
        try
        {
            var previousTransport = _transport;
            var drained = new List<EngineIoPacket>();
            if (previousTransport is PollingTransport polling)
            {
                drained.AddRange(polling.DiscardForUpgrade());
            }
            else if (!ReferenceEquals(previousTransport, newTransport))
            {
                await previousTransport.CloseAsync().ConfigureAwait(false);
            }

            _transport = newTransport;
            _webSocket = newTransport as IEngineIoWebSocket;
            onTransportAdopted?.Invoke();

            if (State != EngineIoConnectionState.Closed)
            {
                foreach (var packet in drained)
                {
                    await newTransport.SendPacketAsync(packet).ConfigureAwait(false);
                    _diagnostics.PacketSent(Sid, PacketTypeName(packet.Type));
                }
            }
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private async Task SendFrameCoreAsync(EngineIoPacket packet)
    {
        await _writeLock.WaitAsync().ConfigureAwait(false);
        try
        {
            lock (_sync)
            {
                if (_state is EngineIoConnectionState.Closing or EngineIoConnectionState.Closed)
                {
                    return;
                }
            }

            await _transport.SendPacketAsync(packet).ConfigureAwait(false);
            _diagnostics.PacketSent(Sid, PacketTypeName(packet.Type));
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private void SchedulePingInterval()
    {
        ITimer? previous;
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open)
            {
                return;
            }

            previous = _pingIntervalTimer;
            _pingIntervalTimer = _options.TimeProvider.CreateTimer(
                HandlePingIntervalElapsed,
                this,
                TimeSpan.FromMilliseconds(_options.PingInterval),
                Timeout.InfiniteTimeSpan);
        }

        previous?.Dispose();
    }

    private static void HandlePingIntervalElapsed(object? state) =>
        ((EngineIoConnection)state!).HandlePingIntervalElapsedCore();

    private void HandlePingIntervalElapsedCore()
    {
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open)
            {
                return;
            }

            _hasRefreshedPingTimeout = false;
        }

        var sendTask = SendFrameCoreAsync(new EngineIoPacket(EngineIoPacketType.Ping, string.Empty));
        if (!sendTask.IsCompleted)
        {
            _ = ObserveTimerSendAsync(sendTask);
        }
        else if (sendTask.IsFaulted)
        {
            _ = sendTask.Exception;
        }

        ResetPingTimeout();
    }

    private async Task ObserveTimerSendAsync(Task sendTask)
    {
        try
        {
            await sendTask.ConfigureAwait(false);
        }
        catch (Exception)
        {
            await HandleTransportErrorAsync().ConfigureAwait(false);
        }
    }

    private void ResetPingTimeout()
    {
        ITimer? previous;
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open)
            {
                return;
            }

            previous = _pingTimeoutTimer;
            _pingTimeoutTimer = _options.TimeProvider.CreateTimer(
                HandlePingTimeoutElapsed,
                this,
                TimeSpan.FromMilliseconds(_options.PingTimeout),
                Timeout.InfiniteTimeSpan);
        }

        previous?.Dispose();
    }

    private static void HandlePingTimeoutElapsed(object? state) =>
        ((EngineIoConnection)state!).HandlePingTimeoutElapsedCore();

    private void HandlePingTimeoutElapsedCore()
    {
        if (State == EngineIoConnectionState.Closed)
        {
            return;
        }

        _ = CompleteCloseAsync("ping timeout", null, closeTransport: true);
    }

    private void RefreshPingTimeoutOnce()
    {
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open
                || _pingTimeoutTimer is null
                || _hasRefreshedPingTimeout)
            {
                return;
            }

            _hasRefreshedPingTimeout = true;
            _pingTimeoutTimer.Change(
                TimeSpan.FromMilliseconds(_options.PingTimeout),
                Timeout.InfiniteTimeSpan);
        }
    }

    private void HandlePong()
    {
        ITimer? timeoutTimer;
        ITimer? previousIntervalTimer;
        lock (_sync)
        {
            if (_state != EngineIoConnectionState.Open)
            {
                return;
            }

            timeoutTimer = _pingTimeoutTimer;
            _pingTimeoutTimer = null;
            previousIntervalTimer = _pingIntervalTimer;
            _pingIntervalTimer = _options.TimeProvider.CreateTimer(
                HandlePingIntervalElapsed,
                this,
                TimeSpan.FromMilliseconds(_options.PingInterval),
                Timeout.InfiniteTimeSpan);
        }

        timeoutTimer?.Dispose();
        previousIntervalTimer?.Dispose();
        Heartbeat?.Invoke();
    }

    private Task CompleteCloseAsync(string reason, string? description, bool closeTransport)
    {
        TaskCompletionSource completion;
        ITimer? pingIntervalTimer;
        ITimer? pingTimeoutTimer;

        lock (_sync)
        {
            if (_state == EngineIoConnectionState.Closed)
            {
                return _closeCompletion?.Task ?? Task.CompletedTask;
            }

            if (_state == EngineIoConnectionState.Closing)
            {
                return _closeCompletion?.Task ?? Task.CompletedTask;
            }

            _state = EngineIoConnectionState.Closed;
            _closeReason = reason;
            _closeDescription = description;
            _hasRefreshedPingTimeout = false;
            pingIntervalTimer = _pingIntervalTimer;
            _pingIntervalTimer = null;
            pingTimeoutTimer = _pingTimeoutTimer;
            _pingTimeoutTimer = null;
            completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _closeCompletion = completion;
        }

        pingIntervalTimer?.Dispose();
        pingTimeoutTimer?.Dispose();
        return RunCompleteCloseAsync(completion, reason, description, closeTransport);
    }

    private async Task RunCompleteCloseAsync(
        TaskCompletionSource completion,
        string reason,
        string? description,
        bool closeTransport)
    {
        try
        {
            if (closeTransport)
            {
                await TryCloseTransportAsync(discard: true).ConfigureAwait(false);
            }

            CancelCloseSignal();
            SignalClosed(reason, description);
        }
        finally
        {
            completion.TrySetResult();
        }
    }

    private async Task RunServerCloseAsync(TaskCompletionSource completion, bool discard)
    {
        try
        {
            if (!discard && _transport is PollingTransport polling)
            {
                await polling.CloseAsync(discard: false).ConfigureAwait(false);
                _diagnostics.PacketSent(Sid, PacketTypeName(EngineIoPacketType.Close));
            }
            else
            {
                await TrySendCloseFrameAsync().ConfigureAwait(false);
                await TryCloseTransportAsync(discard).ConfigureAwait(false);
            }
        }
        finally
        {
            CancelCloseSignal();
            lock (_sync)
            {
                _state = EngineIoConnectionState.Closed;
                _closeReason = "forced close";
                _closeDescription = null;
            }

            try
            {
                SignalClosed("forced close", null);
            }
            finally
            {
                completion.TrySetResult();
            }
        }
    }

    private async Task TrySendCloseFrameAsync()
    {
        await _writeLock.WaitAsync().ConfigureAwait(false);
        try
        {
            if (State == EngineIoConnectionState.Closed)
            {
                return;
            }

            var closePacket = new EngineIoPacket(EngineIoPacketType.Close, string.Empty);
            await _transport.SendPacketAsync(closePacket).ConfigureAwait(false);
            _diagnostics.PacketSent(Sid, PacketTypeName(EngineIoPacketType.Close));
        }
        catch (Exception)
        {
            // Close is best-effort: still close the transport and enter the closed state.
        }
        finally
        {
            _writeLock.Release();
        }
    }

    private async Task TryCloseTransportAsync(bool discard)
    {
        try
        {
            if (_transport is PollingTransport polling)
            {
                await polling.CloseAsync(discard).ConfigureAwait(false);
            }
            else
            {
                await _transport.CloseAsync().ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
            // Close is best-effort and must always reach the closed state.
        }
    }

    private void CancelCloseSignal()
    {
        try
        {
            _closeSignalCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
        catch (AggregateException)
        {
        }
    }

    private void SignalClosed(string reason, string? description)
    {
        Action<string, string?>? handler;
        lock (_sync)
        {
            if (_closedSignaled)
            {
                return;
            }

            _closedSignaled = true;
            handler = Closed;
        }

        _diagnostics.ConnectionClosed(Sid, reason);
        handler?.Invoke(reason, description);
    }

    private static string PacketTypeName(EngineIoPacketType type) =>
        type.ToString().ToLowerInvariant();
}
