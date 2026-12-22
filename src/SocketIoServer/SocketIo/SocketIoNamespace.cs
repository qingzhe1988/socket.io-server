using System.Collections.ObjectModel;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.SocketIo;

/// <summary>
/// Concrete Socket.IO namespace implementing the public <see cref="ISocketIoNamespace"/> contract,
/// the adapter-facing <see cref="IAdapterNamespace"/> view and the
/// <see cref="ISocketIoClientNamespaceHandler"/> lifecycle hooks used by <see cref="SocketIoClient"/>.
/// </summary>
/// <remarks>
/// Only static namespaces are supported. Middleware runs sequentially in registration order with
/// Node callback semantics: <c>next()</c>/<c>next(null)</c> continue the chain, <c>next(error)</c>
/// short-circuits, and synchronous throws or rejected middleware tasks are normalized into
/// <see cref="SocketIoMiddlewareException"/> values sent through <c>CONNECT_ERROR</c>.
/// </remarks>
public partial class SocketIoNamespace : ISocketIoNamespace, IAdapterNamespace, ISocketIoClientNamespaceHandler, IAdapterAckIdAllocator
{
    private readonly object _gate = new();
    private int _nextAckId;
    private readonly SocketIoServerOptions _options;
    private readonly string _name;
    private IAdapter _adapter;
    private readonly List<SocketIoMiddleware> _middleware = new();
    private readonly List<SocketIoConnectionEventHandler> _connectionHandlers = new();
    private readonly Dictionary<string, SocketIoSocket> _sockets = new(StringComparer.Ordinal);
    private readonly Dictionary<string, SocketIoSocket> _preConnectSockets = new(StringComparer.Ordinal);
    private readonly Dictionary<string, (SocketIoClient Client, Action<string, string?> Handler)> _preConnectCloseHandlers =
        new(StringComparer.Ordinal);

    /// <summary>Creates the root namespace with default options.</summary>
    public SocketIoNamespace()
        : this("/", new SocketIoServerOptions())
    {
    }

    /// <summary>Creates a namespace with the supplied name and default options.</summary>
    /// <param name="name">Namespace name such as <c>/</c> or <c>/sdtus</c>.</param>
    public SocketIoNamespace(string name)
        : this(name, new SocketIoServerOptions())
    {
    }

    /// <summary>Creates a namespace with the supplied name and server options.</summary>
    /// <param name="name">Namespace name such as <c>/</c> or <c>/sdtus</c>.</param>
    /// <param name="options">Server options supplying the adapter factory, time source and diagnostics.</param>
    public SocketIoNamespace(string name, SocketIoServerOptions options)
        : this(name, options, (options ?? throw new ArgumentNullException(nameof(options))).AdapterFactory)
    {
    }

    internal SocketIoNamespace(
        string name,
        SocketIoServerOptions options,
        Func<SocketIoNamespace, IAdapter>? adapterFactory)
    {
        _options = (options ?? throw new ArgumentNullException(nameof(options))).Validate();
        var normalized = SocketIoClientNamespaceRegistry.NormalizeNamespace(name);
        if (!SocketIoParser.IsValidNamespace(normalized))
        {
            throw new ArgumentException($"Invalid namespace '{name}'.", nameof(name));
        }

        _name = normalized;
        _adapter = adapterFactory?.Invoke(this)
            ?? (_options.ConnectionStateRecovery is not null
                ? new SessionAwareAdapter(this, _options.TimeProvider, _options.ConnectionStateRecovery)
                : new InMemoryAdapter(this, _options.TimeProvider));
        if (_adapter is null)
        {
            throw new InvalidOperationException("AdapterFactory returned null.");
        }

        ObserveAdapterInit(_adapter.InitAsync());
    }

    /// <inheritdoc />
    public string Name => _name;

    /// <inheritdoc />
    public IAdapter Adapter => Volatile.Read(ref _adapter);

    /// <inheritdoc />
    public IReadOnlyDictionary<string, SocketIoSocket> Sockets
    {
        get
        {
            lock (_gate)
            {
                return new ReadOnlyDictionary<string, SocketIoSocket>(
                    new Dictionary<string, SocketIoSocket>(_sockets, StringComparer.Ordinal));
            }
        }
    }

    IReadOnlyDictionary<string, IAdapterLocalSocket> IAdapterNamespace.Sockets
    {
        get
        {
            lock (_gate)
            {
                var snapshot = new Dictionary<string, IAdapterLocalSocket>(_sockets.Count, StringComparer.Ordinal);
                foreach (var pair in _sockets)
                {
                    snapshot[pair.Key] = pair.Value;
                }

                return new ReadOnlyDictionary<string, IAdapterLocalSocket>(snapshot);
            }
        }
    }

    internal SocketIoServerOptions Options => _options;

    internal int PreConnectSocketCount
    {
        get
        {
            lock (_gate)
            {
                return _preConnectSockets.Count;
            }
        }
    }

    /// <inheritdoc />
    public void Use(SocketIoMiddleware middleware)
    {
        ArgumentNullException.ThrowIfNull(middleware);
        lock (_gate)
        {
            _middleware.Add(middleware);
        }
    }

    /// <inheritdoc />
    public void OnConnection(SocketIoConnectionEventHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        lock (_gate)
        {
            _connectionHandlers.Add(handler);
        }
    }

    int IAdapterAckIdAllocator.NextAckId() => Interlocked.Increment(ref _nextAckId) - 1;

    /// <inheritdoc />
    public IBroadcastOperator To(string room) => CreateBroadcastOperator().To(room);

    /// <inheritdoc />
    public IBroadcastOperator To(IReadOnlyCollection<string> rooms) => CreateBroadcastOperator().To(rooms);

    /// <inheritdoc />
    public IBroadcastOperator In(string room) => CreateBroadcastOperator().In(room);

    /// <inheritdoc />
    public IBroadcastOperator In(IReadOnlyCollection<string> rooms) => CreateBroadcastOperator().In(rooms);

    /// <inheritdoc />
    public IBroadcastOperator Except(string room) => CreateBroadcastOperator().Except(room);

    /// <inheritdoc />
    public IBroadcastOperator Except(IReadOnlyCollection<string> rooms) => CreateBroadcastOperator().Except(rooms);

    /// <inheritdoc />
    public IBroadcastOperator Local() => CreateBroadcastOperator().Local();

    /// <inheritdoc />
    public IBroadcastOperator Timeout(int timeoutMs) => CreateBroadcastOperator().Timeout(timeoutMs);

    /// <inheritdoc />
    public Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(
        CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().FetchSocketsAsync(cancellationToken);

    /// <inheritdoc />
    public Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(
        int timeoutMs,
        CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().Timeout(timeoutMs).FetchSocketsAsync(cancellationToken);

    /// <inheritdoc />
    public Task DisconnectSocketsAsync(bool close = false, CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().DisconnectSocketsAsync(close, cancellationToken);

    /// <inheritdoc />
    public Task SocketsJoinAsync(string room, CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().SocketsJoinAsync(room, cancellationToken);

    /// <inheritdoc />
    public Task SocketsJoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().SocketsJoinAsync(rooms, cancellationToken);

    /// <inheritdoc />
    public Task SocketsLeaveAsync(string room, CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().SocketsLeaveAsync(room, cancellationToken);

    /// <inheritdoc />
    public Task SocketsLeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().SocketsLeaveAsync(rooms, cancellationToken);

    internal BroadcastOperator CreateBroadcastOperator() =>
        new(
            Adapter,
            this,
            this,
            _name,
            new HashSet<string>(StringComparer.Ordinal),
            new HashSet<string>(StringComparer.Ordinal),
            new BroadcastFlags());

    /// <inheritdoc />
    public async Task<SocketIoClientConnectResult> ConnectAsync(
        SocketIoClientConnectContext context,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(context);
        var recoveryOptions = _options.ConnectionStateRecovery;
        SocketIoRecoveredSession? recovered = null;
        if (recoveryOptions is not null
            && Adapter is IConnectionStateRecoveryAdapter recoveryAdapter
            && TryGetRecoveryCredentials(context.Handshake.Auth, out var privateSessionId, out var offset))
        {
            try
            {
                recovered = await recoveryAdapter
                    .RestoreSessionAsync(privateSessionId, offset, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                throw;
            }
            catch (Exception)
            {
                recovered = null;
            }

            if (recovered is not null)
            {
                lock (_gate)
                {
                    if (string.IsNullOrEmpty(recovered.SocketId)
                        || _sockets.ContainsKey(recovered.SocketId)
                        || _preConnectSockets.ContainsKey(recovered.SocketId))
                    {
                        recovered = null;
                    }
                }
            }
        }

        var socketId = recovered?.SocketId ?? context.SocketId;
        var sessionId = recovered?.PrivateSessionId
            ?? (recoveryOptions is null
                ? null
                : EngineIoSidGenerator.GenerateUniqueId(id =>
                    string.Equals(id, socketId, StringComparison.Ordinal)
                    || _sockets.ContainsKey(id)
                    || _preConnectSockets.ContainsKey(id)));
        var socket = new SocketIoSocket(
            this,
            context.Client,
            socketId,
            context.Handshake,
            context.Client.Connection,
            sessionId,
            recovered);
        if (recovered is not null)
        {
            await Adapter.AddAll(socket.Id, recovered.Rooms, cancellationToken).ConfigureAwait(false);
        }

        Action<string, string?> closeHandler = null!;
        closeHandler = (_, _) =>
        {
            lock (_gate)
            {
                _preConnectCloseHandlers.Remove(socket.Id);
            }

            context.Client.Closed -= closeHandler;
            RemoveSocketEverywhere(socket);
            _ = socket.AbandonAsync(CancellationToken.None);
        };
        lock (_gate)
        {
            _preConnectSockets[socket.Id] = socket;
            _preConnectCloseHandlers[socket.Id] = (context.Client, closeHandler);
        }

        context.Client.Closed += closeHandler;

        SocketIoMiddlewareException? error = null;
        if (recovered is null || recoveryOptions?.SkipMiddlewares != true)
        {
            try
            {
                error = await RunMiddlewareAsync(socket, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException)
            {
                await CleanupPreConnectAsync(socket, CancellationToken.None).ConfigureAwait(false);
                throw;
            }
            catch (Exception exception)
            {
                error = NormalizeMiddlewareException(exception);
            }
        }

        if (error is not null)
        {
            await CleanupPreConnectAsync(socket, CancellationToken.None).ConfigureAwait(false);
            return SocketIoClientConnectResult.Reject(error);
        }

        return SocketIoClientConnectResult.Accept(socket);
    }

    /// <inheritdoc />
    public async Task OnSocketConnectedAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(client);
        ArgumentNullException.ThrowIfNull(socket);

        if (client.IsClosed)
        {
            await CleanupPreConnectAsync(socket, CancellationToken.None).ConfigureAwait(false);
            return;
        }

        lock (_gate)
        {
            if (!_preConnectSockets.TryGetValue(socket.Id, out var pending)
                || !ReferenceEquals(pending, socket))
            {
                return;
            }

            _preConnectSockets.Remove(socket.Id);
            if (_preConnectCloseHandlers.Remove(socket.Id, out var closeRegistration))
            {
                closeRegistration.Client.Closed -= closeRegistration.Handler;
            }

            _sockets[socket.Id] = socket;
        }

        try
        {
            await socket.MarkConnectedAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            RemoveSocketEverywhere(socket);
            await socket.AbandonAsync(CancellationToken.None).ConfigureAwait(false);
            throw;
        }

        _options.Diagnostics.SocketConnected(_name, socket.Id);

        List<SocketIoConnectionEventHandler> handlers;
        lock (_gate)
        {
            handlers = new List<SocketIoConnectionEventHandler>(_connectionHandlers);
        }

        foreach (var handler in handlers)
        {
            try
            {
                var task = handler(socket);
                if (task is not null)
                {
                    await task.ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // Connection listener failures must not break the remaining handlers or bridge state.
            }
        }
    }

    /// <inheritdoc />
    public Task HandlePacketAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        SocketIoDecodedPacket packet,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        ArgumentNullException.ThrowIfNull(packet);
        if (packet.Type is not (SocketIoPacketType.Event or SocketIoPacketType.Ack))
        {
            return Task.CompletedTask;
        }

        return socket.HandleInboundPacketAsync(packet, cancellationToken);
    }

    /// <inheritdoc />
    public async Task DisconnectAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        string reason,
        string? description,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        if (!socket.Connected)
        {
            await CleanupPreConnectAsync(socket, CancellationToken.None).ConfigureAwait(false);
            return;
        }

        await socket
            .HandleBridgeDisconnectAsync(reason, description, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task AbandonConnectAsync(
        SocketIoClient client,
        SocketIoSocket socket,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(socket);
        return CleanupPreConnectAsync(socket, CancellationToken.None);
    }

    private static bool TryGetRecoveryCredentials(
        System.Text.Json.Nodes.JsonObject auth,
        out string privateSessionId,
        out string offset)
    {
        privateSessionId = string.Empty;
        offset = string.Empty;
        if (!auth.TryGetPropertyValue("pid", out var pidNode)
            || !auth.TryGetPropertyValue("offset", out var offsetNode)
            || pidNode is not System.Text.Json.Nodes.JsonValue pidValue
            || offsetNode is not System.Text.Json.Nodes.JsonValue offsetValue)
        {
            return false;
        }

        if (!pidValue.TryGetValue<string>(out var pid)
            || !offsetValue.TryGetValue<string>(out var lastOffset)
            || string.IsNullOrEmpty(pid)
            || string.IsNullOrEmpty(lastOffset))
        {
            return false;
        }

        privateSessionId = pid;
        offset = lastOffset;
        return true;
    }

    internal void RemoveSocketEverywhere(SocketIoSocket socket)
    {
        lock (_gate)
        {
            if (_sockets.TryGetValue(socket.Id, out var current) && ReferenceEquals(current, socket))
            {
                _sockets.Remove(socket.Id);
            }

            if (_preConnectSockets.TryGetValue(socket.Id, out var pending)
                && ReferenceEquals(pending, socket))
            {
                _preConnectSockets.Remove(socket.Id);
            }
        }
    }

    private async Task<SocketIoMiddlewareException?> RunMiddlewareAsync(
        SocketIoSocket socket,
        CancellationToken cancellationToken)
    {
        SocketIoMiddleware[] snapshot;
        lock (_gate)
        {
            snapshot = _middleware.ToArray();
        }

        foreach (var middleware in snapshot)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var nextCompletion = new TaskCompletionSource<SocketIoMiddlewareException?>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            var nextCalled = 0;

            Task Next(SocketIoMiddlewareException? error = null)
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
                middlewareTask = middleware(socket, Next) ?? Task.CompletedTask;
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception exception)
            {
                return NormalizeMiddlewareException(exception);
            }

            if (!middlewareTask.IsCompletedSuccessfully)
            {
                _ = ObserveMiddlewareFailureAsync(middlewareTask, nextCompletion, cancellationToken);
            }

            if (Volatile.Read(ref nextCalled) != 0)
            {
                var immediateError = await nextCompletion.Task
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
                if (immediateError is not null)
                {
                    return immediateError;
                }

                continue;
            }

            var error = await nextCompletion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
            if (error is not null)
            {
                return error;
            }
        }

        return null;
    }

    private static async Task ObserveMiddlewareFailureAsync(
        Task middlewareTask,
        TaskCompletionSource<SocketIoMiddlewareException?> completion,
        CancellationToken cancellationToken)
    {
        try
        {
            if (cancellationToken.CanBeCanceled)
            {
                await middlewareTask.WaitAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await middlewareTask.ConfigureAwait(false);
            }
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            ObserveLateMiddlewareFault(middlewareTask);
            completion.TrySetCanceled(cancellationToken);
        }
        catch (Exception exception)
        {
            completion.TrySetResult(NormalizeMiddlewareException(exception));
        }
    }

    private static void ObserveLateMiddlewareFault(Task middlewareTask)
    {
        if (middlewareTask.IsCompleted)
        {
            _ = middlewareTask.Exception;
            return;
        }

        _ = middlewareTask.ContinueWith(
            static task => { _ = task.Exception; },
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static SocketIoMiddlewareException NormalizeMiddlewareException(Exception exception)
    {
        if (exception is SocketIoMiddlewareException middlewareException)
        {
            return middlewareException;
        }

        if (exception is AggregateException aggregate)
        {
            var inner = aggregate.InnerExceptions.Count == 1
                ? aggregate.InnerExceptions[0]
                : aggregate;
            if (inner is SocketIoMiddlewareException innerMiddlewareException)
            {
                return innerMiddlewareException;
            }

            return new SocketIoMiddlewareException(inner.Message, null, inner);
        }

        return new SocketIoMiddlewareException(exception.Message, null, exception);
    }

    private async Task CleanupPreConnectAsync(SocketIoSocket socket, CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            if (_preConnectCloseHandlers.Remove(socket.Id, out var registration))
            {
                registration.Client.Closed -= registration.Handler;
            }
        }

        RemoveSocketEverywhere(socket);
        await socket.AbandonAsync(cancellationToken).ConfigureAwait(false);
    }

    private static void ObserveAdapterInit(Task initTask)
    {
        if (initTask is null)
        {
            return;
        }

        if (initTask.IsFaulted)
        {
            _ = initTask.Exception;
            return;
        }

        if (initTask.IsCompleted)
        {
            return;
        }

        _ = initTask.ContinueWith(
            static task => _ = task.Exception,
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }
}
