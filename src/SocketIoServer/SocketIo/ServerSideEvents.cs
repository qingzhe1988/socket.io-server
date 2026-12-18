using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Adapter-facing target used to dispatch an incoming server-side event received from a peer server
/// to the local namespace handlers. Implemented by <see cref="SocketIoNamespace"/>.
/// </summary>
public interface ISocketIoServerSideEmitTarget
{
    /// <summary>
    /// Dispatches a server-side event from a peer server to the registered local handlers.
    /// </summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">JSON-compatible event arguments in wire order.</param>
    /// <param name="ack">
    /// Optional acknowledgement callback for <c>serverSideEmitWithAck</c>; invoked at most once with
    /// the handler's response value (the first acknowledged argument, or <see langword="null"/> when
    /// the handler acknowledges with no arguments). <see langword="null"/> for a no-ack emit.
    /// </param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DispatchServerSideEmitAsync(
        string eventName,
        object?[] args,
        Func<object?, Task>? ack = null,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// Server-side event handler registration, peer dispatch and acknowledgement tracking for
/// <see cref="SocketIoNamespace"/>.
/// </summary>
public partial class SocketIoNamespace : ISocketIoServerSideEmitTarget
{
    private static readonly HashSet<string> ReservedServerSideEventNames =
        new(StringComparer.Ordinal)
        {
            "connect",
            "connection",
            "new_namespace",
        };

    private readonly object _serverSideGate = new();
    private readonly Dictionary<string, List<ServerSideEventHandler>> _serverSideHandlers =
        new(StringComparer.Ordinal);
    private readonly Dictionary<long, PendingServerSideEmitRequest> _pendingServerSideEmits = new();
    private long _nextServerSideEmitRequestId;

    /// <summary>Number of in-flight <c>ServerSideEmitWithAckAsync</c> requests owned by this namespace.</summary>
    internal int PendingServerSideEmitRequestCount
    {
        get
        {
            lock (_serverSideGate)
            {
                return _pendingServerSideEmits.Count;
            }
        }
    }

    /// <summary>Registers a handler for server-side events emitted by peer servers.</summary>
    /// <param name="eventName">Server-side event name.</param>
    /// <param name="handler">Handler receiving event arguments and an ack responder.</param>
    public void OnServerSideEvent(string eventName, ServerSideEventHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        ValidateServerSideEventName(eventName);
        lock (_serverSideGate)
        {
            if (!_serverSideHandlers.TryGetValue(eventName, out var handlers))
            {
                handlers = new List<ServerSideEventHandler>();
                _serverSideHandlers[eventName] = handlers;
            }

            handlers.Add(handler);
        }
    }

    /// <summary>Emits a server-side event to peer servers without waiting for acknowledgement.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">JSON-compatible event arguments.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task ServerSideEmitAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default)
    {
        ValidateServerSideEmitEventName(eventName);
        var normalizedArgs = NormalizeServerSideEventArgs(args);
        cancellationToken.ThrowIfCancellationRequested();
        var packet = new ServerSideEmitPacket(eventName, normalizedArgs);
        return Adapter.ServerSideEmit(packet, cancellationToken);
    }

    /// <summary>Emits a server-side event and waits for peer server acknowledgements.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">JSON-compatible event arguments.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default)
    {
        ValidateServerSideEmitEventName(eventName);
        var normalizedArgs = NormalizeServerSideEventArgs(args);
        cancellationToken.ThrowIfCancellationRequested();
        return ServerSideEmitWithAckCoreAsync(eventName, normalizedArgs, timeoutMs: null, cancellationToken);
    }

    /// <summary>
    /// Emits a server-side event and waits for peer server acknowledgements with an explicit timeout.
    /// </summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">JSON-compatible event arguments.</param>
    /// <param name="timeoutMs">Timeout in milliseconds; zero or a positive number.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckAsync(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default)
    {
        ValidateServerSideEmitEventName(eventName);
        if (timeoutMs < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeoutMs),
                timeoutMs,
                "timeoutMs must be zero or a positive number of milliseconds.");
        }

        var normalizedArgs = NormalizeServerSideEventArgs(args);
        cancellationToken.ThrowIfCancellationRequested();
        return ServerSideEmitWithAckCoreAsync(eventName, normalizedArgs, timeoutMs, cancellationToken);
    }

    /// <inheritdoc />
    public async Task DispatchServerSideEmitAsync(
        string eventName,
        object?[] args,
        Func<object?, Task>? ack = null,
        CancellationToken cancellationToken = default)
    {
        ValidateServerSideEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();
        var normalizedArgs = NormalizeServerSideEventArgs(args);

        List<ServerSideEventHandler> handlers;
        lock (_serverSideGate)
        {
            if (!_serverSideHandlers.TryGetValue(eventName, out var registered) || registered.Count == 0)
            {
                return;
            }

            handlers = new List<ServerSideEventHandler>(registered);
        }

        var ackInvoked = 0;
        Func<object?[], Task> contextAck;
        if (ack is null)
        {
            contextAck = static _ => Task.CompletedTask;
        }
        else
        {
            var responseHandler = ack;
            contextAck = responseArgs =>
            {
                if (Interlocked.Exchange(ref ackInvoked, 1) != 0)
                {
                    return Task.CompletedTask;
                }

                var normalizedResponse = NormalizeServerSideEventArgs(responseArgs);
                var response = normalizedResponse.Length == 0 ? null : normalizedResponse[0];
                return responseHandler(response);
            };
        }

        foreach (var handler in handlers)
        {
            cancellationToken.ThrowIfCancellationRequested();
            var context = new ServerSideEventContext(eventName, normalizedArgs, contextAck);
            try
            {
                var task = handler(context);
                if (task is not null)
                {
                    await task.ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // A failing server-side listener must not break dispatch or other registered handlers.
            }
        }
    }

    /// <summary>
    /// Fails all in-flight server-side emit requests owned by this namespace and releases their timers.
    /// Intended to be called from server shutdown (<c>CloseAsync</c>) so callers never hang.
    /// </summary>
    /// <param name="reason">Error text reported to pending callers.</param>
    internal void FailPendingServerSideEmits(string reason)
    {
        if (string.IsNullOrWhiteSpace(reason))
        {
            reason = "server shutting down";
        }

        List<PendingServerSideEmitRequest> pending;
        List<ITimer> timers = new();
        lock (_serverSideGate)
        {
            if (_pendingServerSideEmits.Count == 0)
            {
                return;
            }

            pending = _pendingServerSideEmits.Values.ToList();
            _pendingServerSideEmits.Clear();
            foreach (var request in pending)
            {
                request.Completed = true;
                if (request.Timer is not null)
                {
                    timers.Add(request.Timer);
                    request.Timer = null;
                }
            }
        }

        foreach (var timer in timers)
        {
            DisposeServerSideTimer(timer);
        }

        foreach (var request in pending)
        {
            request.Completion.TrySetResult(new SocketIoServerSideEmitResult(null, reason));
        }
    }

    private async Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckCoreAsync(
        string eventName,
        object?[] args,
        int? timeoutMs,
        CancellationToken cancellationToken)
    {
        var expectedPeers = 0;
        if (timeoutMs.HasValue)
        {
            var serverCount = await Adapter.ServerCountAsync(cancellationToken).ConfigureAwait(false);
            expectedPeers = Math.Max(0, serverCount - 1);
        }

        var requestId = Interlocked.Increment(ref _nextServerSideEmitRequestId);
        var pending = new PendingServerSideEmitRequest();
        lock (_serverSideGate)
        {
            _pendingServerSideEmits[requestId] = pending;
        }

        if (timeoutMs is int timeout)
        {
            ITimer? timer;
            try
            {
                timer = _options.TimeProvider.CreateTimer(
                    static state =>
                    {
                        var timerState = (PendingServerSideEmitTimerState)state!;
                        timerState.Owner.HandleServerSideEmitTimeout(timerState.RequestId, timerState.ExpectedPeers);
                    },
                    new PendingServerSideEmitTimerState(this, requestId, expectedPeers),
                    TimeSpan.FromMilliseconds(timeout),
                    System.Threading.Timeout.InfiniteTimeSpan);
            }
            catch
            {
                _ = TakePendingServerSideEmit(requestId, out _);
                throw;
            }

            var disposeTimer = false;
            lock (_serverSideGate)
            {
                if (pending.Completed)
                {
                    disposeTimer = true;
                }
                else
                {
                    pending.Timer = timer;
                }
            }

            if (disposeTimer)
            {
                DisposeServerSideTimer(timer);
            }
        }

        var packet = new ServerSideEmitPacket(
            eventName,
            args,
            result => CompleteServerSideEmitFromAdapter(requestId, result));
        Task sendTask;
        try
        {
            sendTask = Adapter.ServerSideEmit(packet, cancellationToken)
                ?? throw new InvalidOperationException("Adapter ServerSideEmit returned a null task.");
        }
        catch
        {
            _ = TakePendingServerSideEmit(requestId, out _);
            throw;
        }

        _ = ObserveServerSideEmitSendAsync(sendTask, requestId);

        try
        {
            return await pending.Completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            CancelPendingServerSideEmit(requestId, cancellationToken);
            throw;
        }
    }

    private async Task ObserveServerSideEmitSendAsync(Task sendTask, long requestId)
    {
        try
        {
            await sendTask.ConfigureAwait(false);
        }
        catch (Exception error)
        {
            var pending = TakePendingServerSideEmit(requestId, out _);
            if (pending is null)
            {
                return;
            }

            pending.Completion.TrySetException(error);
        }
    }

    private Task CompleteServerSideEmitFromAdapter(long requestId, SocketIoServerSideEmitResult? result)
    {
        var pending = TakePendingServerSideEmit(requestId, out _);
        if (pending is null)
        {
            return Task.CompletedTask;
        }

        pending.Completion.TrySetResult(
            result ?? new SocketIoServerSideEmitResult(
                null,
                "serverSideEmit acknowledgement callback received a null result."));
        return Task.CompletedTask;
    }

    private void HandleServerSideEmitTimeout(long requestId, int expectedPeers)
    {
        var pending = TakePendingServerSideEmit(requestId, out _);
        if (pending is null)
        {
            return;
        }

        _options.Diagnostics.AckTimeout("serverSideEmit");
        pending.Completion.TrySetResult(SocketIoServerSideEmitResult.TimedOut(0, expectedPeers));
    }

    private void CancelPendingServerSideEmit(long requestId, CancellationToken cancellationToken)
    {
        var pending = TakePendingServerSideEmit(requestId, out _);
        if (pending is null)
        {
            return;
        }

        pending.Completion.TrySetCanceled(cancellationToken);
    }

    private PendingServerSideEmitRequest? TakePendingServerSideEmit(long requestId, out ITimer? timer)
    {
        timer = null;
        PendingServerSideEmitRequest? pending;
        lock (_serverSideGate)
        {
            if (!_pendingServerSideEmits.TryGetValue(requestId, out pending) || pending.Completed)
            {
                return null;
            }

            pending.Completed = true;
            _pendingServerSideEmits.Remove(requestId);
            timer = pending.Timer;
            pending.Timer = null;
        }

        DisposeServerSideTimer(timer);
        return pending;
    }

    private static void DisposeServerSideTimer(ITimer? timer)
    {
        if (timer is null)
        {
            return;
        }

        try
        {
            timer.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    private static void ValidateServerSideEventName(string eventName)
    {
        if (string.IsNullOrWhiteSpace(eventName))
        {
            throw new ArgumentException("Event name must be a non-empty string.", nameof(eventName));
        }
    }

    private static void ValidateServerSideEmitEventName(string eventName)
    {
        ValidateServerSideEventName(eventName);
        if (ReservedServerSideEventNames.Contains(eventName))
        {
            throw new ArgumentException($"\"{eventName}\" is a reserved event name");
        }
    }

    private static object?[] NormalizeServerSideEventArgs(object?[]? args)
    {
        if (args is null || args.Length == 0)
        {
            return Array.Empty<object?>();
        }

        var normalized = new object?[args.Length];
        for (var index = 0; index < args.Length; index++)
        {
            try
            {
                var node = ProtocolValue.ToJsonNode(args[index]);
                normalized[index] = ProtocolValue.FromJsonNode(node);
            }
            catch (NotSupportedException exception)
            {
                throw new NotSupportedException(
                    $"Server-side event arguments must be JSON-only; argument at index {index} is unsupported: {exception.Message}",
                    exception);
            }
        }

        return normalized;
    }

    private sealed class PendingServerSideEmitRequest
    {
        public TaskCompletionSource<SocketIoServerSideEmitResult> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public ITimer? Timer { get; set; }

        public bool Completed { get; set; }
    }

    private sealed class PendingServerSideEmitTimerState
    {
        public PendingServerSideEmitTimerState(
            SocketIoNamespace owner,
            long requestId,
            int expectedPeers)
        {
            Owner = owner;
            RequestId = requestId;
            ExpectedPeers = expectedPeers;
        }

        public SocketIoNamespace Owner { get; }

        public long RequestId { get; }

        public int ExpectedPeers { get; }
    }
}

/// <summary>
/// Server-level server-side event API forwarding to the root namespace.
/// </summary>
public partial class SocketIoServer
{
    /// <summary>
    /// Registers a handler for server-side events emitted by peer servers on the root namespace.
    /// Compatibility alias for <see cref="OnServerSideEvent"/> matching Node's <c>server.on</c> API.
    /// </summary>
    /// <param name="eventName">Server-side event name.</param>
    /// <param name="handler">Handler receiving event arguments and an ack responder.</param>
    public void On(string eventName, ServerSideEventHandler handler) =>
        Sockets.OnServerSideEvent(eventName, handler);

    /// <summary>Registers a handler for server-side events emitted by peer servers on the root namespace.</summary>
    /// <param name="eventName">Server-side event name.</param>
    /// <param name="handler">Handler receiving event arguments and an ack responder.</param>
    public void OnServerSideEvent(string eventName, ServerSideEventHandler handler) =>
        Sockets.OnServerSideEvent(eventName, handler);

    /// <summary>Emits a server-side event to peer servers without waiting for acknowledgement.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments (JSON-compatible values only).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task ServerSideEmitAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default) =>
        Sockets.ServerSideEmitAsync(eventName, args, cancellationToken);

    /// <summary>Emits a server-side event and waits for acknowledgements from peer servers.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments (JSON-compatible values only).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default) =>
        Sockets.ServerSideEmitWithAckAsync(eventName, args, cancellationToken);

    /// <summary>
    /// Emits a server-side event and waits for acknowledgements with an explicit timeout.
    /// </summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments (JSON-compatible values only).</param>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckAsync(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default) =>
        Sockets.ServerSideEmitWithAckAsync(eventName, args, timeoutMs, cancellationToken);

    /// <summary>
    /// Fails pending server-side emit requests across all namespaces and releases their timers.
    /// Shutdown hook for <c>CloseAsync</c>.
    /// </summary>
    /// <param name="reason">Error text reported to pending callers.</param>
    internal void FailPendingServerSideEmits(string reason = "server shutting down")
    {
        SocketIoNamespace[] namespaces;
        lock (_namespacesGate)
        {
            namespaces = _namespaces.Values.ToArray();
        }

        foreach (var @namespace in namespaces)
        {
            @namespace.FailPendingServerSideEmits(reason);
        }
    }
}
