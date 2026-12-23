using System.Globalization;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;

namespace SocketIo.Protocol.SocketIo;

public partial class SocketIoSocket
{
    private readonly object _ackGate = new();
    private readonly object _middlewareGate = new();
    private readonly Dictionary<int, PendingAck> _pendingAcks = new();
    private readonly List<SocketIoEventMiddleware> _eventMiddleware = new();
    private int _nextAckId;

    internal int PendingAckCount
    {
        get
        {
            lock (_ackGate)
            {
                return _pendingAcks.Count;
            }
        }
    }

    /// <inheritdoc />
    public void Use(SocketIoEventMiddleware middleware)
    {
        ArgumentNullException.ThrowIfNull(middleware);
        lock (_middlewareGate)
        {
            _eventMiddleware.Add(middleware);
        }
    }

    /// <inheritdoc />
    public Task EmitAsync(string eventName, object?[] args, CancellationToken cancellationToken = default)
    {
        ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();
        return EmitCoreAsync(eventName, args, cancellationToken);
    }

    /// <inheritdoc />
    public Task SendAsync(object?[] args, CancellationToken cancellationToken = default) =>
        EmitAsync("message", args ?? Array.Empty<object?>(), cancellationToken);

    /// <inheritdoc />
    public Task WriteAsync(object?[] args, CancellationToken cancellationToken = default) =>
        SendAsync(args, cancellationToken);

    /// <inheritdoc />
    public async Task<SocketIoAckResult> EmitWithAckAsync(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default)
    {
        ValidateEmitEventName(eventName);
        if (timeoutMs < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeoutMs),
                timeoutMs,
                "timeoutMs must be zero or a positive number of milliseconds.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (!CanSend())
        {
            return SocketIoAckResult.Failure("socket is not connected");
        }

        var client = _client!;
        var emitArgs = args ?? Array.Empty<object?>();
        await NotifyOutgoingListenersAsync(eventName, emitArgs).ConfigureAwait(false);
        var ackId = AllocateAckId();
        var @namespace = EffectiveNamespace();
        var useUtf8Frame = SocketIoUtf8Encoder.TryEncodeEvent(
            eventName,
            emitArgs,
            @namespace,
            ackId,
            out var utf8Buffer,
            out var utf8Length);
        var encoded = useUtf8Frame
            ? null
            : BinaryEncoder.EncodeEvent(eventName, emitArgs, @namespace, ackId);
        var timeProvider = _namespace?.Options.TimeProvider ?? client.Options.TimeProvider;
        var entry = RegisterPendingAck(ackId, timeoutMs, timeProvider);
        if (!CanSend())
        {
            RemovePendingAck(ackId, SocketIoAckResult.Failure("socket is not connected"));
            return await entry.Completion.Task.ConfigureAwait(false);
        }

        try
        {
            if (useUtf8Frame)
            {
                await client.SendOwnedUtf8FrameAsync(utf8Buffer!, utf8Length, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                await client.SendEncodedAsync(encoded!, cancellationToken).ConfigureAwait(false);
            }
        }
        catch
        {
            RemovePendingAck(ackId);
            throw;
        }

        try
        {
            return await entry.Completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            CancelPendingAck(ackId, cancellationToken);
            throw;
        }
    }

    /// <inheritdoc />
    public Task<SocketIoAckResult> emitWithAck(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default) =>
        EmitWithAckAsync(eventName, args, timeoutMs, cancellationToken);

    internal async Task HandleInboundPacketAsync(
        SocketIoDecodedPacket packet,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        cancellationToken.ThrowIfCancellationRequested();
        if (!Connected || _cleanedUp)
        {
            return;
        }

        switch (packet.Type)
        {
            case SocketIoPacketType.Event:
                await DispatchEventAsync(packet).ConfigureAwait(false);
                break;
            case SocketIoPacketType.Ack:
                await ResolveInboundAckAsync(packet).ConfigureAwait(false);
                break;
        }
    }

    internal Task SendEventFrameAsync(
        string eventName,
        object?[] args,
        int? ackId = null,
        CancellationToken cancellationToken = default)
    {
        ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();
        return SendEventFrameCoreAsync(eventName, args, ackId, cancellationToken);
    }

    private async Task EmitCoreAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken)
    {
        if (!CanSend())
        {
            return;
        }

        var sendArgs = args ?? Array.Empty<object?>();
        await NotifyOutgoingListenersAsync(eventName, sendArgs).ConfigureAwait(false);
        if (!CanSend())
        {
            return;
        }

        if (_namespace?.Options.ConnectionStateRecovery is not null)
        {
            var data = new object?[sendArgs.Length + 1];
            data[0] = eventName;
            Array.Copy(sendArgs, 0, data, 1, sendArgs.Length);
            await _namespace.Adapter.Broadcast(
                    new AdapterBroadcastPacket(
                        SocketIoPacketType.Event,
                        EffectiveNamespace(),
                        data),
                    new BroadcastOptions(new[] { Id }),
                    cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        var client = _client!;
        if (!CanSend())
        {
            return;
        }

        await client
            .SendEventUtf8Async(
                eventName,
                sendArgs,
                EffectiveNamespace(),
                id: null,
                cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task NotifyOutgoingListenersAsync(string eventName, object?[] args)
    {
        var listeners = SnapshotAnyOutgoingListeners();
        foreach (var listener in listeners)
        {
            var context = new SocketIoEventContext(eventName, args, ack: null);
            try
            {
                var task = listener(context);
                if (task is not null)
                {
                    await task.ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // Outgoing listener failures must not break event delivery.
            }
        }
    }

    private async Task<Exception?> RunEventMiddlewareAsync(
        string eventName,
        object?[] args,
        Func<object?[], Task>? ack,
        CancellationToken cancellationToken)
    {
        SocketIoEventMiddleware[] snapshot;
        lock (_middlewareGate)
        {
            if (_eventMiddleware.Count == 0)
            {
                return null;
            }

            snapshot = _eventMiddleware.ToArray();
        }

        var context = new SocketIoEventContext(eventName, args, ack);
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
                middlewareTask = middleware(context, Next) ?? Task.CompletedTask;
            }
            catch (Exception exception)
            {
                return exception;
            }

            if (middlewareTask.IsFaulted)
            {
                return middlewareTask.Exception?.GetBaseException()
                    ?? new InvalidOperationException("Event middleware failed.");
            }

            if (middlewareTask.IsCanceled)
            {
                cancellationToken.ThrowIfCancellationRequested();
                return new OperationCanceledException();
            }

            if (middlewareTask.IsCompletedSuccessfully && Volatile.Read(ref nextCalled) == 0)
            {
                continue;
            }

            var completed = await Task.WhenAny(middlewareTask, nextCompletion.Task).ConfigureAwait(false);
            if (ReferenceEquals(completed, middlewareTask))
            {
                if (middlewareTask.IsFaulted)
                {
                    return middlewareTask.Exception?.GetBaseException()
                        ?? new InvalidOperationException("Event middleware failed.");
                }

                if (middlewareTask.IsCanceled)
                {
                    cancellationToken.ThrowIfCancellationRequested();
                    return new OperationCanceledException();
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

    private async Task SendEventFrameCoreAsync(
        string eventName,
        object?[] args,
        int? ackId,
        CancellationToken cancellationToken)
    {
        if (!CanSend())
        {
            return;
        }

        var client = _client!;
        if (!CanSend())
        {
            return;
        }

        await client
            .SendEventUtf8Async(
                eventName,
                args ?? Array.Empty<object?>(),
                EffectiveNamespace(),
                ackId,
                cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task DispatchEventAsync(SocketIoDecodedPacket packet)
    {
        if (packet.Payload is not object?[] payload || payload.Length == 0)
        {
            return;
        }

        var eventName = NormalizeEventName(payload[0]);
        if (string.IsNullOrWhiteSpace(eventName) || ReservedEventNames.Contains(eventName))
        {
            return;
        }

        object?[] args;
        if (payload.Length > 1)
        {
            args = new object?[payload.Length - 1];
            Array.Copy(payload, 1, args, 0, args.Length);
        }
        else
        {
            args = Array.Empty<object?>();
        }

        var ack = packet.Id.HasValue
            ? CreateAckResponder(packet.Id.Value, packet.Namespace)
            : null;

        var middlewareError = await RunEventMiddlewareAsync(eventName, args, ack, CancellationToken.None)
            .ConfigureAwait(false);
        if (middlewareError is not null)
        {
            await RaiseErrorAsync(middlewareError).ConfigureAwait(false);
            return;
        }

        var anyListeners = SnapshotAnyListeners();
        foreach (var listener in anyListeners)
        {
            var context = new SocketIoEventContext(eventName, args, ack);
            try
            {
                var task = listener(context);
                if (task is not null)
                {
                    await task.ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // A throwing event handler must not crash dispatch or auto-ack the peer.
            }
        }

        await InvokeListenersAsync(
            eventName,
            args,
            ack,
            isolateExceptions: true).ConfigureAwait(false);
    }

    private Func<object?[], Task> CreateAckResponder(int ackId, string packetNamespace)
    {
        var invoked = 0;
        return async ackArgs =>
        {
            if (Interlocked.Exchange(ref invoked, 1) != 0)
            {
                return;
            }

            if (!CanSend())
            {
                return;
            }

            var client = _client;
            if (client is null)
            {
                return;
            }

            var @namespace = _namespace?.Name
                ?? (string.IsNullOrEmpty(packetNamespace) ? "/" : packetNamespace);
            var args = ackArgs ?? Array.Empty<object?>();
            if (!CanSend())
            {
                return;
            }

            await client.SendAckUtf8Async(args, @namespace, ackId, CancellationToken.None).ConfigureAwait(false);
        };
    }

    private async Task ResolveInboundAckAsync(SocketIoDecodedPacket packet)
    {
        if (!packet.Id.HasValue)
        {
            return;
        }

        PendingAck? entry;
        lock (_ackGate)
        {
            if (!_pendingAcks.Remove(packet.Id.Value, out entry))
            {
                return;
            }
        }

        entry.DisposeTimer();
        var args = ExtractAckArgs(packet.Payload);
        if (entry.Callback is not null)
        {
            try
            {
                await entry.Callback(args).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Broadcast acknowledgement listeners must not break inbound packet processing.
            }

            return;
        }

        entry.Completion.TrySetResult(SocketIoAckResult.FromArgs(args));
    }

    private PendingAck RegisterPendingAck(int ackId, int timeoutMs, TimeProvider timeProvider)
    {
        var entry = new PendingAck();
        lock (_ackGate)
        {
            _pendingAcks[ackId] = entry;
            try
            {
                entry.Timer = timeProvider.CreateTimer(
                    static state =>
                    {
                        var timerState = (PendingAckTimerState)state!;
                        timerState.Owner.HandlePendingAckTimeout(timerState.AckId);
                    },
                    new PendingAckTimerState(this, ackId),
                    TimeSpan.FromMilliseconds(timeoutMs),
                    System.Threading.Timeout.InfiniteTimeSpan);
            }
            catch
            {
                _pendingAcks.Remove(ackId);
                throw;
            }
        }

        return entry;
    }

    private void HandlePendingAckTimeout(int ackId)
    {
        PendingAck? entry;
        lock (_ackGate)
        {
            if (!_pendingAcks.Remove(ackId, out entry))
            {
                return;
            }
        }

        entry.DisposeTimer();
        _namespace?.Options.Diagnostics.AckTimeout("socket");
        entry.Completion.TrySetResult(SocketIoAckResult.Timeout());
    }

    private void RemovePendingAck(int ackId, SocketIoAckResult? result = null)
    {
        PendingAck? entry;
        lock (_ackGate)
        {
            if (!_pendingAcks.Remove(ackId, out entry))
            {
                return;
            }
        }

        entry.DisposeTimer();
        if (result is not null)
        {
            entry.Completion.TrySetResult(result);
        }
    }

    private void CancelPendingAck(int ackId, CancellationToken cancellationToken)
    {
        PendingAck? entry;
        lock (_ackGate)
        {
            if (!_pendingAcks.Remove(ackId, out entry))
            {
                return;
            }
        }

        entry.DisposeTimer();
        entry.Completion.TrySetCanceled(cancellationToken);
    }

    private void FailPendingAcks(string error)
    {
        List<PendingAck> entries;
        lock (_ackGate)
        {
            if (_pendingAcks.Count == 0)
            {
                return;
            }

            entries = _pendingAcks.Values.ToList();
            _pendingAcks.Clear();
        }

        foreach (var entry in entries)
        {
            entry.DisposeTimer();
            if (entry.Callback is null)
            {
                entry.Completion.TrySetResult(SocketIoAckResult.Failure(error));
            }
        }
    }

    private bool CanSend() =>
        _connected && !_cleanedUp && _client is { IsClosed: false };

    private string EffectiveNamespace()
    {
        var name = _namespace?.Name;
        return string.IsNullOrEmpty(name) ? "/" : name;
    }

    private static object?[] ExtractAckArgs(object? payload) =>
        payload switch
        {
            object?[] array => array,
            null => Array.Empty<object?>(),
            _ => new object?[] { payload },
        };

    private static string? NormalizeEventName(object? value) =>
        value switch
        {
            string text => text,
            null => null,
            _ => Convert.ToString(value, CultureInfo.InvariantCulture),
        };

    private sealed class PendingAck
    {
        public PendingAck(Func<object?[], Task>? callback = null)
        {
            Callback = callback;
        }

        public TaskCompletionSource<SocketIoAckResult> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Func<object?[], Task>? Callback { get; }

        public ITimer? Timer { get; set; }

        public void DisposeTimer()
        {
            var timer = Timer;
            Timer = null;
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
    }

    private sealed class PendingAckTimerState
    {
        public PendingAckTimerState(SocketIoSocket owner, int ackId)
        {
            Owner = owner;
            AckId = ackId;
        }

        public SocketIoSocket Owner { get; }

        public int AckId { get; }
    }
}
