using System.Globalization;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.SocketIo;

public partial class SocketIoSocket
{
    private readonly object _ackGate = new();
    private readonly Dictionary<int, PendingAck> _pendingAcks = new();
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
    public Task EmitAsync(string eventName, object?[] args, CancellationToken cancellationToken = default)
    {
        ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();
        return EmitCoreAsync(eventName, args, cancellationToken);
    }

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
        var ackId = AllocateAckId();
        var encoded = BinaryEncoder.EncodeEvent(
            eventName,
            args ?? Array.Empty<object?>(),
            EffectiveNamespace(),
            ackId);
        var timeProvider = _namespace?.Options.TimeProvider ?? client.Options.TimeProvider;
        var entry = RegisterPendingAck(ackId, timeoutMs, timeProvider);
        if (!CanSend())
        {
            RemovePendingAck(ackId, SocketIoAckResult.Failure("socket is not connected"));
            return await entry.Completion.Task.ConfigureAwait(false);
        }

        try
        {
            await client.SendEncodedAsync(encoded, cancellationToken).ConfigureAwait(false);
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

        var client = _client!;
        var encoded = BinaryEncoder.EncodeEvent(
            eventName,
            args ?? Array.Empty<object?>(),
            EffectiveNamespace(),
            id: null);
        if (!CanSend())
        {
            return;
        }

        await client.SendEncodedAsync(encoded, cancellationToken).ConfigureAwait(false);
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
        var encoded = BinaryEncoder.EncodeEvent(
            eventName,
            args ?? Array.Empty<object?>(),
            EffectiveNamespace(),
            ackId);
        if (!CanSend())
        {
            return;
        }

        await client.SendEncodedAsync(encoded, cancellationToken).ConfigureAwait(false);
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
            var encoded = BinaryEncoder.EncodeAck(args, @namespace, ackId);
            if (!CanSend())
            {
                return;
            }

            await client.SendEncodedAsync(encoded, CancellationToken.None).ConfigureAwait(false);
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
                    Timeout.InfiniteTimeSpan);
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
