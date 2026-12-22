using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;

namespace SocketIo.Protocol.SocketIo;

public partial class SocketIoSocket
{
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
    public Task DisconnectSocketsAsync(bool close = false, CancellationToken cancellationToken = default) =>
        CreateBroadcastOperator().DisconnectSocketsAsync(close, cancellationToken);

    private BroadcastOperator CreateBroadcastOperator()
    {
        if (_namespace is null)
        {
            throw new InvalidOperationException("Socket is not attached to a Socket.IO namespace.");
        }

        return new BroadcastOperator(
            _namespace.Adapter,
            _namespace,
            _namespace,
            _namespace.Name,
            new HashSet<string>(StringComparer.Ordinal),
            new HashSet<string>(StringComparer.Ordinal) { Id },
            new BroadcastFlags());
    }

    private int AllocateAckId()
    {
        if (_namespace is IAdapterAckIdAllocator allocator)
        {
            return allocator.NextAckId();
        }

        return Interlocked.Increment(ref _nextAckId) - 1;
    }

    Task IAdapterLocalSocket.DeliverAsync(
        AdapterBroadcastPacket packet,
        CancellationToken cancellationToken) =>
        DeliverBroadcastAsync(packet, cancellationToken);

    Task IAdapterLocalSocket.DeliverWithAckAsync(
        AdapterBroadcastPacket packet,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken) =>
        DeliverBroadcastWithAckAsync(packet, ack, cancellationToken);

    void IBroadcastAckCleaner.RemoveBroadcastAck(int ackId) => RemoveBroadcastAckCore(ackId);

    private async Task DeliverBroadcastAsync(
        AdapterBroadcastPacket packet,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(packet);
        cancellationToken.ThrowIfCancellationRequested();
        if (!CanSend())
        {
            return;
        }

        var (eventName, args, @namespace) = PrepareBroadcastPacket(packet);
        if (!CanSend())
        {
            return;
        }

        await _client!
            .SendEventUtf8Async(eventName, args, @namespace, packet.Id, cancellationToken)
            .ConfigureAwait(false);
    }

    private async Task DeliverBroadcastWithAckAsync(
        AdapterBroadcastPacket packet,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(ack);
        cancellationToken.ThrowIfCancellationRequested();
        if (!CanSend())
        {
            return;
        }

        var ackId = packet.Id ?? AllocateAckId();
        var (eventName, args, @namespace) = PrepareBroadcastPacket(packet);
        RegisterBroadcastAck(ackId, ack);
        if (!CanSend())
        {
            RemoveBroadcastAckCore(ackId);
            return;
        }

        try
        {
            await _client!
                .SendEventUtf8Async(eventName, args, @namespace, ackId, cancellationToken)
                .ConfigureAwait(false);
        }
        catch
        {
            RemoveBroadcastAckCore(ackId);
            throw;
        }
    }

    private (string EventName, object?[] Args, string Namespace) PrepareBroadcastPacket(
        AdapterBroadcastPacket packet)
    {
        var data = packet.Data ?? Array.Empty<object?>();
        var eventName = data.Length > 0 ? NormalizeEventName(data[0]) : null;
        if (string.IsNullOrEmpty(eventName))
        {
            throw new ArgumentException(
                "Broadcast packet must contain a non-empty event name.",
                nameof(packet));
        }

        object?[] args;
        if (data.Length > 1)
        {
            args = new object?[data.Length - 1];
            Array.Copy(data, 1, args, 0, args.Length);
        }
        else
        {
            args = Array.Empty<object?>();
        }

        var @namespace = string.IsNullOrEmpty(packet.Namespace)
            ? EffectiveNamespace()
            : packet.Namespace;
        return (eventName, args, @namespace);
    }

    private void RegisterBroadcastAck(int ackId, Func<object?[], Task> callback)
    {
        PendingAck? replaced;
        lock (_ackGate)
        {
            _pendingAcks.Remove(ackId, out replaced);
            _pendingAcks[ackId] = new PendingAck(callback);
        }

        replaced?.DisposeTimer();
    }

    private void RemoveBroadcastAckCore(int ackId)
    {
        PendingAck? entry;
        lock (_ackGate)
        {
            if (!_pendingAcks.TryGetValue(ackId, out entry) || entry.Callback is null)
            {
                return;
            }

            _pendingAcks.Remove(ackId);
        }

        entry.DisposeTimer();
    }
}
