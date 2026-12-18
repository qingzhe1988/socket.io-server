using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;

namespace Queeny.Registry.Protocol.SocketIo;

public partial class SocketIoSocket
{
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

        var encoded = EncodeBroadcastPacket(packet, packet.Id);
        if (!CanSend())
        {
            return;
        }

        await _client!.SendEncodedAsync(encoded, cancellationToken).ConfigureAwait(false);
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
        var encoded = EncodeBroadcastPacket(packet, ackId);
        RegisterBroadcastAck(ackId, ack);
        if (!CanSend())
        {
            RemoveBroadcastAckCore(ackId);
            return;
        }

        try
        {
            await _client!.SendEncodedAsync(encoded, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            RemoveBroadcastAckCore(ackId);
            throw;
        }
    }

    private SocketIoEncodedPacket EncodeBroadcastPacket(AdapterBroadcastPacket packet, int? ackId)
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
        return BinaryEncoder.EncodeEvent(eventName, args, @namespace, ackId);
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
