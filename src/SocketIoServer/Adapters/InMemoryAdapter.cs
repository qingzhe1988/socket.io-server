using System.Collections.Frozen;
using System.Collections.ObjectModel;
using System.Diagnostics;

namespace Queeny.Registry.Protocol.Adapters;

/// <summary>
/// In-memory adapter implementing local room membership and broadcast delivery for one Socket.IO
/// namespace. Enumerable views exposed through <see cref="Rooms"/>, <see cref="Sids"/> and
/// <see cref="AllRooms"/> are read-only snapshots safe to iterate while the adapter mutates.
/// </summary>
public class InMemoryAdapter : IAdapter
{
    private const string ServerSideEmitUnsupportedWarning =
        "this adapter does not support the serverSideEmit() functionality";

    private readonly IAdapterNamespace _namespace;
    private readonly TimeProvider _timeProvider;
    private readonly object _sync = new();
    private readonly Dictionary<string, HashSet<string>> _rooms = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<string>> _sids = new(StringComparer.Ordinal);
    private int _nextAckId;

    /// <summary>Creates an in-memory adapter for a namespace.</summary>
    /// <param name="namespace">Adapter-facing namespace view exposing local sockets.</param>
    /// <param name="timeProvider">Optional time source; defaults to <see cref="TimeProvider.System"/>.</param>
    public InMemoryAdapter(IAdapterNamespace @namespace, TimeProvider? timeProvider = null)
    {
        _namespace = @namespace ?? throw new ArgumentNullException(nameof(@namespace));
        _timeProvider = timeProvider ?? TimeProvider.System;
    }

    /// <inheritdoc />
    public virtual IReadOnlyDictionary<string, IReadOnlySet<string>> Rooms
    {
        get
        {
            lock (_sync)
            {
                return Snapshot(_rooms);
            }
        }
    }

    /// <inheritdoc />
    public virtual IReadOnlyDictionary<string, IReadOnlySet<string>> Sids
    {
        get
        {
            lock (_sync)
            {
                return Snapshot(_sids);
            }
        }
    }

    /// <inheritdoc />
    public virtual TimeProvider TimeProvider => _timeProvider;

    internal IAdapterNamespace NamespaceView => _namespace;

    /// <inheritdoc />
    public virtual Task InitAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public virtual Task CloseAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public virtual Task AddAll(
        string id,
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        foreach (var room in rooms)
        {
            if (room is null)
            {
                throw new ArgumentException("Room names must not be null.", nameof(rooms));
            }
        }

        lock (_sync)
        {
            if (!_sids.TryGetValue(id, out var sidRooms))
            {
                sidRooms = new HashSet<string>(StringComparer.Ordinal);
                _sids[id] = sidRooms;
                AddRoomMembershipCore(id, id, sidRooms);
            }

            foreach (var room in rooms)
            {
                AddRoomMembershipCore(id, room, sidRooms);
            }
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public virtual Task Del(string id, string room, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(id);
        ArgumentNullException.ThrowIfNull(room);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            DelCore(id, room);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public virtual Task DelAll(string id, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(id);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            DelAllCore(id);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public virtual async Task Broadcast(
        AdapterBroadcastPacket packet,
        BroadcastOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        var sockets = SnapshotMatchingSockets(options);
        if (sockets.Count == 0)
        {
            return;
        }

        var deliveries = new List<Task>(sockets.Count);
        foreach (var socket in sockets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            deliveries.Add(socket.DeliverAsync(packet, cancellationToken));
        }

        await Task.WhenAll(deliveries).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public virtual async Task BroadcastWithAck(
        AdapterBroadcastPacket packet,
        BroadcastOptions options,
        Action<int>? clientCountCallback,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(ack);
        cancellationToken.ThrowIfCancellationRequested();

        var sockets = SnapshotMatchingSockets(options);
        var deliveryPacket = packet.Id.HasValue
            ? packet
            : new AdapterBroadcastPacket(
                packet.Type,
                packet.Namespace,
                packet.Data,
                Interlocked.Increment(ref _nextAckId));

        var deliveries = new List<Task>(sockets.Count);
        foreach (var socket in sockets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            deliveries.Add(socket.DeliverWithAckAsync(deliveryPacket, ack, cancellationToken));
        }

        clientCountCallback?.Invoke(sockets.Count);
        await Task.WhenAll(deliveries).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public virtual Task<IReadOnlySet<string>> Sockets(
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();

        var options = new BroadcastOptions(rooms);
        var sockets = SnapshotMatchingSockets(options);
        return Task.FromResult<IReadOnlySet<string>>(
            sockets.Select(socket => socket.Id).ToFrozenSet(StringComparer.Ordinal));
    }

    /// <inheritdoc />
    public virtual Task<IReadOnlySet<string>?> SocketRooms(
        string id,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(id);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            if (!_sids.TryGetValue(id, out var rooms))
            {
                return Task.FromResult<IReadOnlySet<string>?>(null);
            }

            return Task.FromResult<IReadOnlySet<string>?>(
                rooms.ToFrozenSet(StringComparer.Ordinal));
        }
    }

    /// <inheritdoc />
    public virtual Task<IReadOnlyList<SocketIoAdapterSocket>> FetchSockets(
        BroadcastOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            var sockets = SnapshotMatchingSocketsCore(options);
            var descriptors = new List<SocketIoAdapterSocket>(sockets.Count);
            foreach (var socket in sockets)
            {
                var rooms = _sids.TryGetValue(socket.Id, out var sidRooms)
                    ? sidRooms.ToFrozenSet(StringComparer.Ordinal)
                    : new HashSet<string>(StringComparer.Ordinal).ToFrozenSet(StringComparer.Ordinal);
                descriptors.Add(new SocketIoAdapterSocket
                {
                    Id = socket.Id,
                    Handshake = socket.Handshake,
                    Rooms = rooms,
                    Data = socket.Data,
                    IsLocal = true,
                });
            }

            return Task.FromResult<IReadOnlyList<SocketIoAdapterSocket>>(descriptors);
        }
    }

    /// <inheritdoc />
    public virtual async Task AddSockets(
        BroadcastOptions options,
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        var roomList = NormalizeRooms(rooms);
        var sockets = SnapshotMatchingSockets(options);

        foreach (var socket in sockets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await socket.JoinAsync(roomList, cancellationToken).ConfigureAwait(false);
            lock (_sync)
            {
                EnsureSidCore(socket.Id, out var sidRooms);
                foreach (var room in roomList)
                {
                    AddRoomMembershipCore(socket.Id, room, sidRooms);
                }
            }
        }
    }

    /// <inheritdoc />
    public virtual async Task DelSockets(
        BroadcastOptions options,
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        var roomList = NormalizeRooms(rooms);
        var sockets = SnapshotMatchingSockets(options);

        foreach (var socket in sockets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            await socket.LeaveAsync(roomList, cancellationToken).ConfigureAwait(false);
            lock (_sync)
            {
                foreach (var room in roomList)
                {
                    DelCore(socket.Id, room);
                }
            }
        }
    }

    /// <inheritdoc />
    public virtual async Task DisconnectSockets(
        BroadcastOptions options,
        bool close,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();
        var sockets = SnapshotMatchingSockets(options);

        foreach (var socket in sockets)
        {
            cancellationToken.ThrowIfCancellationRequested();
            try
            {
                await socket.DisconnectAsync(close, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                lock (_sync)
                {
                    DelAllCore(socket.Id);
                }
            }
        }
    }

    /// <inheritdoc />
    public virtual Task ServerSideEmit(
        ServerSideEmitPacket packet,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        cancellationToken.ThrowIfCancellationRequested();

        Trace.TraceWarning(ServerSideEmitUnsupportedWarning);
        return packet.Ack is null ? Task.CompletedTask : InvokeServerSideEmitAck(packet.Ack);
    }

    /// <inheritdoc />
    public virtual Task<int> ServerCountAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(1);
    }

    /// <inheritdoc />
    public virtual Task<IReadOnlySet<string>> AllRooms(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        lock (_sync)
        {
            return Task.FromResult<IReadOnlySet<string>>(
                _rooms.Keys.ToFrozenSet(StringComparer.Ordinal));
        }
    }

    private static async Task InvokeServerSideEmitAck(Func<SocketIoServerSideEmitResult, Task> ack)
    {
        await ack(SocketIoServerSideEmitResult.Succeeded()).ConfigureAwait(false);
    }

    private static IReadOnlyDictionary<string, IReadOnlySet<string>> Snapshot(
        Dictionary<string, HashSet<string>> source)
    {
        var copy = new Dictionary<string, IReadOnlySet<string>>(source.Count, StringComparer.Ordinal);
        foreach (var pair in source)
        {
            copy[pair.Key] = pair.Value.ToFrozenSet(StringComparer.Ordinal);
        }

        return new ReadOnlyDictionary<string, IReadOnlySet<string>>(copy);
    }

    private static IReadOnlyList<string> NormalizeRooms(IReadOnlyCollection<string> rooms)
    {
        var result = new List<string>(rooms.Count);
        var seen = new HashSet<string>(StringComparer.Ordinal);
        foreach (var room in rooms)
        {
            if (room is null)
            {
                throw new ArgumentException("Room names must not be null.", nameof(rooms));
            }

            if (seen.Add(room))
            {
                result.Add(room);
            }
        }

        return result;
    }

    private void EnsureSidCore(string id, out HashSet<string> sidRooms)
    {
        if (!_sids.TryGetValue(id, out var existing))
        {
            existing = new HashSet<string>(StringComparer.Ordinal);
            _sids[id] = existing;
            AddRoomMembershipCore(id, id, existing);
        }

        sidRooms = existing;
    }

    private void AddRoomMembershipCore(string id, string room, HashSet<string> sidRooms)
    {
        sidRooms.Add(room);
        if (!_rooms.TryGetValue(room, out var roomSids))
        {
            roomSids = new HashSet<string>(StringComparer.Ordinal);
            _rooms[room] = roomSids;
        }

        roomSids.Add(id);
    }

    private void DelCore(string id, string room)
    {
        if (_sids.TryGetValue(id, out var sidRooms))
        {
            sidRooms.Remove(room);
        }

        if (_rooms.TryGetValue(room, out var roomSids))
        {
            roomSids.Remove(id);
            if (roomSids.Count == 0)
            {
                _rooms.Remove(room);
            }
        }
    }

    private void DelAllCore(string id)
    {
        if (!_sids.TryGetValue(id, out var sidRooms))
        {
            return;
        }

        foreach (var room in sidRooms)
        {
            if (_rooms.TryGetValue(room, out var roomSids))
            {
                roomSids.Remove(id);
                if (roomSids.Count == 0)
                {
                    _rooms.Remove(room);
                }
            }
        }

        _sids.Remove(id);
    }

    private List<IAdapterLocalSocket> SnapshotMatchingSockets(BroadcastOptions options)
    {
        lock (_sync)
        {
            return SnapshotMatchingSocketsCore(options);
        }
    }

    private List<IAdapterLocalSocket> SnapshotMatchingSocketsCore(BroadcastOptions options)
    {
        var sockets = new List<IAdapterLocalSocket>();
        var namespaceSockets = _namespace.Sockets;
        var exceptSids = ComputeExceptSids(options.Except);
        var seen = new HashSet<string>(StringComparer.Ordinal);

        if (options.Rooms.Count > 0)
        {
            foreach (var room in options.Rooms)
            {
                if (room is null || !_rooms.TryGetValue(room, out var ids))
                {
                    continue;
                }

                foreach (var id in ids)
                {
                    if (exceptSids.Contains(id) || !seen.Add(id))
                    {
                        continue;
                    }

                    if (namespaceSockets.TryGetValue(id, out var socket))
                    {
                        sockets.Add(socket);
                    }
                }
            }
        }
        else
        {
            foreach (var id in _sids.Keys)
            {
                if (exceptSids.Contains(id) || !seen.Add(id))
                {
                    continue;
                }

                if (namespaceSockets.TryGetValue(id, out var socket))
                {
                    sockets.Add(socket);
                }
            }
        }

        return sockets;
    }

    private HashSet<string> ComputeExceptSids(IReadOnlySet<string> except)
    {
        var exceptSids = new HashSet<string>(StringComparer.Ordinal);
        if (except.Count == 0)
        {
            return exceptSids;
        }

        foreach (var room in except)
        {
            if (room is null || !_rooms.TryGetValue(room, out var ids))
            {
                continue;
            }

            foreach (var id in ids)
            {
                exceptSids.Add(id);
            }
        }

        return exceptSids;
    }
}
