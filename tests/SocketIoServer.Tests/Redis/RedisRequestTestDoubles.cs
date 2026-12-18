using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.Tests.Redis;

internal static class ManualTimeProviderRedisExtensions
{
    public static void AdvanceMilliseconds(this ManualTimeProvider time, long milliseconds) =>
        time.Advance(TimeSpan.FromMilliseconds(milliseconds));
}

internal sealed record EmitDispatchCall(
    string EventName,
    object?[] Args,
    Func<object?, Task>? Ack,
    bool HasAck);

internal sealed class RedisRequestTestNamespace : IAdapterNamespace, ISocketIoServerSideEmitTarget
{
    private readonly ConcurrentDictionary<string, IAdapterLocalSocket> _sockets = new(StringComparer.Ordinal);
    private readonly ConcurrentQueue<EmitDispatchCall> _dispatchCalls = new();

    public RedisRequestTestNamespace(string name = "/")
    {
        Name = name;
    }

    public string Name { get; }

    public IReadOnlyDictionary<string, IAdapterLocalSocket> Sockets => _sockets;

    public IReadOnlyList<EmitDispatchCall> DispatchCalls => _dispatchCalls.ToArray();

    public Func<string, object?[], Func<object?, Task>?, CancellationToken, Task>? DispatchHandler { get; set; }

    public void AddSocket(IAdapterLocalSocket socket) => _sockets[socket.Id] = socket;

    public void RemoveSocket(string id) => _sockets.TryRemove(id, out _);

    public Task DispatchServerSideEmitAsync(
        string eventName,
        object?[] args,
        Func<object?, Task>? ack = null,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        _dispatchCalls.Enqueue(new EmitDispatchCall(eventName, args.ToArray(), ack, ack is not null));
        var handler = DispatchHandler;
        return handler is null
            ? Task.CompletedTask
            : handler(eventName, args, ack, cancellationToken);
    }
}

internal sealed class FakeRedisLocalSocket : IAdapterLocalSocket
{
    private readonly object _gate = new();
    private readonly List<string> _rooms = new();
    private readonly List<string[]> _joinCalls = new();
    private readonly List<string[]> _leaveCalls = new();
    private readonly List<bool> _disconnectCalls = new();
    private readonly List<AdapterBroadcastPacket> _deliveries = new();
    private readonly List<(AdapterBroadcastPacket Packet, Func<object?[], Task> Ack)> _ackDeliveries = new();
    private volatile bool _connected = true;

    public FakeRedisLocalSocket(
        string id,
        SocketIoHandshake? handshake = null,
        JsonObject? data = null)
    {
        Id = id;
        Handshake = handshake ?? CreateDefaultHandshake();
        Data = data ?? new JsonObject();
    }

    public string Id { get; }

    public SocketIoHandshake Handshake { get; }

    public JsonObject Data { get; set; }

    public bool Connected => _connected;

    public IAdapter? Adapter { get; set; }

    public IReadOnlySet<string> Rooms
    {
        get
        {
            lock (_gate)
            {
                return new HashSet<string>(_rooms, StringComparer.Ordinal);
            }
        }
    }

    public IReadOnlyList<string[]> JoinCalls
    {
        get
        {
            lock (_gate)
            {
                return _joinCalls.Select(rooms => rooms.ToArray()).ToArray();
            }
        }
    }

    public IReadOnlyList<string[]> LeaveCalls
    {
        get
        {
            lock (_gate)
            {
                return _leaveCalls.Select(rooms => rooms.ToArray()).ToArray();
            }
        }
    }

    public IReadOnlyList<bool> DisconnectCalls
    {
        get
        {
            lock (_gate)
            {
                return _disconnectCalls.ToArray();
            }
        }
    }

    public IReadOnlyList<AdapterBroadcastPacket> Deliveries
    {
        get
        {
            lock (_gate)
            {
                return _deliveries.ToArray();
            }
        }
    }

    public IReadOnlyList<(AdapterBroadcastPacket Packet, Func<object?[], Task> Ack)> AckDeliveries
    {
        get
        {
            lock (_gate)
            {
                return _ackDeliveries.ToArray();
            }
        }
    }

    public async Task JoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var copy = rooms.ToArray();
        lock (_gate)
        {
            _joinCalls.Add(copy);
            foreach (var room in copy)
            {
                if (!_rooms.Contains(room, StringComparer.Ordinal))
                {
                    _rooms.Add(room);
                }
            }
        }

        if (Adapter is not null)
        {
            await Adapter.AddAll(Id, copy, cancellationToken).ConfigureAwait(false);
        }
    }

    public async Task LeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var copy = rooms.ToArray();
        lock (_gate)
        {
            _leaveCalls.Add(copy);
            foreach (var room in copy)
            {
                _rooms.Remove(room);
            }
        }

        if (Adapter is not null)
        {
            foreach (var room in copy)
            {
                await Adapter.Del(Id, room, cancellationToken).ConfigureAwait(false);
            }
        }
    }

    public async Task DisconnectAsync(bool close, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _disconnectCalls.Add(close);
            _connected = false;
        }

        if (Adapter is not null)
        {
            await Adapter.DelAll(Id, cancellationToken).ConfigureAwait(false);
        }
    }

    public Task DeliverAsync(AdapterBroadcastPacket packet, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _deliveries.Add(packet);
        }

        return Task.CompletedTask;
    }

    public Task DeliverWithAckAsync(
        AdapterBroadcastPacket packet,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _ackDeliveries.Add((packet, ack));
        }

        return Task.CompletedTask;
    }

    public static SocketIoHandshake CreateDefaultHandshake() => new()
    {
        Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["host"] = "peer.example",
            ["origin"] = "https://client.example",
        },
        Address = "127.0.0.1",
        Xdomain = true,
        Secure = false,
        Issued = 1_790_000_000_000L,
        Url = "/socket.io/?EIO=4&transport=websocket",
        Query = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["EIO"] = "4",
            ["transport"] = "websocket",
        },
        Auth = new JsonObject { ["token"] = "peer-token" },
    };
}
