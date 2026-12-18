using System.Collections;
using System.Collections.Concurrent;
using System.Reflection;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EdgeCases;

/// <summary>
/// Shared deterministic fixtures for the EdgeCases suite. All timers use <see cref="ManualTimeProvider"/>
/// and all transports are in-memory fakes so no test performs network I/O or real waits.
/// </summary>
internal sealed class EdgeFixture : IAsyncDisposable
{
    private static long s_connectionIndex;

    private EdgeFixture(
        ManualTimeProvider time,
        RecordingConnectionTransport transport,
        EngineIoConnection connection,
        SocketIoServerOptions options,
        SocketIoServer server)
    {
        Time = time;
        Transport = transport;
        Connection = connection;
        Options = options;
        Server = server;
    }

    public ManualTimeProvider Time { get; }

    public RecordingConnectionTransport Transport { get; }

    public EngineIoConnection Connection { get; }

    public SocketIoServerOptions Options { get; }

    public SocketIoServer Server { get; }

    public SocketIoClient? Client { get; private set; }

    public static async Task<EdgeFixture> CreateAsync(
        int connectTimeout = 70,
        string remoteAddress = "127.0.0.1",
        int pingInterval = 25_000,
        int pingTimeout = 20_000,
        int upgradeTimeout = 10_000)
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("websocket");
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = connectTimeout,
            PingInterval = pingInterval,
            PingTimeout = pingTimeout,
            UpgradeTimeout = upgradeTimeout,
        };
        var server = new SocketIoServer(options);
        var sid = "edge-engine-" + Interlocked.Increment(ref s_connectionIndex);
        var connection = new EngineIoConnection(sid, transport, options, remoteAddress);
        transport.Connection = connection;
        await connection.OpenAsync().ConfigureAwait(false);
        return new EdgeFixture(time, transport, connection, options, server);
    }

    public Task<SocketIoClient> ConnectClientAsync()
    {
        Client = new SocketIoClient(Connection, Options, Server);
        return Task.FromResult(Client);
    }

    public async Task<SocketIoSocket> ConnectSocketAsync(string @namespace = "/", string payload = "{}")
    {
        await ConnectClientAsync().ConfigureAwait(false);
        var connect = string.Equals(@namespace, "/", StringComparison.Ordinal)
            ? "0" + payload
            : $"0{@namespace},{payload}";
        await Connection.ReceivePacketAsync(Message(connect)).ConfigureAwait(false);
        var socket = Client!.GetSocket(@namespace);
        Assert.NotNull(socket);
        Transport.Sent.Clear();
        return socket!;
    }

    public EngineIoPacket[] MessagePackets() =>
        Transport.Sent.Where(packet => packet.Type == EngineIoPacketType.Message).ToArray();

    public static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    public async ValueTask DisposeAsync()
    {
        if (Client is not null)
        {
            await Client.DisposeAsync().ConfigureAwait(false);
        }

        await Connection.DisposeAsync().ConfigureAwait(false);
    }
}

internal sealed class EdgeConnectedSocket
{
    public EdgeConnectedSocket(
        RecordingConnectionTransport transport,
        EngineIoConnection connection,
        SocketIoClient client,
        SocketIoSocket socket)
    {
        Transport = transport;
        Connection = connection;
        Client = client;
        Socket = socket;
    }

    public RecordingConnectionTransport Transport { get; }

    public EngineIoConnection Connection { get; }

    public SocketIoClient Client { get; }

    public SocketIoSocket Socket { get; }

    public EngineIoPacket[] MessagePackets() =>
        Transport.Sent.Where(packet => packet.Type == EngineIoPacketType.Message).ToArray();

    public static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);
}

/// <summary>
/// Multi-socket cluster with isolated in-memory connections and one injected manual clock.
/// </summary>
internal sealed class EdgeCluster : IAsyncDisposable
{
    private static long s_connectionIndex;
    private readonly List<(SocketIoClient Client, EngineIoConnection Connection)> _connections = new();

    private EdgeCluster(
        ManualTimeProvider time,
        SocketIoServerOptions options,
        SocketIoServer server)
    {
        Time = time;
        Options = options;
        Server = server;
    }

    public ManualTimeProvider Time { get; }

    public SocketIoServerOptions Options { get; }

    public SocketIoServer Server { get; }

    public static EdgeCluster Create(
        Func<SocketIoNamespace, IAdapter>? adapterFactory = null,
        int connectTimeout = 70)
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = connectTimeout,
            AdapterFactory = adapterFactory,
        };
        return new EdgeCluster(time, options, new SocketIoServer(options));
    }

    public async Task<EdgeConnectedSocket> ConnectAsync(string @namespace = "/", string payload = "{}")
    {
        var transport = new RecordingConnectionTransport("websocket");
        var sid = "edge-cluster-" + Interlocked.Increment(ref s_connectionIndex);
        var connection = new EngineIoConnection(sid, transport, Options, "127.0.0.1");
        transport.Connection = connection;
        await connection.OpenAsync().ConfigureAwait(false);
        var client = new SocketIoClient(connection, Options, Server);
        _connections.Add((client, connection));

        var connect = string.Equals(@namespace, "/", StringComparison.Ordinal)
            ? "0" + payload
            : $"0{@namespace},{payload}";
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, connect))
            .ConfigureAwait(false);
        var socket = client.GetSocket(@namespace);
        Assert.NotNull(socket);
        transport.Sent.Clear();
        return new EdgeConnectedSocket(transport, connection, client, socket!);
    }

    public async Task DisconnectAllAsync(bool close = false)
    {
        foreach (var (client, _) in _connections)
        {
            foreach (var socket in client.Sockets.Values.ToArray())
            {
                if (socket.Connected)
                {
                    await socket.DisconnectAsync(close).ConfigureAwait(false);
                }
            }
        }
    }

    public async ValueTask DisposeAsync()
    {
        foreach (var (client, connection) in _connections)
        {
            await client.DisposeAsync().ConfigureAwait(false);
            await connection.DisposeAsync().ConfigureAwait(false);
        }

        _connections.Clear();
    }
}

internal sealed class EdgeBlockingBodyStream : Stream
{
    private readonly TaskCompletionSource _blocked =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private readonly TaskCompletionSource<int> _read =
        new(TaskCreationOptions.RunContinuationsAsynchronously);
    private volatile bool _cancelled;

    public Task Blocked => _blocked.Task;

    public bool WasCancelled => _cancelled;

    public override bool CanRead => true;

    public override bool CanSeek => false;

    public override bool CanWrite => false;

    public override long Length => throw new NotSupportedException();

    public override long Position
    {
        get => throw new NotSupportedException();
        set => throw new NotSupportedException();
    }

    public override async ValueTask<int> ReadAsync(
        Memory<byte> buffer,
        CancellationToken cancellationToken = default)
    {
        _blocked.TrySetResult();
        using var registration = cancellationToken.Register(() =>
        {
            _cancelled = true;
            _read.TrySetCanceled(cancellationToken);
        });
        return await _read.Task.ConfigureAwait(false);
    }

    public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

    public override void Flush()
    {
    }

    public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

    public override void SetLength(long value) => throw new NotSupportedException();

    public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
}

internal sealed class EdgeFakeWebSocket : IEngineIoWebSocket
{
    private readonly object _gate = new();
    private readonly Queue<EngineIoWebSocketMessage?> _inbound = new();

    public bool IsOpen { get; private set; } = true;

    public List<string> TextSent { get; } = new();

    public List<byte[]> BinarySent { get; } = new();

    public List<(int StatusCode, string? Reason)> CloseCalls { get; } = new();

    public void Enqueue(EngineIoWebSocketMessage? message)
    {
        lock (_gate)
        {
            _inbound.Enqueue(message);
        }
    }

    public Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            return Task.FromResult(_inbound.Count > 0 ? _inbound.Dequeue() : null);
        }
    }

    public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            TextSent.Add(text);
        }

        return Task.CompletedTask;
    }

    public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            BinarySent.Add(data.ToArray());
        }

        return Task.CompletedTask;
    }

    public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            CloseCalls.Add((statusCode, reason));
            IsOpen = false;
        }

        return Task.CompletedTask;
    }
}

internal sealed class EdgeAdapterNamespace : IAdapterNamespace
{
    private readonly ConcurrentDictionary<string, IAdapterLocalSocket> _sockets =
        new(StringComparer.Ordinal);

    public EdgeAdapterNamespace(string name = "/")
    {
        Name = name;
    }

    public string Name { get; }

    public IReadOnlyDictionary<string, IAdapterLocalSocket> Sockets => _sockets;

    public void AddSocket(EdgeAdapterSocket socket) => _sockets[socket.Id] = socket;
}

internal sealed class EdgeAdapterSocket : IAdapterLocalSocket
{
    private readonly object _gate = new();
    private readonly HashSet<string> _rooms = new(StringComparer.Ordinal);
    private readonly List<AdapterBroadcastPacket> _deliveries = new();
    private readonly List<(AdapterBroadcastPacket Packet, Func<object?[], Task> Ack)> _ackDeliveries = new();
    private readonly List<bool> _disconnectCalls = new();
    private bool _connected = true;

    public EdgeAdapterSocket(string id, IEnumerable<string>? rooms = null)
    {
        Id = id;
        if (rooms is not null)
        {
            foreach (var room in rooms)
            {
                _rooms.Add(room);
            }
        }

        _rooms.Add(id);
    }

    public string Id { get; }

    public SocketIoHandshake Handshake { get; } = new();

    public JsonObject Data { get; set; } = new();

    public bool Connected
    {
        get
        {
            lock (_gate)
            {
                return _connected;
            }
        }
    }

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

    public int DeliveryCount
    {
        get
        {
            lock (_gate)
            {
                return _deliveries.Count;
            }
        }
    }

    public int AckDeliveryCount
    {
        get
        {
            lock (_gate)
            {
                return _ackDeliveries.Count;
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

    public Task DeliverAsync(
        AdapterBroadcastPacket packet,
        CancellationToken cancellationToken = default)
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

    public Task DisconnectAsync(bool close, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            _disconnectCalls.Add(close);
            _connected = false;
        }

        return Task.CompletedTask;
    }

    public Task JoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            foreach (var room in rooms)
            {
                _rooms.Add(room);
            }
        }

        return Task.CompletedTask;
    }

    public Task LeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        lock (_gate)
        {
            foreach (var room in rooms)
            {
                _rooms.Remove(room);
            }
        }

        return Task.CompletedTask;
    }
}

internal static class EdgeTestHelpers
{
    public static int PendingAckCount(SocketIoSocket socket)
    {
        var field = typeof(SocketIoSocket).GetField(
            "_pendingAcks",
            BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var value = field!.GetValue(socket);
        Assert.NotNull(value);
        return ((IDictionary)value!).Count;
    }

    public static int DecodeAckId(EngineIoPacket messagePacket)
    {
        Assert.False(messagePacket.IsBinary);
        var decoded = SocketIoParser.Decode(messagePacket.Data);
        Assert.NotNull(decoded.Id);
        return decoded.Id!.Value;
    }

    public static void AssertSetEquals(IEnumerable<string> expected, IEnumerable<string> actual)
    {
        var expectedSorted = expected.OrderBy(value => value, StringComparer.Ordinal).ToArray();
        var actualSorted = actual.OrderBy(value => value, StringComparer.Ordinal).ToArray();
        Assert.Equal(expectedSorted, actualSorted);
    }

    public static EngineIoHttpRequest PollingPost(
        string sid,
        string? body = null,
        long? contentLength = null,
        Stream? stream = null)
    {
        var query = HandshakeTestRequests.Query(
            ("EIO", "4"),
            ("transport", "polling"),
            ("sid", sid));
        var request = new EngineIoHttpRequest
        {
            Method = "POST",
            Path = "/socket.io/",
            QueryString = $"?EIO=4&transport=polling&sid={sid}",
            Query = query,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            ContentLength = contentLength,
            RemoteAddress = "127.0.0.1",
        };
        if (stream is not null)
        {
            return new EngineIoHttpRequest
            {
                Method = request.Method,
                Path = request.Path,
                QueryString = request.QueryString,
                Query = request.Query,
                Headers = request.Headers,
                Body = stream,
                ContentLength = contentLength,
                RemoteAddress = request.RemoteAddress,
            };
        }

        return new EngineIoHttpRequest
        {
            Method = request.Method,
            Path = request.Path,
            QueryString = request.QueryString,
            Query = request.Query,
            Headers = request.Headers,
            Body = new MemoryStream(System.Text.Encoding.UTF8.GetBytes(body ?? string.Empty)),
            ContentLength = contentLength,
            RemoteAddress = request.RemoteAddress,
        };
    }

    public static EngineIoHttpRequest PollingGet(string sid)
    {
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = $"?EIO=4&transport=polling&sid={sid}",
            Query = HandshakeTestRequests.Query(
                ("EIO", "4"),
                ("transport", "polling"),
                ("sid", sid)),
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            RemoteAddress = "127.0.0.1",
        };
    }
}
