using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.Adapters;

/// <summary>
/// Contract for Socket.IO namespace adapters. One adapter instance is created per namespace by
/// <see cref="Options.SocketIoServerOptions.AdapterFactory"/> (or the default in-memory adapter).
/// Implementations may be local (<c>InMemoryAdapter</c>) or distributed (<c>RedisClassicAdapter</c>).
/// </summary>
public interface IAdapter
{
    /// <summary>
    /// Read-only local snapshots of room membership (<c>room -&gt; socket ids</c>).
    /// Remote cluster rooms are not merged into this local view.
    /// </summary>
    IReadOnlyDictionary<string, IReadOnlySet<string>> Rooms { get; }

    /// <summary>
    /// Read-only local snapshots of socket room membership (<c>socket id -&gt; rooms</c>).
    /// Remote cluster sockets are not merged into this local view.
    /// </summary>
    IReadOnlyDictionary<string, IReadOnlySet<string>> Sids { get; }

    /// <summary>Time source injected into timeout and cleanup logic.</summary>
    TimeProvider TimeProvider { get; }

    /// <summary>Initializes the adapter (for example subscriptions).</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task InitAsync(CancellationToken cancellationToken = default);

    /// <summary>Releases adapter resources such as subscriptions or pending requests.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task CloseAsync(CancellationToken cancellationToken = default);

    /// <summary>Adds a socket to all specified rooms.</summary>
    /// <param name="id">Socket id.</param>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task AddAll(string id, IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Removes a socket from one room.</summary>
    /// <param name="id">Socket id.</param>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task Del(string id, string room, CancellationToken cancellationToken = default);

    /// <summary>Removes a socket from all rooms and drops its entry.</summary>
    /// <param name="id">Socket id.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DelAll(string id, CancellationToken cancellationToken = default);

    /// <summary>Broadcasts a packet to the sockets matching <paramref name="options"/>.</summary>
    /// <param name="packet">Packet to broadcast.</param>
    /// <param name="options">Room, exclusion and flag filters.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task Broadcast(AdapterBroadcastPacket packet, BroadcastOptions options, CancellationToken cancellationToken = default);

    /// <summary>
    /// Broadcasts a packet and expects an acknowledgement from every matching client.
    /// </summary>
    /// <param name="packet">Packet to broadcast.</param>
    /// <param name="options">Room, exclusion and flag filters.</param>
    /// <param name="clientCountCallback">Invoked with the expected client count when known.</param>
    /// <param name="ack">Invoked for each client acknowledgement.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task BroadcastWithAck(
        AdapterBroadcastPacket packet,
        BroadcastOptions options,
        Action<int>? clientCountCallback,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken = default);

    /// <summary>Returns socket ids matching all specified rooms (an empty set matches all local sockets).</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlySet<string>> Sockets(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Returns the rooms currently joined by a local socket, or <see langword="null"/> when unknown.</summary>
    /// <param name="id">Socket id.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlySet<string>?> SocketRooms(string id, CancellationToken cancellationToken = default);

    /// <summary>Returns matching local and remote socket descriptors.</summary>
    /// <param name="options">Room, exclusion and flag filters.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<SocketIoAdapterSocket>> FetchSockets(BroadcastOptions options, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets join the specified rooms (used for remote joins and server operations).</summary>
    /// <param name="options">Room, exclusion and flag filters.</param>
    /// <param name="rooms">Rooms to join.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task AddSockets(BroadcastOptions options, IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets leave the specified rooms.</summary>
    /// <param name="options">Room, exclusion and flag filters.</param>
    /// <param name="rooms">Rooms to leave.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DelSockets(BroadcastOptions options, IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Disconnects matching sockets.</summary>
    /// <param name="options">Room, exclusion and flag filters.</param>
    /// <param name="close">Whether to close the underlying Engine.IO connection.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectSockets(BroadcastOptions options, bool close, CancellationToken cancellationToken = default);

    /// <summary>
    /// Emits a server-side event to other servers in the cluster. When
    /// <see cref="ServerSideEmitPacket.Ack"/> is set, the adapter invokes it once with the aggregate
    /// response (or timeout error) after all expected responses arrive or the timeout elapses.
    /// </summary>
    /// <param name="packet">Server-side emit payload and optional ack callback.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task ServerSideEmit(ServerSideEmitPacket packet, CancellationToken cancellationToken = default);

    /// <summary>Returns the number of Socket.IO servers in the cluster (including this server).</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<int> ServerCountAsync(CancellationToken cancellationToken = default);

    /// <summary>Returns all rooms known to the adapter (local rooms and, for distributed adapters, remote rooms).</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlySet<string>> AllRooms(CancellationToken cancellationToken = default);
}

/// <summary>
/// Adapter-specific delivery view of a local socket. Implemented by the concrete
/// <c>SocketIoSocket</c> in addition to its public API contract.
/// </summary>
public interface IAdapterLocalSocket
{
    /// <summary>Socket id.</summary>
    string Id { get; }

    /// <summary>Handshake metadata for the socket.</summary>
    SocketIoHandshake Handshake { get; }

    /// <summary>Current room memberships of the socket.</summary>
    IReadOnlySet<string> Rooms { get; }

    /// <summary>Mutable per-socket data object.</summary>
    JsonObject Data { get; }

    /// <summary>Whether the socket is connected.</summary>
    bool Connected { get; }

    /// <summary>Delivers a broadcast packet to this local socket.</summary>
    /// <param name="packet">Broadcast packet.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DeliverAsync(AdapterBroadcastPacket packet, CancellationToken cancellationToken = default);

    /// <summary>Delivers a broadcast packet with acknowledgement tracking to this local socket.</summary>
    /// <param name="packet">Broadcast packet.</param>
    /// <param name="ack">Acknowledgement callback.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DeliverWithAckAsync(
        AdapterBroadcastPacket packet,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken = default);

    /// <summary>Disconnects this socket.</summary>
    /// <param name="close">Whether to close the underlying connection.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectAsync(bool close, CancellationToken cancellationToken = default);

    /// <summary>Joins this socket to the specified rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task JoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Makes this socket leave the specified rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task LeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);
}

/// <summary>
/// Adapter-facing namespace view exposing the namespace name and its local sockets.
/// Implemented by the concrete <c>SocketIoNamespace</c>.
/// </summary>
public interface IAdapterNamespace
{
    /// <summary>Namespace name.</summary>
    string Name { get; }

    /// <summary>Local sockets keyed by socket id.</summary>
    IReadOnlyDictionary<string, IAdapterLocalSocket> Sockets { get; }
}

/// <summary>Broadcast targeting and flag options passed to <see cref="IAdapter"/> operations.</summary>
public sealed class BroadcastOptions
{
    /// <summary>Creates empty broadcast options matching all local sockets.</summary>
    public BroadcastOptions()
    {
    }

    /// <summary>Creates broadcast options from room lists and optional flags.</summary>
    /// <param name="rooms">Target rooms; an empty set targets all sockets.</param>
    /// <param name="except">Rooms or socket ids to exclude.</param>
    /// <param name="flags">Optional broadcast flags.</param>
    public BroadcastOptions(
        IEnumerable<string>? rooms,
        IEnumerable<string>? except = null,
        BroadcastFlags? flags = null)
    {
        Rooms = new HashSet<string>(rooms ?? Array.Empty<string>(), StringComparer.Ordinal);
        Except = new HashSet<string>(except ?? Array.Empty<string>(), StringComparer.Ordinal);
        Flags = flags;
    }

    /// <summary>Target rooms; an empty set targets all sockets.</summary>
    public IReadOnlySet<string> Rooms { get; init; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Rooms or socket ids to exclude from delivery.</summary>
    public IReadOnlySet<string> Except { get; init; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Optional broadcast flags (volatile, compress, local, broadcast, binary, timeout).</summary>
    public BroadcastFlags? Flags { get; init; }

    /// <summary>Whether the broadcast is restricted to the local server (<c>flags.local</c>).</summary>
    public bool IsLocal => Flags?.Local == true;

    /// <summary>Whether the broadcast is volatile (<c>flags.volatile</c>).</summary>
    public bool IsVolatile => Flags?.Volatile == true;

    /// <summary>Acknowledgement timeout in milliseconds from <c>flags.timeout</c>, if set.</summary>
    public int? TimeoutMs => Flags?.Timeout;
}

/// <summary>Node Socket.IO broadcast flags carried through adapter operations.</summary>
public sealed class BroadcastFlags
{
    private const int VolatileBit = 1 << 0;
    private const int CompressBit = 1 << 1;
    private const int LocalBit = 1 << 2;
    private const int BroadcastBit = 1 << 3;
    private const int BinaryBit = 1 << 4;
    private const int TimeoutBit = 1 << 5;

    private bool _volatile;
    private bool _compress;
    private bool _local;
    private bool _broadcast;
    private bool _binary;
    private int? _timeout;
    private int _explicitMask;

    /// <summary>Volatile delivery flag.</summary>
    public bool Volatile
    {
        get => _volatile;
        init
        {
            _volatile = value;
            _explicitMask |= VolatileBit;
        }
    }

    /// <summary>Compression flag (no-op for wire compression in this implementation).</summary>
    public bool Compress
    {
        get => _compress;
        init
        {
            _compress = value;
            _explicitMask |= CompressBit;
        }
    }

    /// <summary>Local-only flag; adapters bypass cross-node delivery.</summary>
    public bool Local
    {
        get => _local;
        init
        {
            _local = value;
            _explicitMask |= LocalBit;
        }
    }

    /// <summary>Broadcast flag.</summary>
    public bool Broadcast
    {
        get => _broadcast;
        init
        {
            _broadcast = value;
            _explicitMask |= BroadcastBit;
        }
    }

    /// <summary>Binary flag.</summary>
    public bool Binary
    {
        get => _binary;
        init
        {
            _binary = value;
            _explicitMask |= BinaryBit;
        }
    }

    /// <summary>Broadcast acknowledgement timeout in milliseconds.</summary>
    public int? Timeout
    {
        get => _timeout;
        init
        {
            _timeout = value;
            _explicitMask |= TimeoutBit;
        }
    }

    internal bool IsVolatileSpecified => (_explicitMask & VolatileBit) != 0;

    internal bool IsCompressSpecified => (_explicitMask & CompressBit) != 0;

    internal bool IsLocalSpecified => (_explicitMask & LocalBit) != 0;

    internal bool IsBroadcastSpecified => (_explicitMask & BroadcastBit) != 0;

    internal bool IsBinarySpecified => (_explicitMask & BinaryBit) != 0;

    internal bool IsTimeoutSpecified => (_explicitMask & TimeoutBit) != 0;

    internal BroadcastFlags CloneWith(bool? local = null, int? timeout = null)
    {
        var clone = new BroadcastFlags();
        clone._volatile = _volatile;
        clone._compress = _compress;
        clone._local = _local;
        clone._broadcast = _broadcast;
        clone._binary = _binary;
        clone._timeout = _timeout;
        clone._explicitMask = _explicitMask;
        if (local.HasValue)
        {
            clone._local = local.Value;
            clone._explicitMask |= LocalBit;
        }

        if (timeout.HasValue)
        {
            clone._timeout = timeout.Value;
            clone._explicitMask |= TimeoutBit;
        }

        return clone;
    }
}

/// <summary>
/// Protocol packet passed to adapter broadcast operations. <see cref="Data"/> follows Socket.IO
/// packet data shape: the event name followed by event arguments (binary values as <see cref="byte"/>[]).
/// </summary>
public sealed class AdapterBroadcastPacket
{
    /// <summary>Creates a broadcast packet.</summary>
    /// <param name="type">Socket.IO packet type.</param>
    /// <param name="namespace">Target namespace name.</param>
    /// <param name="data">Packet data array (event name followed by arguments).</param>
    /// <param name="id">Optional acknowledgement id.</param>
    public AdapterBroadcastPacket(SocketIoPacketType type, string @namespace, object?[] data, int? id = null)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            throw new ArgumentException("Namespace must be a non-empty string.", nameof(@namespace));
        }

        Type = type;
        Namespace = @namespace;
        Data = data ?? throw new ArgumentNullException(nameof(data));
        Id = id;
    }

    /// <summary>Socket.IO packet type.</summary>
    public SocketIoPacketType Type { get; }

    /// <summary>Target namespace name.</summary>
    public string Namespace { get; }

    /// <summary>Packet data array (event name followed by arguments).</summary>
    public object?[] Data { get; }

    /// <summary>Optional acknowledgement id.</summary>
    public int? Id { get; }
}

/// <summary>Socket descriptor returned by adapter <see cref="IAdapter.FetchSockets"/>.</summary>
public sealed class SocketIoAdapterSocket
{
    /// <summary>Socket identifier.</summary>
    public string Id { get; init; } = string.Empty;

    /// <summary>Handshake metadata (sanitized for remote sockets).</summary>
    public SocketIoHandshake Handshake { get; init; } = new();

    /// <summary>Rooms joined by the socket.</summary>
    public IReadOnlySet<string> Rooms { get; init; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Per-socket data object.</summary>
    public JsonObject Data { get; init; } = new();

    /// <summary>Whether the socket is hosted by this server process.</summary>
    public bool IsLocal { get; init; }
}

/// <summary>
/// Server-side emit packet passed to <see cref="IAdapter.ServerSideEmit"/>. When
/// <see cref="Ack"/> is set, the adapter reports the aggregated result once.
/// </summary>
public sealed class ServerSideEmitPacket
{
    /// <summary>Creates a server-side emit packet.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order (JSON-compatible values only).</param>
    /// <param name="ack">Optional aggregate acknowledgement callback.</param>
    public ServerSideEmitPacket(
        string eventName,
        object?[] args,
        Func<SocketIoServerSideEmitResult, Task>? ack = null)
    {
        if (string.IsNullOrWhiteSpace(eventName))
        {
            throw new ArgumentException("EventName must be a non-empty string.", nameof(eventName));
        }

        EventName = eventName;
        Args = args ?? throw new ArgumentNullException(nameof(args));
        Ack = ack;
    }

    /// <summary>Event name.</summary>
    public string EventName { get; }

    /// <summary>Event arguments in wire order.</summary>
    public object?[] Args { get; }

    /// <summary>Optional aggregate acknowledgement callback invoked exactly once by the adapter.</summary>
    public Func<SocketIoServerSideEmitResult, Task>? Ack { get; }

    /// <summary>Whether the caller requested an aggregate acknowledgement.</summary>
    public bool ExpectsAck => Ack is not null;
}

/// <summary>Aggregate result of a server-side emit with acknowledgement.</summary>
public sealed class SocketIoServerSideEmitResult
{
    /// <summary>Creates a server-side emit result.</summary>
    /// <param name="responses">Responses received from peer servers.</param>
    /// <param name="error">Timeout or failure error message, or <see langword="null"/> on success.</param>
    public SocketIoServerSideEmitResult(IEnumerable<object?>? responses = null, string? error = null)
    {
        Responses = responses?.ToArray() ?? Array.Empty<object?>();
        Error = error;
    }

    /// <summary>Responses received from peer servers.</summary>
    public IReadOnlyList<object?> Responses { get; }

    /// <summary>Error message when the emit timed out or failed; otherwise <see langword="null"/>.</summary>
    public string? Error { get; }

    /// <summary>Whether the emit completed without timeout or error.</summary>
    public bool IsSuccess => Error is null;

    /// <summary>Creates a successful result.</summary>
    /// <param name="responses">Responses received from peer servers.</param>
    /// <returns>A successful result.</returns>
    public static SocketIoServerSideEmitResult Succeeded(IEnumerable<object?>? responses = null) => new(responses);

    /// <summary>
    /// Creates a timeout result using the Node parity error text
    /// <c>timeout reached: only {received} responses received out of {expected}</c>.
    /// </summary>
    /// <param name="received">Number of responses received.</param>
    /// <param name="expected">Number of expected responses.</param>
    /// <returns>A timed-out result.</returns>
    public static SocketIoServerSideEmitResult TimedOut(int received, int expected) =>
        new(Array.Empty<object?>(),
            $"timeout reached: only {received} responses received out of {expected}");
}
