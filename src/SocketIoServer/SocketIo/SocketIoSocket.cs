using System.Collections.Frozen;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Concrete Socket.IO socket implementing the public <see cref="ISocketIoSocket"/> contract, the
/// adapter-facing <see cref="IAdapterLocalSocket"/> view and lifecycle/handshake/room/listener state.
/// </summary>
/// <remarks>
/// Event dispatch from inbound EVENT/ACK packets and outbound emit/ack plumbing belong to Todo 18;
/// this type exposes listener registration plus the reserved lifecycle/error seams those layers use.
/// </remarks>
public partial class SocketIoSocket : ISocketIoSocket, IAdapterLocalSocket
{
    private static readonly IReadOnlySet<string> EmptyRooms =
        Array.Empty<string>().ToFrozenSet(StringComparer.Ordinal);

    private static readonly HashSet<string> ReservedEventNames = new(StringComparer.Ordinal)
    {
        "connect",
        "connect_error",
        "disconnect",
        "disconnecting",
        "newListener",
        "removeListener",
    };

    private static readonly SocketIoEventHandler NoOpErrorListener =
        static context => Task.CompletedTask;

    private readonly object _stateGate = new();
    private readonly object _listenerGate = new();
    private readonly SocketIoNamespace? _namespace;
    private readonly SocketIoClient? _client;
    private readonly ISocketIoConnection _connection;
    private readonly SocketIoHandshake _handshake;
    private readonly string _id;
    private readonly Dictionary<string, List<ListenerEntry>> _listeners = new(StringComparer.Ordinal);
    private readonly List<SocketIoEventHandler> _anyListeners = new();
    private JsonObject _data = new();
    private volatile bool _connected;
    private bool _closing;
    private bool _cleanedUp;

    /// <summary>
    /// Creates a disconnected placeholder socket used by legacy tests and adapters that only need a
    /// neutral <see cref="SocketIoSocket"/> instance.
    /// </summary>
    public SocketIoSocket()
        : this(null, null, string.Empty, new SocketIoHandshake(), new NullSocketIoConnection())
    {
    }

    internal SocketIoSocket(
        SocketIoNamespace? @namespace,
        SocketIoClient? client,
        string id,
        SocketIoHandshake handshake,
        ISocketIoConnection connection)
    {
        _namespace = @namespace;
        _client = client;
        _id = id ?? string.Empty;
        _handshake = handshake ?? throw new ArgumentNullException(nameof(handshake));
        _connection = connection ?? throw new ArgumentNullException(nameof(connection));
        On("error", NoOpErrorListener);
    }

    /// <inheritdoc />
    public string Id => _id;

    /// <inheritdoc />
    public SocketIoHandshake Handshake => _handshake;

    /// <inheritdoc />
    public JsonObject Data
    {
        get
        {
            lock (_stateGate)
            {
                return _data;
            }
        }
        set
        {
            ArgumentNullException.ThrowIfNull(value);
            lock (_stateGate)
            {
                _data = value;
            }
        }
    }

    /// <inheritdoc />
    public IReadOnlySet<string> Rooms
    {
        get
        {
            var adapter = _namespace?.Adapter;
            if (adapter is null || !adapter.Sids.TryGetValue(_id, out var rooms))
            {
                return EmptyRooms;
            }

            return new HashSet<string>(rooms, StringComparer.Ordinal);
        }
    }

    /// <inheritdoc />
    public bool Connected => _connected;

    /// <inheritdoc />
    public ISocketIoConnection Conn => _connection;

    /// <summary>Number of registered catch-all listeners (Node <c>_anyListeners.length</c>).</summary>
    internal int AnyListenerCount
    {
        get
        {
            lock (_listenerGate)
            {
                return _anyListeners.Count;
            }
        }
    }

    /// <inheritdoc />
    public IReadOnlyList<SocketIoEventHandler> Listeners(string eventName)
    {
        ArgumentNullException.ThrowIfNull(eventName);
        lock (_listenerGate)
        {
            if (!_listeners.TryGetValue(eventName, out var entries) || entries.Count == 0)
            {
                return Array.Empty<SocketIoEventHandler>();
            }

            var result = new SocketIoEventHandler[entries.Count];
            for (var index = 0; index < entries.Count; index++)
            {
                result[index] = entries[index].Handler;
            }

            return result;
        }
    }

    /// <inheritdoc />
    public int ListenerCount(string eventName)
    {
        ArgumentNullException.ThrowIfNull(eventName);
        lock (_listenerGate)
        {
            return _listeners.TryGetValue(eventName, out var entries) ? entries.Count : 0;
        }
    }

    /// <inheritdoc />
    public void On(string eventName, SocketIoEventHandler handler)
    {
        ArgumentNullException.ThrowIfNull(eventName);
        ArgumentNullException.ThrowIfNull(handler);
        lock (_listenerGate)
        {
            AddEntryLocked(eventName, handler, once: false);
        }
    }

    /// <inheritdoc />
    public void Once(string eventName, SocketIoEventHandler handler)
    {
        ArgumentNullException.ThrowIfNull(eventName);
        ArgumentNullException.ThrowIfNull(handler);
        lock (_listenerGate)
        {
            AddEntryLocked(eventName, handler, once: true);
        }
    }

    /// <inheritdoc />
    public void Off(string eventName, SocketIoEventHandler? handler = null)
    {
        ArgumentNullException.ThrowIfNull(eventName);
        lock (_listenerGate)
        {
            if (!_listeners.TryGetValue(eventName, out var entries))
            {
                return;
            }

            if (handler is null)
            {
                _listeners.Remove(eventName);
                return;
            }

            for (var index = 0; index < entries.Count; index++)
            {
                if (entries[index].Handler.Equals(handler))
                {
                    entries.RemoveAt(index);
                    if (entries.Count == 0)
                    {
                        _listeners.Remove(eventName);
                    }

                    return;
                }
            }
        }
    }

    /// <inheritdoc />
    public void RemoveAllListeners(string? eventName = null)
    {
        lock (_listenerGate)
        {
            if (eventName is null)
            {
                _listeners.Clear();
                return;
            }

            _listeners.Remove(eventName);
        }
    }

    /// <inheritdoc />
    public void OnAny(SocketIoEventHandler handler)
    {
        ArgumentNullException.ThrowIfNull(handler);
        lock (_listenerGate)
        {
            _anyListeners.Add(handler);
        }
    }

    /// <inheritdoc />
    public Task EmitAsync(string eventName, object?[] args, CancellationToken cancellationToken = default)
    {
        ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();
        throw new NotSupportedException("Socket event emission is implemented in Todo 18.");
    }

    /// <inheritdoc />
    public Task<SocketIoAckResult> EmitWithAckAsync(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default)
    {
        ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();
        throw new NotSupportedException("Socket event emission is implemented in Todo 18.");
    }

    /// <inheritdoc />
    public Task JoinAsync(string room, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(room);
        return JoinAsync(new[] { room }, cancellationToken);
    }

    /// <inheritdoc />
    public async Task JoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        if (_cleanedUp)
        {
            return;
        }

        var adapter = _namespace?.Adapter;
        if (adapter is null)
        {
            return;
        }

        await adapter.AddAll(Id, rooms, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task LeaveAsync(string room, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(room);
        cancellationToken.ThrowIfCancellationRequested();
        var adapter = _namespace?.Adapter;
        if (adapter is null)
        {
            return;
        }

        await adapter.Del(Id, room, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public async Task LeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        var adapter = _namespace?.Adapter;
        if (adapter is null)
        {
            return;
        }

        foreach (var room in rooms)
        {
            ArgumentNullException.ThrowIfNull(room);
            cancellationToken.ThrowIfCancellationRequested();
            await adapter.Del(Id, room, cancellationToken).ConfigureAwait(false);
        }
    }

    /// <inheritdoc />
    public async Task DisconnectAsync(bool close = false, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        if (!Connected)
        {
            return;
        }

        if (close)
        {
            if (_client is not null)
            {
                await _client.DisconnectAllSocketsAndCloseAsync(cancellationToken).ConfigureAwait(false);
                if (Connected)
                {
                    await ServerDisconnectAsync(cancellationToken).ConfigureAwait(false);
                }

                return;
            }

            await CloseCoreAsync(
                "server namespace disconnect",
                null,
                removeBridgeMapping: false,
                cancellationToken).ConfigureAwait(false);
            return;
        }

        await ServerDisconnectAsync(cancellationToken).ConfigureAwait(false);
    }

    Task IAdapterLocalSocket.DeliverAsync(
        AdapterBroadcastPacket packet,
        CancellationToken cancellationToken) =>
        throw new NotSupportedException("Adapter broadcast delivery is implemented in Todo 19.");

    Task IAdapterLocalSocket.DeliverWithAckAsync(
        AdapterBroadcastPacket packet,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken) =>
        throw new NotSupportedException("Adapter broadcast delivery is implemented in Todo 19.");

    internal IReadOnlyList<SocketIoEventHandler> SnapshotAnyListeners()
    {
        lock (_listenerGate)
        {
            return _anyListeners.ToArray();
        }
    }

    internal async Task MarkConnectedAsync(CancellationToken cancellationToken = default)
    {
        lock (_stateGate)
        {
            if (_cleanedUp)
            {
                return;
            }

            _connected = true;
        }

        try
        {
            await JoinAsync(Id, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            lock (_stateGate)
            {
                _connected = false;
            }

            throw;
        }
    }

    internal async Task AbandonAsync(CancellationToken cancellationToken = default)
    {
        lock (_stateGate)
        {
            if (_cleanedUp)
            {
                return;
            }

            _cleanedUp = true;
            _connected = false;
        }

        if (_namespace is not null)
        {
            try
            {
                await _namespace.Adapter.DelAll(Id, cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Pre-connect cleanup is best-effort.
            }
        }
    }

    internal Task HandleBridgeDisconnectAsync(
        string reason,
        string? description,
        CancellationToken cancellationToken = default) =>
        CloseCoreAsync(reason, description, removeBridgeMapping: false, cancellationToken);

    internal async Task ServerDisconnectAsync(CancellationToken cancellationToken = default)
    {
        if (!Connected)
        {
            return;
        }

        if (_client is not null && _namespace is not null)
        {
            try
            {
                await _client.SendPacketAsync(
                    new SocketIoPacket(
                        SocketIoPacketType.Disconnect,
                        _namespace.Name,
                        string.Empty,
                        null,
                        0),
                    cancellationToken).ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Disconnect cleanup must proceed even when the transport rejects the frame.
            }
        }

        await CloseCoreAsync(
            "server namespace disconnect",
            null,
            removeBridgeMapping: true,
            cancellationToken).ConfigureAwait(false);
    }

    internal Task RaiseErrorAsync(Exception error)
    {
        ArgumentNullException.ThrowIfNull(error);
        return InvokeListenersAsync(
            "error",
            new object?[] { error },
            ack: null,
            isolateExceptions: true);
    }

    internal async Task InvokeListenersAsync(
        string eventName,
        object?[] args,
        Func<object?[], Task>? ack,
        bool isolateExceptions)
    {
        List<ListenerEntry> snapshot;
        lock (_listenerGate)
        {
            snapshot = _listeners.TryGetValue(eventName, out var entries)
                ? new List<ListenerEntry>(entries)
                : new List<ListenerEntry>();
        }

        foreach (var entry in snapshot)
        {
            if (entry.Once)
            {
                if (Interlocked.Exchange(ref entry.Invoked, 1) != 0)
                {
                    continue;
                }

                lock (_listenerGate)
                {
                    if (_listeners.TryGetValue(eventName, out var current))
                    {
                        current.Remove(entry);
                        if (current.Count == 0)
                        {
                            _listeners.Remove(eventName);
                        }
                    }
                }
            }

            var context = new SocketIoEventContext(eventName, args, ack);
            try
            {
                var task = entry.Handler(context);
                if (task is not null)
                {
                    await task.ConfigureAwait(false);
                }
            }
            catch (Exception) when (isolateExceptions)
            {
                // Reserved lifecycle/error listener failures must not break cleanup or dispatch.
            }
        }
    }

    private async Task CloseCoreAsync(
        string reason,
        string? description,
        bool removeBridgeMapping,
        CancellationToken cancellationToken)
    {
        lock (_stateGate)
        {
            if (!_connected || _closing)
            {
                return;
            }

            _closing = true;
        }

        SocketIoClientNamespaceConnection? removedConnection = null;
        try
        {
            await InvokeListenersAsync(
                "disconnecting",
                new object?[] { reason, description },
                ack: null,
                isolateExceptions: true).ConfigureAwait(false);

            if (_namespace is not null)
            {
                try
                {
                    await _namespace.Adapter.DelAll(Id, cancellationToken).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    // Room cleanup is best-effort; namespace/socket state must still be released.
                }

                _namespace.RemoveSocketEverywhere(this);
            }

            if (removeBridgeMapping && _client is not null)
            {
                removedConnection = _client.RemoveConnectionForSocket(this);
            }

            lock (_stateGate)
            {
                _connected = false;
                _cleanedUp = true;
            }

            await InvokeListenersAsync(
                "disconnect",
                new object?[] { reason, description },
                ack: null,
                isolateExceptions: true).ConfigureAwait(false);

            _namespace?.Options.Diagnostics.SocketDisconnected(_namespace.Name, Id, reason);
        }
        finally
        {
            lock (_stateGate)
            {
                _closing = false;
            }
        }

        if (removedConnection is not null && _client is not null)
        {
            _client.NotifySocketDisconnected(removedConnection, reason, description);
        }
    }

    private void AddEntryLocked(string eventName, SocketIoEventHandler handler, bool once)
    {
        if (!_listeners.TryGetValue(eventName, out var entries))
        {
            entries = new List<ListenerEntry>();
            _listeners[eventName] = entries;
        }

        entries.Add(new ListenerEntry(handler, once));
    }

    private static void ValidateEmitEventName(string eventName)
    {
        if (string.IsNullOrEmpty(eventName))
        {
            throw new ArgumentException("Event name must be a non-empty string.", nameof(eventName));
        }

        if (ReservedEventNames.Contains(eventName))
        {
            throw new ArgumentException($"\"{eventName}\" is a reserved event name");
        }
    }

    private sealed class ListenerEntry
    {
        public ListenerEntry(SocketIoEventHandler handler, bool once)
        {
            Handler = handler;
            Once = once;
        }

        public SocketIoEventHandler Handler { get; }

        public bool Once { get; }

        public int Invoked;
    }

    private sealed class NullSocketIoConnection : ISocketIoConnection
    {
        public string RemoteAddress => string.Empty;

        public event Action<EngineIoPacket>? Packet
        {
            add { }
            remove { }
        }
    }
}
