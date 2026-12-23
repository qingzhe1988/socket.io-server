using System.Text.Json.Nodes;
using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.Abstractions;

/// <summary>
/// Public Socket.IO socket contract (implemented by the concrete <c>SocketIoSocket</c> type).
/// </summary>
public interface ISocketIoSocket
{
    /// <summary>Socket identifier.</summary>
    string Id { get; }

    /// <summary>Handshake metadata captured when the socket connected.</summary>
    SocketIoHandshake Handshake { get; }

    /// <summary>Mutable and replaceable per-socket data object.</summary>
    JsonObject Data { get; set; }

    /// <summary>Rooms currently joined by the socket (including the socket id room).</summary>
    IReadOnlySet<string> Rooms { get; }

    /// <summary>Whether the socket is currently connected.</summary>
    bool Connected { get; }

    /// <summary>Whether connection state (rooms, data and missed events) was recovered.</summary>
    bool Recovered { get; }

    /// <summary>Private session identifier used for connection state recovery, when enabled.</summary>
    string? PrivateSessionId { get; }

    /// <summary>Underlying Engine.IO connection exposed as <c>socket.conn</c>.</summary>
    ISocketIoConnection Conn { get; }

    /// <summary>Returns the registered listeners for an event, equivalent to Node <c>socket.listeners(event)</c>.</summary>
    /// <param name="eventName">Event name.</param>
    IReadOnlyList<SocketIoEventHandler> Listeners(string eventName);

    /// <summary>Returns the number of registered listeners for an event.</summary>
    /// <param name="eventName">Event name.</param>
    int ListenerCount(string eventName);

    /// <summary>Registers a listener for an event.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="handler">Event handler.</param>
    void On(string eventName, SocketIoEventHandler handler);

    /// <summary>Registers a one-shot listener for an event.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="handler">Event handler.</param>
    void Once(string eventName, SocketIoEventHandler handler);

    /// <summary>Removes a listener for an event, or all listeners for the event when <paramref name="handler"/> is null.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="handler">Optional specific handler to remove.</param>
    void Off(string eventName, SocketIoEventHandler? handler = null);

    /// <summary>Removes all listeners, or all listeners for a specific event when provided.</summary>
    /// <param name="eventName">Optional event name.</param>
    void RemoveAllListeners(string? eventName = null);

    /// <summary>Registers a catch-all listener receiving the event name, arguments and optional ack.</summary>
    /// <param name="handler">Any-event handler.</param>
    void OnAny(SocketIoEventHandler handler);

    /// <summary>Adds an incoming catch-all listener at the front of the listener list.</summary>
    /// <param name="handler">Any-event handler.</param>
    void PrependAny(SocketIoEventHandler handler);

    /// <summary>Removes one incoming catch-all listener, or all of them when <paramref name="handler"/> is null.</summary>
    /// <param name="handler">Optional handler to remove.</param>
    void OffAny(SocketIoEventHandler? handler = null);

    /// <summary>Returns a snapshot of registered incoming catch-all listeners.</summary>
    IReadOnlyList<SocketIoEventHandler> ListenersAny();

    /// <summary>Registers a catch-all listener invoked for events emitted to this socket.</summary>
    /// <param name="handler">Outgoing-event handler.</param>
    void OnAnyOutgoing(SocketIoEventHandler handler);

    /// <summary>Adds an outgoing catch-all listener at the front of the listener list.</summary>
    /// <param name="handler">Outgoing-event handler.</param>
    void PrependAnyOutgoing(SocketIoEventHandler handler);

    /// <summary>Removes one outgoing catch-all listener, or all of them when <paramref name="handler"/> is null.</summary>
    /// <param name="handler">Optional handler to remove.</param>
    void OffAnyOutgoing(SocketIoEventHandler? handler = null);

    /// <summary>Returns a snapshot of registered outgoing catch-all listeners.</summary>
    IReadOnlyList<SocketIoEventHandler> ListenersAnyOutgoing();

    /// <summary>Registers socket-level inbound event middleware matching Node <c>socket.use()</c>.</summary>
    /// <param name="middleware">Middleware executed before event listeners.</param>
    void Use(SocketIoEventMiddleware middleware);

    /// <summary>Creates a broadcast operator targeting a room and excluding this socket.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator To(string room);

    /// <summary>Creates a broadcast operator targeting multiple rooms and excluding this socket.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator To(IReadOnlyCollection<string> rooms);

    /// <summary>Alias of <see cref="To(string)"/> excluding this socket.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator In(string room);

    /// <summary>Alias of <see cref="To(IReadOnlyCollection{String})"/> excluding this socket.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator In(IReadOnlyCollection<string> rooms);

    /// <summary>Creates a broadcast operator excluding a room and this socket.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator Except(string room);

    /// <summary>Creates a broadcast operator excluding multiple rooms and this socket.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator Except(IReadOnlyCollection<string> rooms);

    /// <summary>Creates a broadcast operator restricted to the local server, excluding this socket.</summary>
    IBroadcastOperator Local();

    /// <summary>Creates a broadcast operator with an acknowledgement timeout, excluding this socket.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    IBroadcastOperator Timeout(int timeoutMs);

    /// <summary>Fetches matching sockets excluding this socket.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(CancellationToken cancellationToken = default);

    /// <summary>Disconnects matching sockets excluding this socket.</summary>
    /// <param name="close">Whether to close underlying connections.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectSocketsAsync(bool close = false, CancellationToken cancellationToken = default);

    /// <summary>Node-style lowercase alias of <see cref="EmitWithAckAsync"/>.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="timeoutMs">Acknowledgement timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<SocketIoAckResult> emitWithAck(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default);

    /// <summary>Emits an event to this socket.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task EmitAsync(string eventName, object?[] args, CancellationToken cancellationToken = default);

    /// <summary>Emits a <c>message</c> event matching Node <c>socket.send()</c>.</summary>
    /// <param name="args">Message arguments in wire order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SendAsync(object?[] args, CancellationToken cancellationToken = default);

    /// <summary>Alias of <see cref="SendAsync"/> matching Node <c>socket.write()</c>.</summary>
    /// <param name="args">Message arguments in wire order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task WriteAsync(object?[] args, CancellationToken cancellationToken = default);

    /// <summary>Emits an event and waits for the client acknowledgement with a timeout.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="timeoutMs">Acknowledgement timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<SocketIoAckResult> EmitWithAckAsync(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default);

    /// <summary>Joins the socket to a room.</summary>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task JoinAsync(string room, CancellationToken cancellationToken = default);

    /// <summary>Joins the socket to multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task JoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Leaves a room.</summary>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task LeaveAsync(string room, CancellationToken cancellationToken = default);

    /// <summary>Leaves multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task LeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Disconnects the socket.</summary>
    /// <param name="close">Whether to close the underlying Engine.IO connection.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectAsync(bool close = false, CancellationToken cancellationToken = default);
}

/// <summary>
/// Socket.IO namespace contract (implemented by the concrete <c>SocketIoNamespace</c> type).
/// </summary>
public interface ISocketIoNamespace
{
    /// <summary>Namespace name, for example <c>/</c> or <c>/sdtus</c>.</summary>
    string Name { get; }

    /// <summary>Adapter associated with this namespace.</summary>
    IAdapter Adapter { get; }

    /// <summary>Local sockets keyed by socket id.</summary>
    IReadOnlyDictionary<string, SocketIoSocket> Sockets { get; }

    /// <summary>Registers namespace middleware.</summary>
    /// <param name="middleware">Middleware to execute on CONNECT.</param>
    void Use(SocketIoMiddleware middleware);

    /// <summary>Registers a connection handler.</summary>
    /// <param name="handler">Handler invoked when a socket connects.</param>
    void OnConnection(SocketIoConnectionEventHandler handler);

    /// <summary>Creates a broadcast operator targeting a room.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator To(string room);

    /// <summary>Creates a broadcast operator targeting multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator To(IReadOnlyCollection<string> rooms);

    /// <summary>Alias of <see cref="To(string)"/> targeting a room.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator In(string room);

    /// <summary>Alias of <see cref="To(IReadOnlyCollection{String})"/>.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator In(IReadOnlyCollection<string> rooms);

    /// <summary>Creates a broadcast operator excluding a room.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator Except(string room);

    /// <summary>Creates a broadcast operator excluding multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator Except(IReadOnlyCollection<string> rooms);

    /// <summary>Creates a broadcast operator restricted to the local server.</summary>
    IBroadcastOperator Local();

    /// <summary>Creates a broadcast operator with an acknowledgement timeout.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    IBroadcastOperator Timeout(int timeoutMs);

    /// <summary>Fetches matching sockets.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(CancellationToken cancellationToken = default);

    /// <summary>Fetches matching sockets with an explicit timeout.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(int timeoutMs, CancellationToken cancellationToken = default);

    /// <summary>Disconnects matching sockets.</summary>
    /// <param name="close">Whether to close the underlying connections.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectSocketsAsync(bool close = false, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets join a room.</summary>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsJoinAsync(string room, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets join multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsJoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets leave a room.</summary>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsLeaveAsync(string room, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets leave multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsLeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);
}

/// <summary>
/// Fluent Socket.IO broadcast operator contract (implemented by <c>BroadcastOperator</c>).
/// </summary>
public interface IBroadcastOperator
{
    /// <summary>Targets a room.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator To(string room);

    /// <summary>Targets multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator To(IReadOnlyCollection<string> rooms);

    /// <summary>Alias of <see cref="To(string)"/> targeting a room.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator In(string room);

    /// <summary>Alias of <see cref="To(IReadOnlyCollection{String})"/>.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator In(IReadOnlyCollection<string> rooms);

    /// <summary>Excludes a room.</summary>
    /// <param name="room">Room name.</param>
    IBroadcastOperator Except(string room);

    /// <summary>Excludes multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    IBroadcastOperator Except(IReadOnlyCollection<string> rooms);

    /// <summary>Restricts delivery to the local server, bypassing cross-node adapters.</summary>
    IBroadcastOperator Local();

    /// <summary>Sets an acknowledgement timeout.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    IBroadcastOperator Timeout(int timeoutMs);

    /// <summary>Broadcasts an event and returns whether the operation was accepted.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<bool> EmitAsync(string eventName, object?[] args, CancellationToken cancellationToken = default);

    /// <summary>Broadcasts an event and aggregates client acknowledgements.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<SocketIoBroadcastAckResult> EmitWithAckAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default);

    /// <summary>Fetches matching sockets.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(CancellationToken cancellationToken = default);

    /// <summary>Disconnects matching sockets.</summary>
    /// <param name="close">Whether to close the underlying connections.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectSocketsAsync(bool close = false, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets join a room.</summary>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsJoinAsync(string room, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets join multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsJoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets leave a room.</summary>
    /// <param name="room">Room name.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsLeaveAsync(string room, CancellationToken cancellationToken = default);

    /// <summary>Makes matching sockets leave multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SocketsLeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default);

    /// <summary>Node-style lowercase alias of <see cref="EmitWithAckAsync"/>.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<SocketIoBroadcastAckResult> emitWithAck(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default);
}
