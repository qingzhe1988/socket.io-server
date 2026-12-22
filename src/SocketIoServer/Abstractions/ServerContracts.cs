using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.Abstractions;

/// <summary>
/// Engine.IO server seam used by the Socket.IO server and host adapters.
/// </summary>
public interface IEngineIoServer
{
    /// <summary>Number of currently connected Engine.IO clients.</summary>
    int ClientsCount { get; }

    /// <summary>Time source injected into Engine.IO timers and handshake timestamps.</summary>
    TimeProvider TimeProvider { get; }

    /// <summary>Processes an HTTP polling request (or WebSocket upgrade probe) and produces the HTTP response.</summary>
    /// <param name="request">Host-agnostic request.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<EngineIoHttpResponse> ProcessHttpRequestAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken = default);

    /// <summary>Processes an upgraded WebSocket connection for the Engine.IO session.</summary>
    /// <param name="request">Host-agnostic upgrade request.</param>
    /// <param name="webSocket">Host-agnostic WebSocket transport.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task ProcessWebSocketAsync(
        EngineIoHttpRequest request,
        IEngineIoWebSocket webSocket,
        CancellationToken cancellationToken = default);

    /// <summary>Closes all active Engine.IO sessions and releases server resources.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task CloseAsync(CancellationToken cancellationToken = default);
}

/// <summary>
/// Public Socket.IO server contract (implemented by the concrete <c>SocketIoServer</c> type).
/// </summary>
public interface ISocketIoServer
{
    /// <summary>Root (<c>/</c>) namespace.</summary>
    SocketIoNamespace Sockets { get; }

    /// <summary>Engine.IO transport layer used by this server.</summary>
    IEngineIoServer Engine { get; }

    /// <summary>Time source injected through the server options.</summary>
    TimeProvider TimeProvider { get; }

    /// <summary>Diagnostics hook injected through the server options.</summary>
    ISocketIoDiagnostics Diagnostics { get; }

    /// <summary>Returns or creates a static namespace.</summary>
    /// <param name="name">Namespace name such as <c>/</c> or <c>/sdtus</c>.</param>
    SocketIoNamespace Of(string name);

    /// <summary>Registers middleware on the root namespace.</summary>
    /// <param name="middleware">Middleware to execute during CONNECT.</param>
    void Use(SocketIoMiddleware middleware);

    /// <summary>
    /// Compatibility alias for <see cref="OnServerSideEvent"/> matching Node's <c>server.on</c> API.
    /// </summary>
    /// <param name="eventName">Server-side event name.</param>
    /// <param name="handler">Handler receiving event arguments and an ack responder.</param>
    void On(string eventName, ServerSideEventHandler handler);

    /// <summary>Registers a handler for server-side events emitted by peer servers.</summary>
    /// <param name="eventName">Server-side event name.</param>
    /// <param name="handler">Handler receiving event arguments and an ack responder.</param>
    void OnServerSideEvent(string eventName, ServerSideEventHandler handler);

    /// <summary>Emits a server-side event to peer servers without waiting for acknowledgement.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments (JSON-compatible values only).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task ServerSideEmitAsync(string eventName, object?[] args, CancellationToken cancellationToken = default);

    /// <summary>Emits a server-side event and waits for acknowledgements from peer servers.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments (JSON-compatible values only).</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default);

    /// <summary>Emits a server-side event and waits for acknowledgements with an explicit timeout.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments (JSON-compatible values only).</param>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<SocketIoServerSideEmitResult> ServerSideEmitWithAckAsync(
        string eventName,
        object?[] args,
        int timeoutMs,
        CancellationToken cancellationToken = default);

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

    /// <summary>Fetches matching sockets across the namespace.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(CancellationToken cancellationToken = default);

    /// <summary>Fetches matching sockets across the namespace with an explicit timeout.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(int timeoutMs, CancellationToken cancellationToken = default);

    /// <summary>Disconnects matching sockets across the namespace.</summary>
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

    /// <summary>Replaces the adapter factory at runtime and reinitializes namespace adapters.</summary>
    /// <param name="adapterFactory">Adapter factory receiving each namespace.</param>
    void SetAdapter(Func<SocketIoNamespace, IAdapter> adapterFactory);

    /// <summary>Closes all sockets, adapters and the Engine.IO layer.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task CloseAsync(CancellationToken cancellationToken = default);
}
