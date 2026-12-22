using System.Text.Json.Nodes;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.Abstractions;

/// <summary>
/// Error surfaced by Socket.IO namespace middleware. The optional <see cref="Data"/> payload is
/// serialized into the Socket.IO v5 <c>CONNECT_ERROR</c> payload as <c>{ message, data }</c>.
/// </summary>
public sealed class SocketIoMiddlewareException : Exception
{
    /// <summary>Creates a middleware error without structured data.</summary>
    /// <param name="message">Error message sent to the client.</param>
    public SocketIoMiddlewareException(string message)
        : base(message)
    {
    }

    /// <summary>Creates a middleware error with optional structured data.</summary>
    /// <param name="message">Error message sent to the client.</param>
    /// <param name="data">Optional JSON data sent with the error.</param>
    public SocketIoMiddlewareException(string message, JsonNode? data)
        : base(message)
    {
        Data = data;
    }

    /// <summary>Creates a middleware error with structured data and an inner exception.</summary>
    /// <param name="message">Error message sent to the client.</param>
    /// <param name="data">Optional JSON data sent with the error.</param>
    /// <param name="innerException">Underlying cause.</param>
    public SocketIoMiddlewareException(string message, JsonNode? data, Exception? innerException)
        : base(message, innerException)
    {
        Data = data;
    }

    /// <summary>Optional structured JSON payload sent with <c>CONNECT_ERROR</c>.</summary>
    public new JsonNode? Data { get; }
}

/// <summary>
/// Context passed to a Socket.IO event listener. <see cref="Ack"/> is present when the peer requested
/// an acknowledgement and must be invoked at most once.
/// </summary>
public sealed class SocketIoEventContext
{
    /// <summary>Creates an event context.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="ack">Optional one-shot acknowledgement responder.</param>
    public SocketIoEventContext(string eventName, object?[] args, Func<object?[], Task>? ack = null)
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

    /// <summary>Optional acknowledgement callback; absent when the peer did not request an ack.</summary>
    public Func<object?[], Task>? Ack { get; }
}

/// <summary>
/// Context passed to a server-side event handler registered with <c>OnServerSideEvent</c> or the
/// <c>On</c> compatibility alias.
/// </summary>
public sealed class ServerSideEventContext
{
    /// <summary>Creates a server-side event context.</summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="ack">Acknowledgement callback used to answer <c>ServerSideEmitWithAck</c>.</param>
    public ServerSideEventContext(string eventName, object?[] args, Func<object?[], Task> ack)
    {
        if (string.IsNullOrWhiteSpace(eventName))
        {
            throw new ArgumentException("EventName must be a non-empty string.", nameof(eventName));
        }

        EventName = eventName;
        Args = args ?? throw new ArgumentNullException(nameof(args));
        Ack = ack ?? throw new ArgumentNullException(nameof(ack));
    }

    /// <summary>Event name.</summary>
    public string EventName { get; }

    /// <summary>Event arguments in wire order.</summary>
    public object?[] Args { get; }

    /// <summary>Acknowledgement callback used to answer a server-side emit with ack.</summary>
    public Func<object?[], Task> Ack { get; }
}

/// <summary>Handler for incoming Socket.IO events and <c>onAny</c> notifications.</summary>
/// <param name="context">Event name, arguments and optional ack responder.</param>
public delegate Task SocketIoEventHandler(SocketIoEventContext context);

/// <summary>Handler for server-side events received from peer servers.</summary>
/// <param name="context">Event name, arguments and ack responder.</param>
public delegate Task ServerSideEventHandler(ServerSideEventContext context);

/// <summary>Continuation passed to Socket.IO middleware.</summary>
/// <param name="error">Optional middleware error; <see langword="null"/> allows the connection.</param>
public delegate Task SocketIoMiddlewareNext(SocketIoMiddlewareException? error = null);

/// <summary>Socket.IO namespace middleware executed during CONNECT.</summary>
/// <param name="socket">Socket being connected.</param>
/// <param name="next">Continuation to call exactly once.</param>
public delegate Task SocketIoMiddleware(SocketIoSocket socket, SocketIoMiddlewareNext next);

/// <summary>Socket-level inbound event middleware matching Node <c>socket.use()</c>.</summary>
/// <param name="context">Incoming event name, arguments and optional ack responder.</param>
/// <param name="next">Continuation to call once; pass an error to reject the event.</param>
public delegate Task SocketIoEventMiddleware(SocketIoEventContext context, SocketIoMiddlewareNext next);

/// <summary>Handler invoked when a socket connects to a namespace.</summary>
/// <param name="socket">Connected socket.</param>
public delegate Task SocketIoConnectionEventHandler(SocketIoSocket socket);

/// <summary>Result of a single-socket emit with acknowledgement.</summary>
public sealed class SocketIoAckResult
{
    /// <summary>Creates an acknowledgement result.</summary>
    /// <param name="args">Acknowledgement arguments returned by the peer.</param>
    /// <param name="timedOut">Whether the acknowledgement timed out.</param>
    /// <param name="error">Optional error message; timeout errors use <c>"operation has timed out"</c>.</param>
    public SocketIoAckResult(IEnumerable<object?>? args = null, bool timedOut = false, string? error = null)
    {
        Args = args?.ToArray() ?? Array.Empty<object?>();
        TimedOut = timedOut;
        Error = error;
    }

    /// <summary>Acknowledgement arguments returned by the peer.</summary>
    public IReadOnlyList<object?> Args { get; }

    /// <summary>Whether the acknowledgement timed out.</summary>
    public bool TimedOut { get; }

    /// <summary>Error message when the acknowledgement failed or timed out; otherwise <see langword="null"/>.</summary>
    public string? Error { get; }

    /// <summary>Whether the acknowledgement completed successfully without timeout or error.</summary>
    public bool IsSuccess => !TimedOut && Error is null;

    /// <summary>Creates a successful acknowledgement result from the given arguments.</summary>
    /// <param name="args">Acknowledgement arguments.</param>
    /// <returns>A successful result.</returns>
    public static SocketIoAckResult FromArgs(IEnumerable<object?>? args = null) => new(args);

    /// <summary>Creates a timed-out acknowledgement result.</summary>
    /// <param name="error">Error message; defaults to the Node parity text.</param>
    /// <returns>A timed-out result.</returns>
    public static SocketIoAckResult Timeout(string error = "operation has timed out") => new(null, true, error);

    /// <summary>Creates a failed acknowledgement result.</summary>
    /// <param name="error">Error message.</param>
    /// <returns>A failed result.</returns>
    public static SocketIoAckResult Failure(string error) => new(null, false, error);
}

/// <summary>Result of a broadcast emit with acknowledgement aggregation.</summary>
public sealed class SocketIoBroadcastAckResult
{
    /// <summary>Creates a broadcast acknowledgement result.</summary>
    /// <param name="responses">Acknowledgement argument arrays received from clients.</param>
    /// <param name="timedOut">Whether the acknowledgement deadline was reached.</param>
    /// <param name="error">Optional error message; timeout errors use <c>"operation has timed out"</c>.</param>
    public SocketIoBroadcastAckResult(IEnumerable<object?[]>? responses = null, bool timedOut = false, string? error = null)
    {
        Responses = responses?.ToArray() ?? Array.Empty<object?[]>();
        TimedOut = timedOut;
        Error = error;
    }

    /// <summary>Acknowledgement argument arrays received from each client.</summary>
    public IReadOnlyList<object?[]> Responses { get; }

    /// <summary>Number of client responses received.</summary>
    public int ResponseCount => Responses.Count;

    /// <summary>Whether the acknowledgement deadline was reached.</summary>
    public bool TimedOut { get; }

    /// <summary>Error message when the operation failed or timed out; otherwise <see langword="null"/>.</summary>
    public string? Error { get; }

    /// <summary>Whether the operation completed successfully without timeout or error.</summary>
    public bool IsSuccess => !TimedOut && Error is null;

    /// <summary>Creates a successful broadcast acknowledgement result.</summary>
    /// <param name="responses">Acknowledgement argument arrays.</param>
    /// <returns>A successful result.</returns>
    public static SocketIoBroadcastAckResult FromResponses(IEnumerable<object?[]>? responses = null) => new(responses);

    /// <summary>Creates a timed-out broadcast acknowledgement result preserving partial responses.</summary>
    /// <param name="responses">Responses received before timeout.</param>
    /// <param name="error">Error message; defaults to the Node parity text.</param>
    /// <returns>A timed-out result.</returns>
    public static SocketIoBroadcastAckResult Timeout(
        IEnumerable<object?[]>? responses = null,
        string error = "operation has timed out") => new(responses, true, error);
}

/// <summary>Representation of a socket returned by <c>FetchSocketsAsync</c> (local or remote).</summary>
public interface ISocketIoRemoteSocket
{
    /// <summary>Socket identifier.</summary>
    string Id { get; }

    /// <summary>Handshake metadata (sanitized for remote sockets).</summary>
    SocketIoHandshake Handshake { get; }

    /// <summary>Rooms currently joined by the socket.</summary>
    IReadOnlySet<string> Rooms { get; }

    /// <summary>Mutable per-socket data object.</summary>
    JsonObject Data { get; }

    /// <summary>Whether this socket belongs to the local server process.</summary>
    bool IsLocal { get; }

    /// <summary>Disconnects the socket.</summary>
    /// <param name="close">Whether to close the underlying connection.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task DisconnectAsync(bool close = false, CancellationToken cancellationToken = default);
}

/// <summary>
/// Engine.IO connection surface exposed through <c>socket.conn</c>.
/// </summary>
public interface ISocketIoConnection
{
    /// <summary>Remote peer address.</summary>
    string RemoteAddress { get; }

    /// <summary>
    /// Raised for Engine.IO packets observed on the connection (message, pong, etc.),
    /// matching Node's <c>conn.packet</c> event semantics.
    /// </summary>
    event Action<EngineIoPacket>? Packet;
}
