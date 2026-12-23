using System.Buffers;
using System.Text;
using SocketIo.Protocol.EngineIo;

namespace SocketIo.Protocol.Abstractions;

/// <summary>
/// Host-agnostic view of an incoming Engine.IO HTTP request (polling GET/POST or WebSocket upgrade).
/// </summary>
public sealed class EngineIoHttpRequest
{
    /// <summary>HTTP method such as <c>GET</c> or <c>POST</c>.</summary>
    public string Method { get; init; } = "GET";

    /// <summary>Request path component (for example <c>/socket.io/</c>).</summary>
    public string Path { get; init; } = "/";

    /// <summary>Raw query string without a leading <c>?</c>, if present.</summary>
    public string QueryString { get; init; } = string.Empty;

    /// <summary>Request path plus query string, matching Node's request URL shape.</summary>
    public string Url
    {
        get
        {
            if (string.IsNullOrEmpty(QueryString))
            {
                return Path;
            }

            return QueryString[0] == '?' ? Path + QueryString : Path + "?" + QueryString;
        }
    }

    /// <summary>Parsed query parameters.</summary>
    public IReadOnlyDictionary<string, string> Query { get; init; } =
        new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>HTTP headers.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; init; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>Request body stream (for polling POST payloads).</summary>
    public Stream Body { get; init; } = Stream.Null;

    /// <summary>Declared content length in bytes, if known.</summary>
    public long? ContentLength { get; init; }

    /// <summary>Remote peer address.</summary>
    public string RemoteAddress { get; init; } = string.Empty;

    /// <summary>Whether the request arrived over TLS.</summary>
    public bool Secure { get; init; }

    /// <summary>Cancellation token aborted when the client disconnects or the request times out.</summary>
    public CancellationToken RequestAborted { get; init; } = CancellationToken.None;

    internal bool AllowRequestEvaluated { get; set; }

    internal bool HandshakeGateEvaluated { get; set; }

    internal EngineIo.EngineIoHandshakeError? HandshakeGateError { get; set; }
}

/// <summary>Engine.IO handshake middleware continuation matching Node <c>engine.use()</c>.</summary>
/// <param name="error">Optional handshake rejection error; <see langword="null"/> allows the handshake.</param>
public delegate Task EngineIoMiddlewareNext(EngineIoHandshakeError? error = null);

/// <summary>Engine.IO handshake middleware matching Node <c>engine.use()</c>.</summary>
/// <param name="request">Incoming Engine.IO handshake request.</param>
/// <param name="next">Continuation to call once; pass an error to reject the handshake.</param>
public delegate Task EngineIoMiddleware(EngineIoHttpRequest request, EngineIoMiddlewareNext next);

/// <summary>
/// Host-agnostic Engine.IO HTTP response produced by the core server.
/// </summary>
public sealed class EngineIoHttpResponse
{
    /// <summary>HTTP status code. Defaults to <c>200</c>.</summary>
    public int StatusCode { get; set; } = 200;

    /// <summary>Response headers keyed by header name (case-insensitive).</summary>
    public Dictionary<string, string> Headers { get; } = new(StringComparer.OrdinalIgnoreCase);

    /// <summary>Response body bytes.</summary>
    public byte[] Body { get; set; } = Array.Empty<byte>();

    /// <summary>Optional <c>Content-Type</c> value; hosts may also set it through <see cref="Headers"/>.</summary>
    public string? ContentType { get; set; }
}

/// <summary>Message kind delivered by an Engine.IO WebSocket transport abstraction.</summary>
public enum EngineIoWebSocketMessageType
{
    /// <summary>UTF-8 text frame.</summary>
    Text,

    /// <summary>Binary frame.</summary>
    Binary,

    /// <summary>Peer close frame.</summary>
    Close,
}

/// <summary>Host-agnostic WebSocket message passed between the host and Engine.IO core.</summary>
public sealed class EngineIoWebSocketMessage
{
    private byte[]? _utf8TextBytes;
    private readonly int _utf8TextLength;
    private readonly bool _utf8TextPooled;
    private string? _text;

    private EngineIoWebSocketMessage(
        EngineIoWebSocketMessageType type,
        string? text,
        byte[] data,
        int? closeStatus,
        string? closeReason,
        byte[]? utf8TextBytes = null,
        int utf8TextLength = -1,
        bool utf8TextPooled = false)
    {
        Type = type;
        _text = text;
        _utf8TextBytes = utf8TextBytes;
        _utf8TextLength = utf8TextLength >= 0 ? utf8TextLength : utf8TextBytes?.Length ?? 0;
        _utf8TextPooled = utf8TextPooled;
        Data = data;
        CloseStatus = closeStatus;
        CloseReason = closeReason;
    }

    /// <summary>Message kind.</summary>
    public EngineIoWebSocketMessageType Type { get; }

    /// <summary>Text payload for <see cref="EngineIoWebSocketMessageType.Text"/> messages.</summary>
    public string? Text => _text ??= _utf8TextBytes is null
        ? null
        : Encoding.UTF8.GetString(_utf8TextBytes, 0, _utf8TextLength);

    internal byte[]? Utf8TextBuffer => _utf8TextBytes;

    internal int Utf8TextLength => _utf8TextLength;

    internal bool HasUtf8Text => _utf8TextBytes is not null;

    internal void Release()
    {
        var buffer = _utf8TextBytes;
        if (buffer is null)
        {
            return;
        }

        _utf8TextBytes = null;
        if (_utf8TextPooled)
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    /// <summary>Binary payload for <see cref="EngineIoWebSocketMessageType.Binary"/> messages.</summary>
    public byte[] Data { get; }

    /// <summary>WebSocket close code for close messages.</summary>
    public int? CloseStatus { get; }

    /// <summary>WebSocket close reason for close messages.</summary>
    public string? CloseReason { get; }

    /// <summary>Creates a text message.</summary>
    /// <param name="text">UTF-8 text payload.</param>
    public static EngineIoWebSocketMessage FromText(string text) =>
        new(EngineIoWebSocketMessageType.Text, text ?? throw new ArgumentNullException(nameof(text)), Array.Empty<byte>(), null, null);

    internal static EngineIoWebSocketMessage FromUtf8Text(byte[] data)
    {
        ArgumentNullException.ThrowIfNull(data);
        return new(EngineIoWebSocketMessageType.Text, null, Array.Empty<byte>(), null, null, data);
    }

    internal static EngineIoWebSocketMessage FromPooledUtf8Text(byte[] buffer, int length)
    {
        ArgumentNullException.ThrowIfNull(buffer);
        return new(
            EngineIoWebSocketMessageType.Text,
            null,
            Array.Empty<byte>(),
            null,
            null,
            buffer,
            length,
            utf8TextPooled: true);
    }

    /// <summary>Creates a binary message.</summary>
    /// <param name="data">Binary payload.</param>
    public static EngineIoWebSocketMessage FromBinary(byte[] data) =>
        new(EngineIoWebSocketMessageType.Binary, null, data ?? throw new ArgumentNullException(nameof(data)), null, null);

    /// <summary>Creates a close message.</summary>
    /// <param name="closeStatus">Optional WebSocket close status code.</param>
    /// <param name="closeReason">Optional close reason.</param>
    public static EngineIoWebSocketMessage Close(int? closeStatus = null, string? closeReason = null) =>
        new(EngineIoWebSocketMessageType.Close, null, Array.Empty<byte>(), closeStatus, closeReason);
}

/// <summary>
/// Host-agnostic WebSocket connection abstraction used by the Engine.IO transport.
/// Implementations wrap the host framework's WebSocket without leaking host types into core.
/// </summary>
public interface IEngineIoWebSocket
{
    /// <summary>Whether the WebSocket is still open.</summary>
    bool IsOpen { get; }

    /// <summary>Receives the next text, binary or close message; returns <see langword="null"/> when the connection ended.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default);

    /// <summary>Sends a text frame.</summary>
    /// <param name="text">UTF-8 text payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SendTextAsync(string text, CancellationToken cancellationToken = default);

    /// <summary>Sends a binary frame.</summary>
    /// <param name="data">Binary payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default);

    /// <summary>Closes the WebSocket with an optional status code and reason.</summary>
    /// <param name="statusCode">WebSocket close status code.</param>
    /// <param name="reason">Optional close reason.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default);
}
