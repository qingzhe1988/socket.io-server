using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>Frame kinds delivered by a low-level WebSocket frame source.</summary>
public enum EngineIoWebSocketFrameType
{
    /// <summary>Initial text data frame.</summary>
    Text,

    /// <summary>Initial binary data frame.</summary>
    Binary,

    /// <summary>Continuation frame for an in-progress fragmented message.</summary>
    Continuation,

    /// <summary>Close control frame.</summary>
    Close,
}

/// <summary>
/// One raw WebSocket frame (including fragmented data frames and close frames) used by the
/// Engine.IO WebSocket transport to reassemble fragmented messages before Engine.IO packet decoding.
/// </summary>
public sealed class EngineIoWebSocketFrame
{
    private EngineIoWebSocketFrame(
        EngineIoWebSocketFrameType type,
        byte[] data,
        bool isFinal,
        int? closeStatus,
        string? closeReason)
    {
        Type = type;
        Data = data;
        IsFinal = isFinal;
        CloseStatus = closeStatus;
        CloseReason = closeReason;
    }

    /// <summary>Frame kind.</summary>
    public EngineIoWebSocketFrameType Type { get; }

    /// <summary>Raw frame payload bytes (empty for close frames).</summary>
    public byte[] Data { get; }

    /// <summary>Whether this frame terminates the WebSocket message (FIN bit).</summary>
    public bool IsFinal { get; }

    /// <summary>WebSocket close status code for close frames.</summary>
    public int? CloseStatus { get; }

    /// <summary>WebSocket close reason for close frames.</summary>
    public string? CloseReason { get; }

    /// <summary>Creates an initial text frame.</summary>
    /// <param name="data">Raw UTF-8 payload bytes (fragments may split a multi-byte code point).</param>
    /// <param name="isFinal">Whether this frame is the final frame of the message.</param>
    public static EngineIoWebSocketFrame Text(ReadOnlyMemory<byte> data, bool isFinal = true) =>
        new(EngineIoWebSocketFrameType.Text, data.ToArray(), isFinal, null, null);

    /// <summary>Creates an initial text frame from a string.</summary>
    /// <param name="text">Text payload.</param>
    /// <param name="isFinal">Whether this frame is the final frame of the message.</param>
    public static EngineIoWebSocketFrame Text(string text, bool isFinal = true) =>
        Text(System.Text.Encoding.UTF8.GetBytes(text ?? throw new ArgumentNullException(nameof(text))), isFinal);

    /// <summary>Creates an initial binary frame.</summary>
    /// <param name="data">Raw binary payload bytes.</param>
    /// <param name="isFinal">Whether this frame is the final frame of the message.</param>
    public static EngineIoWebSocketFrame Binary(ReadOnlyMemory<byte> data, bool isFinal = true) =>
        new(EngineIoWebSocketFrameType.Binary, data.ToArray(), isFinal, null, null);

    /// <summary>Creates a continuation frame.</summary>
    /// <param name="data">Raw continuation payload bytes.</param>
    /// <param name="isFinal">Whether this frame is the final frame of the message.</param>
    public static EngineIoWebSocketFrame Continuation(ReadOnlyMemory<byte> data, bool isFinal) =>
        new(EngineIoWebSocketFrameType.Continuation, data.ToArray(), isFinal, null, null);

    /// <summary>Creates a close frame.</summary>
    /// <param name="closeStatus">Optional WebSocket close status code.</param>
    /// <param name="closeReason">Optional close reason.</param>
    public static EngineIoWebSocketFrame Close(int? closeStatus = null, string? closeReason = null) =>
        new(EngineIoWebSocketFrameType.Close, Array.Empty<byte>(), true, closeStatus, closeReason);
}

/// <summary>
/// Optional low-level frame source that an <see cref="IEngineIoWebSocket"/> implementation may also
/// implement when it can expose WebSocket fragmentation explicitly. <see cref="WebSocketTransport"/>
/// detects this interface and reassembles fragmented messages, validates cumulative payload limits and
/// maps protocol violations to WebSocket close codes. Implementations that only expose complete
/// messages through <see cref="IEngineIoWebSocket.ReceiveAsync"/> continue to work unchanged.
/// </summary>
public interface IEngineIoWebSocketFrameSource
{
    /// <summary>Receives the next raw frame, or <see langword="null"/> when the connection ended.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task<EngineIoWebSocketFrame?> ReceiveFrameAsync(CancellationToken cancellationToken = default);
}

/// <summary>
/// Raised when an inbound WebSocket text or binary frame exceeds
/// <see cref="Options.SocketIoServerOptions.MaxHttpBufferSize"/> (<c>maxPayload</c>). The transport
/// has already attempted the Node/ws-compatible close with status <c>1009</c> and an empty reason.
/// </summary>
public sealed class EngineIoWebSocketPayloadTooLargeException : Exception
{
    /// <summary>Creates the exception for an oversized frame.</summary>
    /// <param name="payloadLength">Measured wire payload length in bytes.</param>
    /// <param name="maxPayload">Configured byte limit.</param>
    public EngineIoWebSocketPayloadTooLargeException(long payloadLength, long maxPayload)
        : base($"WebSocket payload of {payloadLength} bytes exceeds maxHttpBufferSize ({maxPayload} bytes).")
    {
        PayloadLength = payloadLength;
        MaxPayload = maxPayload;
    }

    /// <summary>Measured wire payload length in bytes (including text type digit for text frames).</summary>
    public long PayloadLength { get; }

    /// <summary>Configured payload byte limit.</summary>
    public long MaxPayload { get; }
}
