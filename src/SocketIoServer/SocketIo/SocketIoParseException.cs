// Socket.IO v5 文本帧解析异常 — 映射为连接关闭原因 "parse error"
namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Typed Socket.IO packet parse/validation error. Callers map this error to the Socket.IO close
/// reason <see cref="DefaultCloseReason"/> (<c>"parse error"</c>) without crashing the process.
/// </summary>
public sealed class SocketIoParseException : FormatException
{
    /// <summary>Node Socket.IO close reason used for malformed packets.</summary>
    public const string DefaultCloseReason = "parse error";

    /// <summary>Creates a parse exception with the default <c>"parse error"</c> close reason.</summary>
    /// <param name="message">Description of the malformed packet or invalid payload.</param>
    public SocketIoParseException(string message)
        : base(message)
    {
        CloseReason = DefaultCloseReason;
    }

    /// <summary>Creates a parse exception with the default <c>"parse error"</c> close reason.</summary>
    /// <param name="message">Description of the malformed packet or invalid payload.</param>
    /// <param name="innerException">Underlying JSON or argument error.</param>
    public SocketIoParseException(string message, Exception innerException)
        : base(message, innerException)
    {
        CloseReason = DefaultCloseReason;
    }

    /// <summary>Close reason to report to the connection layer (<c>"parse error"</c>).</summary>
    public string CloseReason { get; }
}
