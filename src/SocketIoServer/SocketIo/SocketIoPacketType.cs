// Socket.IO v5 数据包类型枚举 — 对应协议帧首字符 0-6
namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Socket.IO protocol v5 packet types, encoded as the ASCII digits <c>0</c>-<c>6</c> at the start
/// of every <c>SocketIoPacket</c> wire string (the Engine.IO <c>4</c> message prefix is handled by
/// the Engine.IO layer).
/// </summary>
public enum SocketIoPacketType : byte
{
    /// <summary>CONNECT (wire digit <c>0</c>) — connect to a namespace, optionally with an auth JSON object.</summary>
    Connect = 0,

    /// <summary>DISCONNECT (wire digit <c>1</c>) — disconnect from a namespace; no payload is allowed.</summary>
    Disconnect = 1,

    /// <summary>EVENT (wire digit <c>2</c>) — event dispatch with a non-empty JSON array payload.</summary>
    Event = 2,

    /// <summary>ACK (wire digit <c>3</c>) — acknowledgement with a JSON array payload (including <c>[]</c>).</summary>
    Ack = 3,

    /// <summary>CONNECT_ERROR (wire digit <c>4</c>) — connection error with a JSON string or object payload.</summary>
    ConnectError = 4,

    /// <summary>
    /// BINARY_EVENT (wire digit <c>5</c>) — event with a positive attachment count encoded as
    /// <c>&lt;attachments&gt;-</c> immediately after the type digit.
    /// </summary>
    BinaryEvent = 5,

    /// <summary>
    /// BINARY_ACK (wire digit <c>6</c>) — acknowledgement with a positive attachment count encoded as
    /// <c>&lt;attachments&gt;-</c> immediately after the type digit.
    /// </summary>
    BinaryAck = 6,
}
