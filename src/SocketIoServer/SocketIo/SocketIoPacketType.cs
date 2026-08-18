// Socket.IO 数据包类型枚举 — 对应 Socket.IO v5 协议帧类型
namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Socket.IO v5 数据包类型。
/// </summary>
public enum SocketIoPacketType : byte
{
    /// <summary>connect — 连接到 namespace</summary>
    Connect = 0,

    /// <summary>disconnect — 断开连接</summary>
    Disconnect = 1,

    /// <summary>event — 业务事件</summary>
    Event = 2,

    /// <summary>ack — 确认应答</summary>
    Ack = 3,

    /// <summary>connect_error — 连接错误</summary>
    ConnectError = 4,

    /// <summary>binary_event — 含二进制的业务事件</summary>
    BinaryEvent = 5,

    /// <summary>binary_ack — 含二进制的确认应答</summary>
    BinaryAck = 6
}
