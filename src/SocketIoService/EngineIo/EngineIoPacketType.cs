// Engine.IO 数据包类型枚举 — 对应 Engine.IO v4 协议帧类型
namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 数据包类型。
/// </summary>
public enum EngineIoPacketType : byte
{
    /// <summary>open — 握手/建立连接</summary>
    Open = 0,

    /// <summary>close — 关闭连接</summary>
    Close = 1,

    /// <summary>ping — 心跳请求</summary>
    Ping = 2,

    /// <summary>pong — 心跳应答</summary>
    Pong = 3,

    /// <summary>message — 业务消息</summary>
    Message = 4,

    /// <summary>upgrade — 协议升级</summary>
    Upgrade = 5,

    /// <summary>noop — 空操作</summary>
    Noop = 6
}
