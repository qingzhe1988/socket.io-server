// Engine.IO 数据包类型枚举 — 对应 Engine.IO v4 协议帧类型
namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 packet types, encoded as the ASCII digits <c>0</c>-<c>6</c> at the start of text frames.
/// </summary>
public enum EngineIoPacketType : byte
{
    /// <summary>open (wire digit <c>0</c>) — handshake/open packet.</summary>
    Open = 0,

    /// <summary>close (wire digit <c>1</c>) — close the connection.</summary>
    Close = 1,

    /// <summary>ping (wire digit <c>2</c>) — heartbeat request (server to client in Engine.IO v4).</summary>
    Ping = 2,

    /// <summary>pong (wire digit <c>3</c>) — heartbeat reply.</summary>
    Pong = 3,

    /// <summary>message (wire digit <c>4</c>) — application payload; also the type of every binary frame.</summary>
    Message = 4,

    /// <summary>upgrade (wire digit <c>5</c>) — transport upgrade completion.</summary>
    Upgrade = 5,

    /// <summary>noop (wire digit <c>6</c>) — no operation, used to flush polling requests.</summary>
    Noop = 6,
}
