// Redis classic adapter 跨节点消息类型 — 对应 Node @socket.io/redis-adapter RequestType
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>Redis classic adapter 请求/响应消息类型（数值与 Node RequestType 枚举一致，0–9）。</summary>
public enum RedisRequestType
{
    /// <summary>SOCKETS (0)</summary>
    Sockets = 0,
    /// <summary>ALL_ROOMS (1)</summary>
    AllRooms = 1,
    /// <summary>REMOTE_JOIN (2)</summary>
    RemoteJoin = 2,
    /// <summary>REMOTE_LEAVE (3)</summary>
    RemoteLeave = 3,
    /// <summary>REMOTE_DISCONNECT (4)</summary>
    RemoteDisconnect = 4,
    /// <summary>REMOTE_FETCH (5)</summary>
    RemoteFetch = 5,
    /// <summary>SERVER_SIDE_EMIT (6)</summary>
    ServerSideEmit = 6,
    /// <summary>BROADCAST (7)</summary>
    Broadcast = 7,
    /// <summary>BROADCAST_CLIENT_COUNT (8)</summary>
    BroadcastClientCount = 8,
    /// <summary>BROADCAST_ACK (9)</summary>
    BroadcastAck = 9,
}
