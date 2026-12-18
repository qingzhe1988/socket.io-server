// fetchSockets 远端 socket 细节 DTO — JSON 对象 {id, handshake, rooms, data}
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>type5 REMOTE_FETCH 响应中的单个远端 socket 描述。</summary>
public sealed record RedisFetchSocket(
    string Id,
    RedisHandshakeDetail Handshake,
    string[] Rooms,
    Dictionary<string, object?> Data)
{
    public Dictionary<string, object?> ToValue()
    {
        if (Id is null)
            throw new InvalidOperationException("RedisFetchSocket.Id 不能为 null");
        if (Handshake is null)
            throw new InvalidOperationException("RedisFetchSocket.Handshake 不能为 null");
        if (Rooms is null)
            throw new InvalidOperationException("RedisFetchSocket.Rooms 不能为 null");
        if (Data is null)
            throw new InvalidOperationException("RedisFetchSocket.Data 不能为 null");

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["id"] = Id,
            ["handshake"] = Handshake.ToValue(),
            ["rooms"] = Rooms,
            ["data"] = Data
        };
    }

    public static RedisFetchSocket FromValue(Dictionary<string, object?> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return new RedisFetchSocket(
            MsgPackValue.RequireString(
                MsgPackValue.RequireField(map, "id", "fetchSocket"),
                "fetchSocket.id"),
            RedisHandshakeDetail.FromValue(MsgPackValue.RequireMap(
                MsgPackValue.RequireField(map, "handshake", "fetchSocket"),
                "fetchSocket.handshake")),
            MsgPackValue.RequireStringArray(
                MsgPackValue.RequireField(map, "rooms", "fetchSocket"),
                "fetchSocket.rooms"),
            MsgPackValue.RequireObjectMap(
                MsgPackValue.RequireField(map, "data", "fetchSocket"),
                "fetchSocket.data"));
    }
}
