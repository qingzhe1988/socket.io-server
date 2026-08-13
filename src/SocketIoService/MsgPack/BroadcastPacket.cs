// 跨节点 socket.io 数据包结构 — notepack map {type, data, nsp, id?}
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>跨节点广播的 socket.io 数据包（区别于线路帧解析用的 SocketIoPacket）。</summary>
/// <param name="Type">数据包类型（EVENT=2 / BINARY_EVENT=5 等）</param>
/// <param name="Data">事件数据：[事件名, ...参数]</param>
/// <param name="Nsp">命名空间（默认 "/"）</param>
/// <param name="Id">ACK 标识（可选）</param>
public sealed record BroadcastPacket(int Type, object?[] Data, string Nsp, int? Id)
{
    public Dictionary<string, object?> ToValue()
    {
        var map = new Dictionary<string, object?>
        {
            ["type"] = Type,
            ["data"] = Data,
            ["nsp"] = Nsp
        };
        if (Id.HasValue)
            map["id"] = Id.Value;
        return map;
    }

    public static BroadcastPacket FromValue(Dictionary<string, object?> map) => new(
        map.TryGetValue("type", out var t) ? MsgPackValue.AsInt(t, 0) : 0,
        map.TryGetValue("data", out var d) ? MsgPackValue.AsObjectArray(d) : Array.Empty<object?>(),
        map.TryGetValue("nsp", out var n) ? MsgPackValue.AsString(n) ?? "/" : "/",
        map.TryGetValue("id", out var id) ? MsgPackValue.AsNullableInt(id) : null);
}
