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
        if (Data is null)
            throw new InvalidOperationException("BroadcastPacket.Data 不能为 null");
        if (Nsp is null)
            throw new InvalidOperationException("BroadcastPacket.Nsp 不能为 null");

        var map = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["type"] = Type,
            ["data"] = Data,
            ["nsp"] = Nsp
        };
        if (Id.HasValue)
            map["id"] = Id.Value;
        return map;
    }

    public static BroadcastPacket FromValue(Dictionary<string, object?> map)
    {
        ArgumentNullException.ThrowIfNull(map);

        var type = MsgPackValue.RequireInt(
            MsgPackValue.RequireField(map, "type", "packet"),
            "packet.type");
        var data = MsgPackValue.RequireArray(
            MsgPackValue.RequireField(map, "data", "packet"),
            "packet.data");
        var nsp = map.TryGetValue("nsp", out var nspValue) && nspValue is not null
            ? MsgPackValue.RequireString(nspValue, "packet.nsp")
            : "/";
        int? id = null;
        if (map.TryGetValue("id", out var idValue) && idValue is not null)
            id = MsgPackValue.RequireInt(idValue, "packet.id");

        return new BroadcastPacket(type, data, nsp, id);
    }
}
