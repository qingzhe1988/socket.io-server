// type7 BROADCAST 跨节点请求 — notepack map {uid, requestId, type, packet, opts}
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>type7 BROADCAST 跨节点请求（emit 带 ack）。</summary>
/// <param name="Uid">发送节点 uid</param>
/// <param name="RequestId">请求 id（6 字符）</param>
/// <param name="Type">固定为 7（BROADCAST）</param>
/// <param name="Packet">socket.io 数据包</param>
/// <param name="Opts">广播选项</param>
public sealed record BroadcastRequest(string Uid, string RequestId, int Type, BroadcastPacket Packet, RawOpts Opts)
{
    public byte[] Encode() => MsgPack.Encode(ToValue());

    public Dictionary<string, object?> ToValue() => new()
    {
        ["uid"] = Uid,
        ["requestId"] = RequestId,
        ["type"] = Type,
        ["packet"] = Packet.ToValue(),
        ["opts"] = Opts.ToValue()
    };

    public static BroadcastRequest Decode(ReadOnlySpan<byte> data) => FromValue(MsgPack.Decode(data));

    public static BroadcastRequest FromValue(object? value)
    {
        if (value is not Dictionary<string, object?> map)
            throw new FormatException("BroadcastRequest 需为 map");
        return new BroadcastRequest(
            map.TryGetValue("uid", out var u) ? MsgPackValue.AsString(u) ?? string.Empty : string.Empty,
            map.TryGetValue("requestId", out var r) ? MsgPackValue.AsString(r) ?? string.Empty : string.Empty,
            map.TryGetValue("type", out var t) ? MsgPackValue.AsInt(t, 7) : 7,
            map.TryGetValue("packet", out var p) && p is Dictionary<string, object?> pm
                ? BroadcastPacket.FromValue(pm)
                : throw new FormatException("BroadcastRequest.packet 需为 map"),
            map.TryGetValue("opts", out var o) && o is Dictionary<string, object?> om
                ? RawOpts.FromValue(om)
                : throw new FormatException("BroadcastRequest.opts 需为 map"));
    }
}
