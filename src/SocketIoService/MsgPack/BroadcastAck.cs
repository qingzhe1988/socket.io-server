// type9 BROADCAST_ACK 跨节点响应 — notepack map {type, requestId, packet}
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>type9 BROADCAST_ACK 跨节点响应（emit ack 值回传）。
/// 注：Type 用 int（固定 9），因 notepack 线路实际为整数 0x09（§6.2 中的 string 为规格笔误）。</summary>
/// <param name="Type">固定为 9（BROADCAST_ACK）</param>
/// <param name="RequestId">请求 id</param>
/// <param name="Packet">ack 返回值（任意 msgpack 值）</param>
public sealed record BroadcastAck(int Type, string RequestId, object? Packet)
{
    public byte[] Encode() => MsgPack.Encode(ToValue());

    public Dictionary<string, object?> ToValue() => new()
    {
        ["type"] = Type,
        ["requestId"] = RequestId,
        ["packet"] = Packet
    };

    public static BroadcastAck Decode(ReadOnlySpan<byte> data) => FromValue(MsgPack.Decode(data));

    public static BroadcastAck FromValue(object? value)
    {
        if (value is not Dictionary<string, object?> map)
            throw new FormatException("BroadcastAck 需为 map");
        return new BroadcastAck(
            map.TryGetValue("type", out var t) ? MsgPackValue.AsInt(t, 9) : 9,
            map.TryGetValue("requestId", out var r) ? MsgPackValue.AsString(r) ?? string.Empty : string.Empty,
            map.TryGetValue("packet", out var p) ? p : null);
    }
}
