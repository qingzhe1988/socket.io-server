// type9 BROADCAST_ACK 跨节点响应 — notepack map {type, requestId, packet}
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>type9 BROADCAST_ACK 跨节点响应（emit ack 值回传）。
/// 注：Type 用 int（固定 9），因 notepack 线路实际为整数 0x09（§6.2 中的 string 为规格笔误）。</summary>
/// <param name="Type">固定为 9（BROADCAST_ACK）</param>
/// <param name="RequestId">请求 id</param>
/// <param name="Packet">ack 返回值（任意 msgpack 值）</param>
public sealed record BroadcastAck(int Type, string RequestId, object? Packet)
{
    public const int RequestTypeValue = 9;

    public byte[] Encode() => MsgPack.Encode(ToValue());

    public Dictionary<string, object?> ToValue()
    {
        if (Type != RequestTypeValue)
            throw new InvalidOperationException($"BroadcastAck.Type 必须为 {RequestTypeValue}，实际为 {Type}");
        if (RequestId is null)
            throw new InvalidOperationException("BroadcastAck.RequestId 不能为 null");

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["type"] = Type,
            ["requestId"] = RequestId,
            ["packet"] = Packet
        };
    }

    public static BroadcastAck Decode(ReadOnlySpan<byte> data) => FromValue(MsgPack.Decode(data));

    public static BroadcastAck FromValue(object? value)
    {
        var map = MsgPackValue.RequireMap(value, "BroadcastAck");
        var type = MsgPackValue.RequireInt(
            MsgPackValue.RequireField(map, "type", "BroadcastAck"),
            "BroadcastAck.type");
        if (type != RequestTypeValue)
            throw new FormatException($"BroadcastAck.type 必须为 {RequestTypeValue}，实际为 {type}");

        return new BroadcastAck(
            type,
            MsgPackValue.RequireString(MsgPackValue.RequireField(map, "requestId", "BroadcastAck"), "BroadcastAck.requestId"),
            map.TryGetValue("packet", out var packet) ? packet : null);
    }
}
