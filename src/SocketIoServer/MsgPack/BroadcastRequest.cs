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
    public const int RequestTypeValue = 7;

    public byte[] Encode() => MsgPack.Encode(ToValue());

    public Dictionary<string, object?> ToValue()
    {
        if (Uid is null)
            throw new InvalidOperationException("BroadcastRequest.Uid 不能为 null");
        if (RequestId is null)
            throw new InvalidOperationException("BroadcastRequest.RequestId 不能为 null");
        if (Type != RequestTypeValue)
            throw new InvalidOperationException($"BroadcastRequest.Type 必须为 {RequestTypeValue}，实际为 {Type}");
        if (Packet is null)
            throw new InvalidOperationException("BroadcastRequest.Packet 不能为 null");
        if (Opts is null)
            throw new InvalidOperationException("BroadcastRequest.Opts 不能为 null");

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["uid"] = Uid,
            ["requestId"] = RequestId,
            ["type"] = Type,
            ["packet"] = Packet.ToValue(),
            ["opts"] = Opts.ToValue()
        };
    }

    public static BroadcastRequest Decode(ReadOnlySpan<byte> data) => FromValue(MsgPack.Decode(data));

    public static BroadcastRequest FromValue(object? value)
    {
        var map = MsgPackValue.RequireMap(value, "BroadcastRequest");
        var type = MsgPackValue.RequireInt(
            MsgPackValue.RequireField(map, "type", "BroadcastRequest"),
            "BroadcastRequest.type");
        if (type != RequestTypeValue)
            throw new FormatException($"BroadcastRequest.type 必须为 {RequestTypeValue}，实际为 {type}");

        return new BroadcastRequest(
            MsgPackValue.RequireString(MsgPackValue.RequireField(map, "uid", "BroadcastRequest"), "BroadcastRequest.uid"),
            MsgPackValue.RequireString(MsgPackValue.RequireField(map, "requestId", "BroadcastRequest"), "BroadcastRequest.requestId"),
            type,
            BroadcastPacket.FromValue(MsgPackValue.RequireMap(
                MsgPackValue.RequireField(map, "packet", "BroadcastRequest"),
                "BroadcastRequest.packet")),
            RawOpts.FromValue(MsgPackValue.RequireMap(
                MsgPackValue.RequireField(map, "opts", "BroadcastRequest"),
                "BroadcastRequest.opts")));
    }
}
