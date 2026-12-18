// msg 频道 room 广播载荷 — notepack 数组 [uid, packet, rawOpts]
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>msg 频道 room 广播载荷（<c>server.to(...).emit(...)</c> 跨节点转发）。</summary>
/// <param name="Uid">发送节点 uid（6 字符）</param>
/// <param name="Packet">socket.io 数据包</param>
/// <param name="Opts">广播选项</param>
public sealed record MsgPayload(string Uid, BroadcastPacket Packet, RawOpts Opts)
{
    public byte[] Encode() => MsgPack.Encode(ToValue());

    public object?[] ToValue()
    {
        if (Uid is null)
            throw new InvalidOperationException("MsgPayload.Uid 不能为 null");
        if (Packet is null)
            throw new InvalidOperationException("MsgPayload.Packet 不能为 null");
        if (Opts is null)
            throw new InvalidOperationException("MsgPayload.Opts 不能为 null");
        return new object?[] { Uid, Packet.ToValue(), Opts.ToValue() };
    }

    public static MsgPayload Decode(ReadOnlySpan<byte> data) => FromValue(MsgPack.Decode(data));

    public static MsgPayload FromValue(object? value)
    {
        if (value is not object?[] arr || arr.Length != 3)
            throw new FormatException("MsgPayload 需为三元数组 [uid, packet, opts]");
        return new MsgPayload(
            MsgPackValue.RequireString(arr[0], "MsgPayload.uid"),
            BroadcastPacket.FromValue(MsgPackValue.RequireMap(arr[1], "MsgPayload.packet")),
            RawOpts.FromValue(MsgPackValue.RequireMap(arr[2], "MsgPayload.opts")));
    }
}
