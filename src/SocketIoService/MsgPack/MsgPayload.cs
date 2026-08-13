// msg 频道 room 广播载荷 — notepack 数组 [uid, packet, rawOpts]
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>msg 频道 room 广播载荷（<c>server.to(...).emit(...)</c> 跨节点转发）。</summary>
/// <param name="Uid">发送节点 uid（6 字符）</param>
/// <param name="Packet">socket.io 数据包</param>
/// <param name="Opts">广播选项</param>
public sealed record MsgPayload(string Uid, BroadcastPacket Packet, RawOpts Opts)
{
    public byte[] Encode() => MsgPack.Encode(ToValue());

    public object?[] ToValue() => new object?[] { Uid, Packet.ToValue(), Opts.ToValue() };

    public static MsgPayload Decode(ReadOnlySpan<byte> data) => FromValue(MsgPack.Decode(data));

    public static MsgPayload FromValue(object? value)
    {
        if (value is not object?[] arr || arr.Length < 3)
            throw new FormatException("MsgPayload 需为三元数组 [uid, packet, opts]");
        return new MsgPayload(
            MsgPackValue.AsString(arr[0]) ?? string.Empty,
            arr[1] is Dictionary<string, object?> pm
                ? BroadcastPacket.FromValue(pm)
                : throw new FormatException("MsgPayload.packet 需为 map"),
            arr[2] is Dictionary<string, object?> om
                ? RawOpts.FromValue(om)
                : throw new FormatException("MsgPayload.opts 需为 map"));
    }
}
