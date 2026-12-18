// msg 广播 / type7 BROADCAST 的 rawOpts 结构 — notepack map {rooms, except, flags}
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>广播选项：目标房间、排除列表与标志位（对应 redis-adapter 的 rawOpts map）。</summary>
/// <param name="Rooms">目标房间列表</param>
/// <param name="Except">排除的 socket/房间列表</param>
/// <param name="Flags">标志位（volatile/compress/local 等）；null 时按 notepack 语义跳过 flags 键</param>
public sealed record RawOpts(string[] Rooms, string[] Except, Dictionary<string, object?>? Flags)
{
    public Dictionary<string, object?> ToValue()
    {
        if (Rooms is null)
            throw new InvalidOperationException("RawOpts.Rooms 不能为 null");
        if (Except is null)
            throw new InvalidOperationException("RawOpts.Except 不能为 null");

        var map = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["rooms"] = Rooms,
            ["except"] = Except
        };
        if (Flags is not null)
            map["flags"] = Flags;
        return map;
    }

    public byte[] EncodeMsgPack() => MsgPack.Encode(ToValue());

    public byte[] EncodeJson() => RedisWireCodec.EncodeJson(ToValue());

    public static RawOpts DecodeMsgPack(ReadOnlySpan<byte> data) =>
        FromValue(MsgPackValue.RequireMap(MsgPack.Decode(data), "rawOpts"));

    public static RawOpts DecodeJson(ReadOnlySpan<byte> data) =>
        FromValue(RedisWireCodec.DecodeJsonObject(data, "rawOpts"));

    public static RawOpts DecodeJson(string json) =>
        FromValue(RedisWireCodec.DecodeJsonObject(json, "rawOpts"));

    public static RawOpts FromValue(Dictionary<string, object?> map)
    {
        ArgumentNullException.ThrowIfNull(map);
        return new RawOpts(
            MsgPackValue.RequireStringArray(MsgPackValue.RequireField(map, "rooms", "rawOpts"), "rawOpts.rooms"),
            MsgPackValue.RequireStringArray(MsgPackValue.RequireField(map, "except", "rawOpts"), "rawOpts.except"),
            map.TryGetValue("flags", out var flags) && flags is not null
                ? MsgPackValue.RequireObjectMap(flags, "rawOpts.flags")
                : null);
    }
}
