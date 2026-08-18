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
        var map = new Dictionary<string, object?>
        {
            ["rooms"] = Rooms,
            ["except"] = Except
        };
        if (Flags is not null)
            map["flags"] = Flags;
        return map;
    }

    public static RawOpts FromValue(Dictionary<string, object?> map) => new(
        map.TryGetValue("rooms", out var r) ? MsgPackValue.AsStringArray(r) : Array.Empty<string>(),
        map.TryGetValue("except", out var e) ? MsgPackValue.AsStringArray(e) : Array.Empty<string>(),
        map.TryGetValue("flags", out var f) && f is Dictionary<string, object?> fd ? fd : null);
}
