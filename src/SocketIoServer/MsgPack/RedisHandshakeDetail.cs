// fetchSockets 远端握手 DTO — 顺序对齐 Node redis-adapter 响应：headers,time,address,xdomain,secure,issued,url,query,auth
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>Redis classic fetchSockets 响应中的 handshake 细节（已按 Node 行为剥离 sessionStore）。</summary>
public sealed record RedisHandshakeDetail(
    Dictionary<string, string> Headers,
    string? Time,
    string Address,
    bool Xdomain,
    bool Secure,
    long Issued,
    string Url,
    Dictionary<string, string> Query,
    Dictionary<string, object?> Auth)
{
    public Dictionary<string, object?> ToValue()
    {
        if (Headers is null)
            throw new InvalidOperationException("RedisHandshakeDetail.Headers 不能为 null");
        if (Address is null)
            throw new InvalidOperationException("RedisHandshakeDetail.Address 不能为 null");
        if (Url is null)
            throw new InvalidOperationException("RedisHandshakeDetail.Url 不能为 null");
        if (Query is null)
            throw new InvalidOperationException("RedisHandshakeDetail.Query 不能为 null");
        if (Auth is null)
            throw new InvalidOperationException("RedisHandshakeDetail.Auth 不能为 null");

        var map = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["headers"] = ToObjectMap(Headers)
        };
        if (Time is not null)
            map["time"] = Time;
        map["address"] = Address;
        map["xdomain"] = Xdomain;
        map["secure"] = Secure;
        map["issued"] = Issued;
        map["url"] = Url;
        map["query"] = ToObjectMap(Query);
        map["auth"] = Auth;
        return map;
    }

    public static RedisHandshakeDetail FromValue(Dictionary<string, object?> map)
    {
        ArgumentNullException.ThrowIfNull(map);

        string? time = null;
        if (map.TryGetValue("time", out var timeValue))
            time = MsgPackValue.RequireString(timeValue, "handshake.time");

        return new RedisHandshakeDetail(
            MsgPackValue.RequireStringDictionary(
                MsgPackValue.RequireField(map, "headers", "handshake"),
                "handshake.headers"),
            time,
            MsgPackValue.RequireString(
                MsgPackValue.RequireField(map, "address", "handshake"),
                "handshake.address"),
            MsgPackValue.RequireBool(
                MsgPackValue.RequireField(map, "xdomain", "handshake"),
                "handshake.xdomain"),
            MsgPackValue.RequireBool(
                MsgPackValue.RequireField(map, "secure", "handshake"),
                "handshake.secure"),
            MsgPackValue.RequireLong(
                MsgPackValue.RequireField(map, "issued", "handshake"),
                "handshake.issued"),
            MsgPackValue.RequireString(
                MsgPackValue.RequireField(map, "url", "handshake"),
                "handshake.url"),
            MsgPackValue.RequireStringDictionary(
                MsgPackValue.RequireField(map, "query", "handshake"),
                "handshake.query"),
            MsgPackValue.RequireObjectMap(
                MsgPackValue.RequireField(map, "auth", "handshake"),
                "handshake.auth"));
    }

    public static RedisHandshakeDetail FromHandshake(SocketIoHandshake handshake, string? time = null)
    {
        ArgumentNullException.ThrowIfNull(handshake);
        return new RedisHandshakeDetail(
            new Dictionary<string, string>(handshake.Headers, StringComparer.Ordinal),
            time,
            handshake.Address,
            handshake.Xdomain,
            handshake.Secure,
            handshake.Issued,
            handshake.Url,
            new Dictionary<string, string>(handshake.Query, StringComparer.Ordinal),
            ProtocolValue.FromJsonObject(handshake.Auth ?? new JsonObject()));
    }

    public SocketIoHandshake ToHandshake() => new()
    {
        Auth = ProtocolValue.ToJsonObject(Auth ?? new Dictionary<string, object?>()),
        Headers = new Dictionary<string, string>(Headers ?? new Dictionary<string, string>(), StringComparer.OrdinalIgnoreCase),
        Query = new Dictionary<string, string>(Query ?? new Dictionary<string, string>(), StringComparer.Ordinal),
        Address = Address ?? string.Empty,
        Issued = Issued,
        Url = Url ?? string.Empty,
        Secure = Secure,
        Xdomain = Xdomain,
    };

    private static Dictionary<string, object?> ToObjectMap(Dictionary<string, string> source)
    {
        var map = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var pair in source)
            map[pair.Key] = pair.Value;
        return map;
    }
}
