// Redis classic adapter 请求信封（RequestType 0–7）— 严格 JSON/msgpack 编解码与字段顺序对齐 Node fixture
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>Redis classic adapter 请求信封（RequestType 0–7，含 JSON 与 msgpack 形状）。</summary>
public sealed record RedisRequestEnvelope
{
    public required string Uid { get; init; }

    public required RedisRequestType Type { get; init; }

    public string? RequestId { get; init; }

    public string[]? Rooms { get; init; }

    public RawOpts? Opts { get; init; }

    public string? Sid { get; init; }

    public string? Room { get; init; }

    public bool? Close { get; init; }

    public object?[]? Data { get; init; }

    public BroadcastPacket? Packet { get; init; }

    public static RedisRequestEnvelope Sockets(string uid, string requestId, IEnumerable<string> rooms) => new()
    {
        Uid = uid,
        Type = RedisRequestType.Sockets,
        RequestId = requestId,
        Rooms = rooms.ToArray(),
    };

    public static RedisRequestEnvelope AllRooms(string uid, string requestId) => new()
    {
        Uid = uid,
        Type = RedisRequestType.AllRooms,
        RequestId = requestId,
    };

    public static RedisRequestEnvelope RemoteJoinLegacy(string uid, string requestId, string sid, string room) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteJoin,
        RequestId = requestId,
        Sid = sid,
        Room = room,
    };

    public static RedisRequestEnvelope RemoteJoinModern(string uid, RawOpts opts, IEnumerable<string> rooms) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteJoin,
        Opts = opts,
        Rooms = rooms.ToArray(),
    };

    public static RedisRequestEnvelope RemoteLeaveLegacy(string uid, string requestId, string sid, string room) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteLeave,
        RequestId = requestId,
        Sid = sid,
        Room = room,
    };

    public static RedisRequestEnvelope RemoteLeaveModern(string uid, RawOpts opts, IEnumerable<string> rooms) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteLeave,
        Opts = opts,
        Rooms = rooms.ToArray(),
    };

    public static RedisRequestEnvelope RemoteDisconnectLegacy(string uid, string requestId, string sid, bool close) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteDisconnect,
        RequestId = requestId,
        Sid = sid,
        Close = close,
    };

    public static RedisRequestEnvelope RemoteDisconnectModern(string uid, RawOpts opts, bool close) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteDisconnect,
        Opts = opts,
        Close = close,
    };

    public static RedisRequestEnvelope RemoteFetch(string uid, string requestId, RawOpts opts) => new()
    {
        Uid = uid,
        Type = RedisRequestType.RemoteFetch,
        RequestId = requestId,
        Opts = opts,
    };

    public static RedisRequestEnvelope ServerSideEmit(string uid, object?[] data, string? requestId = null) => new()
    {
        Uid = uid,
        Type = RedisRequestType.ServerSideEmit,
        RequestId = requestId,
        Data = data,
    };

    public static RedisRequestEnvelope Broadcast(string uid, string requestId, BroadcastPacket packet, RawOpts opts) => new()
    {
        Uid = uid,
        Type = RedisRequestType.Broadcast,
        RequestId = requestId,
        Packet = packet,
        Opts = opts,
    };

    public static RedisRequestEnvelope FromBroadcastRequest(BroadcastRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        return Broadcast(request.Uid, request.RequestId, request.Packet, request.Opts);
    }

    public Dictionary<string, object?> ToValue()
    {
        if (string.IsNullOrEmpty(Uid))
            throw new InvalidOperationException("RedisRequestEnvelope.Uid 不能为空");

        var map = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["uid"] = Uid
        };

        switch (Type)
        {
            case RedisRequestType.Sockets:
                EnsureValid(
                    RequestId is not null && Rooms is not null && Opts is null && Sid is null && Room is null && Close is null && Data is null && Packet is null,
                    "Sockets 需要 RequestId/Rooms 且不能混用其他字段");
                map["requestId"] = RequestId!;
                map["type"] = (int)Type;
                map["rooms"] = Rooms!;
                break;

            case RedisRequestType.AllRooms:
                EnsureValid(
                    RequestId is not null && Rooms is null && Opts is null && Sid is null && Room is null && Close is null && Data is null && Packet is null,
                    "AllRooms 仅支持 RequestId");
                map["requestId"] = RequestId!;
                map["type"] = (int)Type;
                break;

            case RedisRequestType.RemoteJoin:
            case RedisRequestType.RemoteLeave:
                if (Opts is not null)
                {
                    EnsureValid(
                        Rooms is not null && RequestId is null && Sid is null && Room is null && Close is null && Data is null && Packet is null,
                        $"{Type} modern 仅支持 Opts/Rooms");
                    map["type"] = (int)Type;
                    map["opts"] = Opts.ToValue();
                    map["rooms"] = Rooms!;
                }
                else
                {
                    EnsureValid(
                        RequestId is not null && Sid is not null && Room is not null && Rooms is null && Close is null && Data is null && Packet is null,
                        $"{Type} legacy 需要 RequestId/Sid/Room 且不能混用其他字段");
                    map["requestId"] = RequestId!;
                    map["type"] = (int)Type;
                    map["sid"] = Sid!;
                    map["room"] = Room!;
                }
                break;

            case RedisRequestType.RemoteDisconnect:
                if (Opts is not null)
                {
                    EnsureValid(
                        Close is not null && Rooms is null && RequestId is null && Sid is null && Room is null && Data is null && Packet is null,
                        "RemoteDisconnect modern 仅支持 Opts/Close");
                    map["type"] = (int)Type;
                    map["opts"] = Opts.ToValue();
                    map["close"] = Close!.Value;
                }
                else
                {
                    EnsureValid(
                        RequestId is not null && Sid is not null && Close is not null && Rooms is null && Room is null && Data is null && Packet is null,
                        "RemoteDisconnect legacy 需要 RequestId/Sid/Close");
                    map["requestId"] = RequestId!;
                    map["type"] = (int)Type;
                    map["sid"] = Sid!;
                    map["close"] = Close!.Value;
                }
                break;

            case RedisRequestType.RemoteFetch:
                EnsureValid(
                    RequestId is not null && Opts is not null && Rooms is null && Sid is null && Room is null && Close is null && Data is null && Packet is null,
                    "RemoteFetch 需要 RequestId/Opts");
                map["requestId"] = RequestId!;
                map["type"] = (int)Type;
                map["opts"] = Opts!.ToValue();
                break;

            case RedisRequestType.ServerSideEmit:
                EnsureValid(
                    Data is not null && Rooms is null && Opts is null && Sid is null && Room is null && Close is null && Packet is null,
                    "ServerSideEmit 仅支持 RequestId(可选)/Data");
                if (RequestId is not null)
                    map["requestId"] = RequestId;
                map["type"] = (int)Type;
                map["data"] = Data!;
                break;

            case RedisRequestType.Broadcast:
                EnsureValid(
                    RequestId is not null && Packet is not null && Opts is not null && Rooms is null && Sid is null && Room is null && Close is null && Data is null,
                    "Broadcast 需要 RequestId/Packet/Opts");
                map["requestId"] = RequestId!;
                map["type"] = (int)Type;
                map["packet"] = Packet!.ToValue();
                map["opts"] = Opts!.ToValue();
                break;

            case RedisRequestType.BroadcastClientCount:
            case RedisRequestType.BroadcastAck:
                throw new InvalidOperationException($"RedisRequestType.{Type} 是响应类型，不能编码为请求");
            default:
                throw new InvalidOperationException($"不支持的 RedisRequestType: {Type}");
        }

        return map;
    }

    public string ToJsonString() => RedisWireCodec.EncodeJsonText(ToValue());

    public byte[] EncodeJson() => RedisWireCodec.EncodeJson(ToValue());

    public byte[] EncodeMsgPack() => RedisWireCodec.EncodeMsgPack(ToValue());

    public static RedisRequestEnvelope DecodeJson(ReadOnlySpan<byte> data) =>
        FromValue(RedisWireCodec.DecodeJsonObject(data, "RedisRequest"));

    public static RedisRequestEnvelope DecodeJson(string json) =>
        FromValue(RedisWireCodec.DecodeJsonObject(json, "RedisRequest"));

    public static RedisRequestEnvelope DecodeMsgPack(ReadOnlySpan<byte> data) =>
        FromValue(MsgPack.Decode(data));

    public static RedisRequestEnvelope DecodeWire(ReadOnlySpan<byte> data) =>
        FromValue(RedisWireCodec.DecodeWireObject(data, "RedisRequest"));

    public static RedisRequestEnvelope FromValue(object? value)
    {
        var map = MsgPackValue.RequireMap(value, "RedisRequest");
        var uid = MsgPackValue.RequireString(
            MsgPackValue.RequireField(map, "uid", "RedisRequest"),
            "RedisRequest.uid");
        var rawType = MsgPackValue.RequireInt(
            MsgPackValue.RequireField(map, "type", "RedisRequest"),
            "RedisRequest.type");

        switch ((RedisRequestType)rawType)
        {
            case RedisRequestType.Sockets:
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = RedisRequestType.Sockets,
                    RequestId = RequireStringField(map, "requestId", "RedisRequest"),
                    Rooms = RequireStringArrayField(map, "rooms", "RedisRequest"),
                };

            case RedisRequestType.AllRooms:
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = RedisRequestType.AllRooms,
                    RequestId = RequireStringField(map, "requestId", "RedisRequest"),
                };

            case RedisRequestType.RemoteJoin:
            case RedisRequestType.RemoteLeave:
                if (map.TryGetValue("opts", out var joinOpts))
                {
                    return new RedisRequestEnvelope
                    {
                        Uid = uid,
                        Type = (RedisRequestType)rawType,
                        Opts = RawOpts.FromValue(MsgPackValue.RequireMap(joinOpts, "RedisRequest.opts")),
                        Rooms = RequireStringArrayField(map, "rooms", "RedisRequest"),
                    };
                }
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = (RedisRequestType)rawType,
                    RequestId = RequireStringField(map, "requestId", "RedisRequest"),
                    Sid = RequireStringField(map, "sid", "RedisRequest"),
                    Room = RequireStringField(map, "room", "RedisRequest"),
                };

            case RedisRequestType.RemoteDisconnect:
                if (map.TryGetValue("opts", out var disconnectOpts))
                {
                    return new RedisRequestEnvelope
                    {
                        Uid = uid,
                        Type = RedisRequestType.RemoteDisconnect,
                        Opts = RawOpts.FromValue(MsgPackValue.RequireMap(disconnectOpts, "RedisRequest.opts")),
                        Close = RequireBoolField(map, "close", "RedisRequest"),
                    };
                }
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = RedisRequestType.RemoteDisconnect,
                    RequestId = RequireStringField(map, "requestId", "RedisRequest"),
                    Sid = RequireStringField(map, "sid", "RedisRequest"),
                    Close = RequireBoolField(map, "close", "RedisRequest"),
                };

            case RedisRequestType.RemoteFetch:
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = RedisRequestType.RemoteFetch,
                    RequestId = RequireStringField(map, "requestId", "RedisRequest"),
                    Opts = RawOpts.FromValue(MsgPackValue.RequireMap(
                        MsgPackValue.RequireField(map, "opts", "RedisRequest"),
                        "RedisRequest.opts")),
                };

            case RedisRequestType.ServerSideEmit:
                string? requestId = null;
                if (map.TryGetValue("requestId", out var requestIdValue))
                    requestId = MsgPackValue.RequireString(requestIdValue, "RedisRequest.requestId");
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = RedisRequestType.ServerSideEmit,
                    RequestId = requestId,
                    Data = MsgPackValue.RequireArray(
                        MsgPackValue.RequireField(map, "data", "RedisRequest"),
                        "RedisRequest.data"),
                };

            case RedisRequestType.Broadcast:
                return new RedisRequestEnvelope
                {
                    Uid = uid,
                    Type = RedisRequestType.Broadcast,
                    RequestId = RequireStringField(map, "requestId", "RedisRequest"),
                    Packet = BroadcastPacket.FromValue(MsgPackValue.RequireMap(
                        MsgPackValue.RequireField(map, "packet", "RedisRequest"),
                        "RedisRequest.packet")),
                    Opts = RawOpts.FromValue(MsgPackValue.RequireMap(
                        MsgPackValue.RequireField(map, "opts", "RedisRequest"),
                        "RedisRequest.opts")),
                };

            case RedisRequestType.BroadcastClientCount:
            case RedisRequestType.BroadcastAck:
                throw new FormatException($"RedisRequest.type {rawType} 是响应类型，不是请求类型");

            default:
                throw new FormatException($"未知 RedisRequest.type: {rawType}");
        }
    }

    private static void EnsureValid(bool condition, string message)
    {
        if (!condition)
            throw new InvalidOperationException($"RedisRequestEnvelope: {message}");
    }

    private static string RequireStringField(Dictionary<string, object?> map, string key, string context) =>
        MsgPackValue.RequireString(MsgPackValue.RequireField(map, key, context), $"{context}.{key}");

    private static string[] RequireStringArrayField(Dictionary<string, object?> map, string key, string context) =>
        MsgPackValue.RequireStringArray(MsgPackValue.RequireField(map, key, context), $"{context}.{key}");

    private static bool RequireBoolField(Dictionary<string, object?> map, string key, string context) =>
        MsgPackValue.RequireBool(MsgPackValue.RequireField(map, key, context), $"{context}.{key}");
}
