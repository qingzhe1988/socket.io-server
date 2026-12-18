// Redis classic adapter 响应信封（RequestType 0/1/5/6/8/9 以及 legacy {requestId}）— 严格编解码
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>Redis classic adapter 响应信封，覆盖 sockets/allRooms/fetchSockets/serverSideEmit/clientCount/broadcast ack。</summary>
public sealed record RedisResponseEnvelope
{
    public RedisRequestType? Type { get; init; }

    public required string RequestId { get; init; }

    public string[]? SocketIds { get; init; }

    public string[]? Rooms { get; init; }

    public RedisFetchSocket[]? Sockets { get; init; }

    public object? Data { get; init; }

    public int? ClientCount { get; init; }

    public object? Packet { get; init; }

    public static RedisResponseEnvelope SocketsResult(string requestId, IEnumerable<string> socketIds) => new()
    {
        Type = RedisRequestType.Sockets,
        RequestId = requestId,
        SocketIds = socketIds.ToArray(),
    };

    public static RedisResponseEnvelope AllRooms(string requestId, IEnumerable<string> rooms) => new()
    {
        Type = RedisRequestType.AllRooms,
        RequestId = requestId,
        Rooms = rooms.ToArray(),
    };

    public static RedisResponseEnvelope LegacyAck(string requestId) => new()
    {
        Type = null,
        RequestId = requestId,
    };

    public static RedisResponseEnvelope FetchSockets(string requestId, IEnumerable<RedisFetchSocket> sockets) => new()
    {
        Type = RedisRequestType.RemoteFetch,
        RequestId = requestId,
        Sockets = sockets.ToArray(),
    };

    public static RedisResponseEnvelope ServerSideEmitAck(string requestId, object? data) => new()
    {
        Type = RedisRequestType.ServerSideEmit,
        RequestId = requestId,
        Data = data,
    };

    public static RedisResponseEnvelope BroadcastClientCount(string requestId, int clientCount) => new()
    {
        Type = RedisRequestType.BroadcastClientCount,
        RequestId = requestId,
        ClientCount = clientCount,
    };

    public static RedisResponseEnvelope BroadcastAck(string requestId, object? packet) => new()
    {
        Type = RedisRequestType.BroadcastAck,
        RequestId = requestId,
        Packet = packet,
    };

    public static RedisResponseEnvelope FromBroadcastAck(BroadcastAck ack)
    {
        ArgumentNullException.ThrowIfNull(ack);
        return BroadcastAck(ack.RequestId, ack.Packet);
    }

    public Dictionary<string, object?> ToValue()
    {
        if (string.IsNullOrEmpty(RequestId))
            throw new InvalidOperationException("RedisResponseEnvelope.RequestId 不能为空");

        if (Type is null)
        {
            if (SocketIds is not null || Rooms is not null || Sockets is not null || Data is not null || ClientCount is not null || Packet is not null)
                throw new InvalidOperationException("Legacy RedisResponseEnvelope 仅支持 RequestId");
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["requestId"] = RequestId
            };
        }

        var map = new Dictionary<string, object?>(StringComparer.Ordinal);
        switch (Type.Value)
        {
            case RedisRequestType.Sockets:
                ValidateShape(
                    SocketIds is not null && Rooms is null && Sockets is null && Data is null && ClientCount is null && Packet is null,
                    "RedisResponseEnvelope(Sockets) 需要 SocketIds 且不能混用其他字段");
                map["requestId"] = RequestId;
                map["sockets"] = SocketIds!;
                break;

            case RedisRequestType.AllRooms:
                ValidateShape(
                    Rooms is not null && SocketIds is null && Sockets is null && Data is null && ClientCount is null && Packet is null,
                    "RedisResponseEnvelope(AllRooms) 需要 Rooms 且不能混用其他字段");
                map["requestId"] = RequestId;
                map["rooms"] = Rooms!;
                break;

            case RedisRequestType.RemoteFetch:
                ValidateShape(
                    Sockets is not null && SocketIds is null && Rooms is null && Data is null && ClientCount is null && Packet is null,
                    "RedisResponseEnvelope(RemoteFetch) 需要 Sockets 且不能混用其他字段");
                var socketValues = new object?[Sockets!.Length];
                for (var i = 0; i < Sockets.Length; i++)
                {
                    socketValues[i] = (Sockets[i] ?? throw new InvalidOperationException($"RedisResponseEnvelope.Sockets[{i}] 不能为 null")).ToValue();
                }
                map["requestId"] = RequestId;
                map["sockets"] = socketValues;
                break;

            case RedisRequestType.ServerSideEmit:
                ValidateShape(
                    SocketIds is null && Rooms is null && Sockets is null && ClientCount is null && Packet is null,
                    "RedisResponseEnvelope(ServerSideEmit) 不能混用其他字段");
                map["type"] = (int)RedisRequestType.ServerSideEmit;
                map["requestId"] = RequestId;
                map["data"] = Data;
                break;

            case RedisRequestType.BroadcastClientCount:
                ValidateShape(
                    ClientCount is not null && ClientCount.Value >= 0 && SocketIds is null && Rooms is null && Sockets is null && Data is null && Packet is null,
                    "RedisResponseEnvelope(BroadcastClientCount) 需要非负 ClientCount 且不能混用其他字段");
                map["type"] = (int)RedisRequestType.BroadcastClientCount;
                map["requestId"] = RequestId;
                map["clientCount"] = ClientCount!.Value;
                break;

            case RedisRequestType.BroadcastAck:
                ValidateShape(
                    SocketIds is null && Rooms is null && Sockets is null && Data is null && ClientCount is null,
                    "RedisResponseEnvelope(BroadcastAck) 不能混用其他字段");
                map["type"] = (int)RedisRequestType.BroadcastAck;
                map["requestId"] = RequestId;
                map["packet"] = Packet;
                break;

            default:
                throw new InvalidOperationException($"RedisRequestType.{Type.Value} 不是支持的响应类型");
        }

        return map;
    }

    public string ToJsonString() => RedisWireCodec.EncodeJsonText(ToValue());

    public byte[] EncodeJson() => RedisWireCodec.EncodeJson(ToValue());

    public byte[] EncodeMsgPack() => RedisWireCodec.EncodeMsgPack(ToValue());

    public static RedisResponseEnvelope DecodeJson(ReadOnlySpan<byte> data) =>
        FromValue(RedisWireCodec.DecodeJsonObject(data, "RedisResponse"));

    public static RedisResponseEnvelope DecodeJson(string json) =>
        FromValue(RedisWireCodec.DecodeJsonObject(json, "RedisResponse"));

    public static RedisResponseEnvelope DecodeMsgPack(ReadOnlySpan<byte> data) =>
        FromValue(MsgPack.Decode(data));

    public static RedisResponseEnvelope DecodeWire(ReadOnlySpan<byte> data) =>
        FromValue(RedisWireCodec.DecodeWireObject(data, "RedisResponse"));

    public static RedisResponseEnvelope FromValue(object? value)
    {
        var map = MsgPackValue.RequireMap(value, "RedisResponse");
        var requestId = MsgPackValue.RequireString(
            MsgPackValue.RequireField(map, "requestId", "RedisResponse"),
            "RedisResponse.requestId");

        if (!map.TryGetValue("type", out var typeValue))
        {
            var hasSockets = map.TryGetValue("sockets", out var socketsValue);
            var hasRooms = map.TryGetValue("rooms", out var roomsValue);
            if (hasSockets && hasRooms)
                throw new FormatException("RedisResponse 不能同时包含 sockets 与 rooms");

            if (hasSockets)
            {
                var items = MsgPackValue.RequireArray(socketsValue, "RedisResponse.sockets");
                if (items.Length == 0)
                {
                    return new RedisResponseEnvelope
                    {
                        Type = RedisRequestType.Sockets,
                        RequestId = requestId,
                        SocketIds = Array.Empty<string>(),
                    };
                }

                if (items[0] is string)
                {
                    return new RedisResponseEnvelope
                    {
                        Type = RedisRequestType.Sockets,
                        RequestId = requestId,
                        SocketIds = MsgPackValue.RequireStringArray(items, "RedisResponse.sockets"),
                    };
                }

                var sockets = new RedisFetchSocket[items.Length];
                for (var i = 0; i < items.Length; i++)
                {
                    sockets[i] = RedisFetchSocket.FromValue(
                        MsgPackValue.RequireMap(items[i], $"RedisResponse.sockets[{i}]"));
                }
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.RemoteFetch,
                    RequestId = requestId,
                    Sockets = sockets,
                };
            }

            if (hasRooms)
            {
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.AllRooms,
                    RequestId = requestId,
                    Rooms = MsgPackValue.RequireStringArray(roomsValue, "RedisResponse.rooms"),
                };
            }

            return new RedisResponseEnvelope
            {
                Type = null,
                RequestId = requestId,
            };
        }

        var rawType = MsgPackValue.RequireInt(typeValue, "RedisResponse.type");
        switch ((RedisRequestType)rawType)
        {
            case RedisRequestType.Sockets:
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.Sockets,
                    RequestId = requestId,
                    SocketIds = MsgPackValue.RequireStringArray(
                        MsgPackValue.RequireField(map, "sockets", "RedisResponse"),
                        "RedisResponse.sockets"),
                };

            case RedisRequestType.AllRooms:
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.AllRooms,
                    RequestId = requestId,
                    Rooms = MsgPackValue.RequireStringArray(
                        MsgPackValue.RequireField(map, "rooms", "RedisResponse"),
                        "RedisResponse.rooms"),
                };

            case RedisRequestType.RemoteFetch:
            {
                var socketItems = MsgPackValue.RequireArray(
                    MsgPackValue.RequireField(map, "sockets", "RedisResponse"),
                    "RedisResponse.sockets");
                var sockets = new RedisFetchSocket[socketItems.Length];
                for (var i = 0; i < socketItems.Length; i++)
                {
                    sockets[i] = RedisFetchSocket.FromValue(
                        MsgPackValue.RequireMap(socketItems[i], $"RedisResponse.sockets[{i}]"));
                }
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.RemoteFetch,
                    RequestId = requestId,
                    Sockets = sockets,
                };
            }

            case RedisRequestType.ServerSideEmit:
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.ServerSideEmit,
                    RequestId = requestId,
                    Data = map.TryGetValue("data", out var data) ? data : null,
                };

            case RedisRequestType.BroadcastClientCount:
            {
                var clientCount = MsgPackValue.RequireInt(
                    MsgPackValue.RequireField(map, "clientCount", "RedisResponse"),
                    "RedisResponse.clientCount");
                if (clientCount < 0)
                    throw new FormatException("RedisResponse.clientCount 不能为负数");
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.BroadcastClientCount,
                    RequestId = requestId,
                    ClientCount = clientCount,
                };
            }

            case RedisRequestType.BroadcastAck:
                return new RedisResponseEnvelope
                {
                    Type = RedisRequestType.BroadcastAck,
                    RequestId = requestId,
                    Packet = map.TryGetValue("packet", out var packet) ? packet : null,
                };

            default:
                throw new FormatException($"RedisResponse.type {rawType} 不是支持的响应类型");
        }
    }

    private static void ValidateShape(bool condition, string message)
    {
        if (!condition)
            throw new InvalidOperationException(message);
    }
}
