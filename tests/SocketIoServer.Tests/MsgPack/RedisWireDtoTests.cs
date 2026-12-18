using System.Text;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.MsgPack;
using MsgPackCodec = Queeny.Registry.Protocol.MsgPack.MsgPack;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.MsgPack;

[Trait("Category", "MsgPack")]
public sealed class RedisWireDtoTests
{
    [Fact]
    public void RequestTypeEnum_MatchesFixtureNumericValues()
    {
        var expected = new Dictionary<RedisRequestType, int>
        {
            [RedisRequestType.Sockets] = 0,
            [RedisRequestType.AllRooms] = 1,
            [RedisRequestType.RemoteJoin] = 2,
            [RedisRequestType.RemoteLeave] = 3,
            [RedisRequestType.RemoteDisconnect] = 4,
            [RedisRequestType.RemoteFetch] = 5,
            [RedisRequestType.ServerSideEmit] = 6,
            [RedisRequestType.Broadcast] = 7,
            [RedisRequestType.BroadcastClientCount] = 8,
            [RedisRequestType.BroadcastAck] = 9,
        };

        Assert.Equal(10, Enum.GetValues<RedisRequestType>().Length);
        foreach (var pair in expected)
        {
            Assert.Equal(pair.Value, (int)pair.Key);
        }

        var fixtureValues = MsgPackFixture.Root.GetProperty("envelopeIndex").GetProperty("requestTypeValues");
        foreach (var pair in expected)
        {
            var fixtureEntry = fixtureValues.GetProperty(pair.Value.ToString());
            Assert.Equal(pair.Key.ToString().Replace("_", string.Empty, StringComparison.Ordinal).ToUpperInvariant(),
                fixtureEntry.GetString()!.Replace("_", string.Empty, StringComparison.Ordinal));
        }
    }

    [Fact]
    public void RequestEnvelopeFixtures_MatchJsonAndMsgpackHexAndDecode()
    {
        var requestTypes = MsgPackFixture.Root.GetProperty("requestTypes");

        AssertRequestEntry(requestTypes.GetProperty("0").GetProperty("request"));
        AssertRequestEntry(requestTypes.GetProperty("1").GetProperty("request"));
        AssertRequestEntry(requestTypes.GetProperty("2").GetProperty("legacyRequest"));
        AssertRequestEntry(requestTypes.GetProperty("2").GetProperty("modernRequest"));
        AssertRequestEntry(requestTypes.GetProperty("3").GetProperty("legacyRequest"));
        AssertRequestEntry(requestTypes.GetProperty("3").GetProperty("modernRequest"));
        AssertRequestEntry(requestTypes.GetProperty("4").GetProperty("legacyRequest"));
        AssertRequestEntry(requestTypes.GetProperty("4").GetProperty("modernRequest"));
        AssertRequestEntry(requestTypes.GetProperty("5").GetProperty("request"));
        AssertRequestEntry(requestTypes.GetProperty("6").GetProperty("noAckRequest"));
        AssertRequestEntry(requestTypes.GetProperty("6").GetProperty("withAckRequest"));
        AssertRequestEntry(requestTypes.GetProperty("7").GetProperty("request"));
    }

    [Fact]
    public void RequestEnvelopeFactories_MatchFixtureHex()
    {
        var requestTypes = MsgPackFixture.Root.GetProperty("requestTypes");

        Assert.Equal(FixtureHex(requestTypes.GetProperty("0").GetProperty("request")),
            MsgPackFixture.Hex(RedisRequestEnvelope.Sockets("UID000", "REQ000", new[] { "roomA" }).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("1").GetProperty("request")),
            MsgPackFixture.Hex(RedisRequestEnvelope.AllRooms("UID000", "REQ000").EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("2").GetProperty("legacyRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteJoinLegacy("UID000", "REQ000", "sidPeer", "legacyRoom").EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("2").GetProperty("modernRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteJoinModern("UID000", new RawOpts(new[] { "roomA" }, Array.Empty<string>(), null), new[] { "roomB" }).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("3").GetProperty("legacyRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteLeaveLegacy("UID000", "REQ000", "sidPeer", "legacyRoom").EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("3").GetProperty("modernRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteLeaveModern("UID000", new RawOpts(new[] { "roomA" }, Array.Empty<string>(), null), new[] { "roomB" }).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("4").GetProperty("legacyRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteDisconnectLegacy("UID000", "REQ000", "sidPeer", false).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("4").GetProperty("modernRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteDisconnectModern("UID000", new RawOpts(new[] { "roomA" }, Array.Empty<string>(), null), true).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("5").GetProperty("request")),
            MsgPackFixture.Hex(RedisRequestEnvelope.RemoteFetch("UID000", "REQ000", new RawOpts(Array.Empty<string>(), Array.Empty<string>(), null)).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("6").GetProperty("noAckRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.ServerSideEmit("UID000", new object?[] { "hello", "world" }).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("6").GetProperty("withAckRequest")),
            MsgPackFixture.Hex(RedisRequestEnvelope.ServerSideEmit("UID000", new object?[] { "ping", "value" }, "REQ000").EncodeJson()));

        var broadcastRequest = new BroadcastRequest(
            "UID000",
            "REQ000",
            7,
            new BroadcastPacket(2, new object?[] { "ack-event", "arg" }, "/", null),
            new RawOpts(new[] { "roomA" }, Array.Empty<string>(), new Dictionary<string, object?> { ["timeout"] = 60 }));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("7").GetProperty("request")),
            MsgPackFixture.Hex(broadcastRequest.Encode()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("7").GetProperty("request")),
            MsgPackFixture.Hex(RedisRequestEnvelope.FromBroadcastRequest(broadcastRequest).EncodeMsgPack()));
    }

    [Fact]
    public void ResponseEnvelopeFixtures_MatchJsonAndMsgpackHexAndDecode()
    {
        var requestTypes = MsgPackFixture.Root.GetProperty("requestTypes");

        AssertResponseEntry(requestTypes.GetProperty("0").GetProperty("response"));
        AssertResponseEntry(requestTypes.GetProperty("1").GetProperty("response"));
        AssertResponseEntry(requestTypes.GetProperty("2").GetProperty("legacyResponse"));
        AssertResponseEntry(requestTypes.GetProperty("3").GetProperty("legacyResponse"));
        AssertResponseEntry(requestTypes.GetProperty("4").GetProperty("legacyResponse"));
        AssertResponseEntry(requestTypes.GetProperty("5").GetProperty("response"));
        AssertResponseEntry(requestTypes.GetProperty("6").GetProperty("ackResponse"));
        AssertResponseEntry(requestTypes.GetProperty("8").GetProperty("response"));
        AssertResponseEntry(requestTypes.GetProperty("9").GetProperty("response"));
    }

    [Fact]
    public void ResponseEnvelopeFactories_MatchFixtureHexAndFetchSocketDetail()
    {
        var requestTypes = MsgPackFixture.Root.GetProperty("requestTypes");

        Assert.Equal(FixtureHex(requestTypes.GetProperty("0").GetProperty("response")),
            MsgPackFixture.Hex(RedisResponseEnvelope.SocketsResult("REQ000", new[] { "sidPeer" }).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("1").GetProperty("response")),
            MsgPackFixture.Hex(RedisResponseEnvelope.AllRooms("REQ000", new[] { "sidPeer", "roomA" }).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("2").GetProperty("legacyResponse")),
            MsgPackFixture.Hex(RedisResponseEnvelope.LegacyAck("REQ000").EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("6").GetProperty("ackResponse")),
            MsgPackFixture.Hex(RedisResponseEnvelope.ServerSideEmitAck("REQ000", "pong").EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("8").GetProperty("response")),
            MsgPackFixture.Hex(RedisResponseEnvelope.BroadcastClientCount("REQ000", 1).EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("9").GetProperty("response")),
            MsgPackFixture.Hex(RedisResponseEnvelope.BroadcastAck("REQ000", "ack-value").EncodeMsgPack()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("9").GetProperty("response")),
            MsgPackFixture.Hex(new BroadcastAck(9, "REQ000", "ack-value").Encode()));

        var handshake = new RedisHandshakeDetail(
            new Dictionary<string, string> { ["host"] = "peer.example", ["origin"] = "https://client.example" },
            "Fri Dec 18 2026 00:00:00 GMT+0000 (Coordinated Universal Time)",
            "127.0.0.1",
            true,
            false,
            1790000000000L,
            "/socket.io/?EIO=4&transport=websocket",
            new Dictionary<string, string> { ["EIO"] = "4", ["transport"] = "websocket" },
            new Dictionary<string, object?> { ["token"] = "peer-token" });
        var socket = new RedisFetchSocket(
            "sidPeer",
            handshake,
            new[] { "sidPeer", "roomA" },
            new Dictionary<string, object?> { ["role"] = "peer", ["n"] = 2L });
        var fetchResponse = RedisResponseEnvelope.FetchSockets("REQ000", new[] { socket });

        Assert.Equal(FixtureHex(requestTypes.GetProperty("5").GetProperty("response")),
            MsgPackFixture.Hex(fetchResponse.EncodeJson()));
        Assert.Equal(FixtureHex(requestTypes.GetProperty("9").GetProperty("response")),
            MsgPackFixture.Hex(RedisResponseEnvelope.FromBroadcastAck(new BroadcastAck(9, "REQ000", "ack-value")).EncodeMsgPack()));

        var decoded = RedisResponseEnvelope.DecodeWire(MsgPackFixture.HexBytes(requestTypes.GetProperty("5").GetProperty("response")));
        Assert.Equal(RedisRequestType.RemoteFetch, decoded.Type);
        Assert.Equal("REQ000", decoded.RequestId);
        var decodedSocket = Assert.Single(decoded.Sockets!);
        Assert.Equal("sidPeer", decodedSocket.Id);
        Assert.Equal(new[] { "sidPeer", "roomA" }, decodedSocket.Rooms);
        Assert.Equal("Fri Dec 18 2026 00:00:00 GMT+0000 (Coordinated Universal Time)", decodedSocket.Handshake.Time);
        Assert.Equal("peer.example", decodedSocket.Handshake.Headers["host"]);
        Assert.Equal("https://client.example", decodedSocket.Handshake.Headers["origin"]);
        Assert.Equal("127.0.0.1", decodedSocket.Handshake.Address);
        Assert.True(decodedSocket.Handshake.Xdomain);
        Assert.False(decodedSocket.Handshake.Secure);
        Assert.Equal(1790000000000L, decodedSocket.Handshake.Issued);
        Assert.Equal("/socket.io/?EIO=4&transport=websocket", decodedSocket.Handshake.Url);
        Assert.Equal("4", decodedSocket.Handshake.Query["EIO"]);
        Assert.Equal("websocket", decodedSocket.Handshake.Query["transport"]);
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["token"] = "peer-token" },
            decodedSocket.Handshake.Auth));
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["role"] = "peer", ["n"] = 2L },
            decodedSocket.Data));
        Assert.False(decodedSocket.Handshake.ToValue().ContainsKey("sessionStore"));

        var roundTripHandshake = RedisHandshakeDetail.FromHandshake(
            decodedSocket.Handshake.ToHandshake(),
            decodedSocket.Handshake.Time);
        Assert.True(ProtocolValue.DeepEquals(decodedSocket.Handshake.ToValue(), roundTripHandshake.ToValue()));

        var handshakeWithSessionStore = new Dictionary<string, object?>
        {
            ["headers"] = new Dictionary<string, object?> { ["host"] = "peer.example" },
            ["address"] = "127.0.0.1",
            ["xdomain"] = true,
            ["secure"] = false,
            ["issued"] = 1L,
            ["url"] = "/socket.io/",
            ["query"] = new Dictionary<string, object?>(),
            ["auth"] = new Dictionary<string, object?>(),
            ["sessionStore"] = new Dictionary<string, object?> { ["secret"] = "must-be-stripped" },
        };
        var sanitized = RedisHandshakeDetail.FromValue(handshakeWithSessionStore);
        Assert.False(sanitized.ToValue().ContainsKey("sessionStore"));
        Assert.Equal(
            "{\"requestId\":\"REQ000\",\"sockets\":[]}",
            Encoding.UTF8.GetString(RedisResponseEnvelope.DecodeJson("{\"requestId\":\"REQ000\",\"sockets\":[]}").EncodeJson()));
        Assert.Equal(
            "{\"requestId\":\"REQ000\",\"rooms\":[]}",
            Encoding.UTF8.GetString(RedisResponseEnvelope.DecodeJson("{\"requestId\":\"REQ000\",\"rooms\":[]}").EncodeJson()));
    }

    [Fact]
    public void RawOptsHelpers_MatchFixtureBytesAndJsonShape()
    {
        var rawOpts = MsgPackFixture.Root.GetProperty("notepack").GetProperty("rawOpts");
        var withFlags = rawOpts.GetProperty("withFlags");
        var bytes = MsgPackFixture.HexBytes(withFlags);

        var decoded = RawOpts.DecodeMsgPack(bytes);
        Assert.Equal(new[] { "room1", "room2" }, decoded.Rooms);
        Assert.Equal(new[] { "sid2", "sid3" }, decoded.Except);
        Assert.NotNull(decoded.Flags);
        Assert.Equal(false, decoded.Flags!["compress"]);
        Assert.Equal(false, decoded.Flags!["local"]);
        Assert.Equal(1000L, decoded.Flags!["timeout"]);
        Assert.Equal(bytes, decoded.EncodeMsgPack());

        var jsonOpts = RawOpts.DecodeJson("{\"rooms\":[\"roomA\"],\"except\":[]}");
        Assert.Null(jsonOpts.Flags);
        Assert.Equal("{\"rooms\":[\"roomA\"],\"except\":[]}", Encoding.UTF8.GetString(jsonOpts.EncodeJson()));
        Assert.Equal("{\"rooms\":[\"roomA\"],\"except\":[],\"flags\":{}}",
            Encoding.UTF8.GetString(RawOpts.DecodeJson("{\"rooms\":[\"roomA\"],\"except\":[],\"flags\":{}}").EncodeJson()));
    }

    [Fact]
    public void WireCodec_DetectsJsonByFirstByteOnly()
    {
        var jsonBytes = Encoding.UTF8.GetBytes("{\"requestId\":\"REQ000\"}");
        Assert.True(RedisWireCodec.IsJsonPayload(jsonBytes));
        Assert.IsType<Dictionary<string, object?>>(RedisWireCodec.DecodeWire(jsonBytes));

        var msgpackBytes = MsgPackCodec.Encode(new Dictionary<string, object?> { ["requestId"] = "REQ000" });
        Assert.False(RedisWireCodec.IsJsonPayload(msgpackBytes));
        Assert.IsType<Dictionary<string, object?>>(RedisWireCodec.DecodeWire(msgpackBytes));

        Assert.Throws<FormatException>(() => RedisWireCodec.DecodeWire(Array.Empty<byte>()));
        Assert.Throws<FormatException>(() => RedisWireCodec.DecodeWire(Encoding.UTF8.GetBytes(" {\"requestId\":\"REQ000\"}")));
        Assert.Throws<FormatException>(() => RedisWireCodec.DecodeWire(Encoding.UTF8.GetBytes("{\"requestId\":")));
        Assert.Throws<FormatException>(() => RedisWireCodec.DecodeWire(Encoding.UTF8.GetBytes("{\"requestId\":\"REQ000\"}x")));
        Assert.Throws<FormatException>(() => RedisWireCodec.DecodeWire(Encoding.UTF8.GetBytes("{\"requestId\":\"REQ000\"}{}")));
    }

    [Fact]
    public void Decoders_RejectMalformedDtosAndBytesWithFormatExceptionWithoutPartialState()
    {
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"requestId\":\"R\",\"type\":99}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"requestId\":\"R\",\"type\":8}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"requestId\":\"R\",\"type\":1}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"requestId\":\"R\",\"type\":0,\"rooms\":\"roomA\"}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"type\":2,\"opts\":{\"rooms\":[],\"except\":[]}}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"requestId\":\"R\",\"type\":2,\"sid\":\"s\"}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"type\":4,\"opts\":{\"rooms\":[],\"except\":[]},\"close\":\"true\"}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"type\":6,\"data\":\"not-array\"}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"requestId\":\"R\",\"type\":7}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("{\"uid\":\"U\",\"requestId\":\"R\",\"type\":1} trailing"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeJson("[]"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.DecodeMsgPack(new byte[] { 0x81, 0x01, 0x02 }));

        Assert.Throws<FormatException>(() => RedisResponseEnvelope.DecodeJson("{\"requestId\":\"R\",\"type\":8}"));
        Assert.Throws<FormatException>(() => RedisResponseEnvelope.DecodeJson("{\"requestId\":\"R\",\"type\":8,\"clientCount\":-1}"));
        Assert.Throws<FormatException>(() => RedisResponseEnvelope.DecodeJson("{\"requestId\":\"R\",\"type\":7}"));
        Assert.Throws<FormatException>(() => RedisResponseEnvelope.DecodeJson("{\"requestId\":\"R\",\"type\":0,\"sockets\":[1]}"));
        Assert.Throws<FormatException>(() => RedisResponseEnvelope.DecodeJson("{\"type\":1,\"rooms\":[]}"));
        Assert.Throws<FormatException>(() => RedisResponseEnvelope.DecodeMsgPack(new byte[] { 0x01, 0x02 }));

        Assert.Throws<FormatException>(() => RawOpts.DecodeMsgPack(new byte[] { 0x83, 0xa5, 0x72 }));
        Assert.Throws<FormatException>(() => RawOpts.DecodeJson("{\"rooms\":\"roomA\",\"except\":[]}"));
        Assert.Throws<FormatException>(() => RawOpts.DecodeJson("{\"rooms\":[],\"except\":[],\"flags\":[]}"));
        Assert.Throws<FormatException>(() => RawOpts.DecodeJson("{\"except\":[]}"));
        Assert.Throws<FormatException>(() => RedisRequestEnvelope.FromValue(new Dictionary<string, object?>
        {
            ["uid"] = "U",
            ["requestId"] = "R",
            ["type"] = 2L,
            ["opts"] = new Dictionary<string, object?> { ["rooms"] = Array.Empty<string>(), ["except"] = Array.Empty<string>() },
            ["rooms"] = "roomB",
        }));
        Assert.Throws<FormatException>(() => BroadcastRequest.FromValue(new Dictionary<string, object?>
        {
            ["uid"] = "U",
            ["requestId"] = "R",
            ["type"] = 7L,
            ["packet"] = new Dictionary<string, object?>(),
        }));
        Assert.Throws<FormatException>(() => BroadcastRequest.FromValue(new Dictionary<string, object?>
        {
            ["uid"] = "U",
            ["requestId"] = "R",
            ["type"] = 8L,
            ["packet"] = new Dictionary<string, object?>(),
            ["opts"] = new Dictionary<string, object?>(),
        }));
        Assert.Throws<FormatException>(() => BroadcastPacket.FromValue(new Dictionary<string, object?> { ["type"] = 2L }));
        Assert.Throws<FormatException>(() => BroadcastAck.FromValue(new Dictionary<string, object?> { ["requestId"] = "R" }));
        Assert.Throws<FormatException>(() => BroadcastAck.FromValue(new Dictionary<string, object?> { ["type"] = 7L, ["requestId"] = "R" }));
        Assert.Throws<FormatException>(() => MsgPayload.FromValue(new object?[] { "U", new Dictionary<string, object?>() }));
        Assert.Throws<FormatException>(() => MsgPayload.FromValue(new object?[] { "U", new Dictionary<string, object?>(), new Dictionary<string, object?>(), 1L }));
        Assert.Throws<FormatException>(() => MsgPayload.FromValue(new object?[] { 1L, new Dictionary<string, object?>(), new Dictionary<string, object?>() }));

        Assert.Throws<InvalidOperationException>(() => new RedisRequestEnvelope { Uid = "U", Type = RedisRequestType.AllRooms }.EncodeJson());
        Assert.Throws<InvalidOperationException>(() => new RedisRequestEnvelope { Uid = "U", Type = RedisRequestType.BroadcastClientCount }.EncodeJson());
        Assert.Throws<InvalidOperationException>(() => RedisResponseEnvelope.BroadcastClientCount("R", -1).EncodeJson());
        Assert.Throws<InvalidOperationException>(() => new RawOpts(null!, Array.Empty<string>(), null).ToValue());
        Assert.Throws<InvalidOperationException>(() => new BroadcastRequest("U", "R", 8, new BroadcastPacket(2, Array.Empty<object?>(), "/", null), new RawOpts(Array.Empty<string>(), Array.Empty<string>(), null)).Encode());

        var validRequest = RedisRequestEnvelope.DecodeJson("{\"uid\":\"UID000\",\"requestId\":\"REQ000\",\"type\":1}");
        Assert.Equal(RedisRequestType.AllRooms, validRequest.Type);
        Assert.Equal("REQ000", validRequest.RequestId);
    }

    private static void AssertRequestEntry(System.Text.Json.JsonElement entry)
    {
        var bytes = MsgPackFixture.HexBytes(entry);
        var encodedHex = MsgPackFixture.Hex(bytes);
        var encoding = entry.GetProperty("encoding").GetString();
        var expectedValue = MsgPackFixture.ToMsgPackClr(entry.GetProperty("value"));

        var decoded = RedisRequestEnvelope.DecodeWire(bytes);
        Assert.True(ProtocolValue.DeepEquals(expectedValue, decoded.ToValue()));

        if (encoding == "json")
        {
            Assert.True(RedisWireCodec.IsJsonPayload(bytes));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(decoded.EncodeJson()));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(RedisRequestEnvelope.DecodeJson(bytes).EncodeJson()));
            var text = entry.GetProperty("text").GetString()!;
            Assert.Equal(encodedHex, MsgPackFixture.Hex(RedisRequestEnvelope.DecodeJson(text).EncodeJson()));
        }
        else
        {
            Assert.Equal("msgpack", encoding);
            Assert.False(RedisWireCodec.IsJsonPayload(bytes));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(decoded.EncodeMsgPack()));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(RedisRequestEnvelope.DecodeMsgPack(bytes).EncodeMsgPack()));
        }
    }

    private static void AssertResponseEntry(System.Text.Json.JsonElement entry)
    {
        var bytes = MsgPackFixture.HexBytes(entry);
        var encodedHex = MsgPackFixture.Hex(bytes);
        var encoding = entry.GetProperty("encoding").GetString();
        var expectedValue = MsgPackFixture.ToMsgPackClr(entry.GetProperty("value"));

        var decoded = RedisResponseEnvelope.DecodeWire(bytes);
        Assert.True(ProtocolValue.DeepEquals(expectedValue, decoded.ToValue()));

        if (encoding == "json")
        {
            Assert.True(RedisWireCodec.IsJsonPayload(bytes));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(decoded.EncodeJson()));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(RedisResponseEnvelope.DecodeJson(bytes).EncodeJson()));
            var text = entry.GetProperty("text").GetString()!;
            Assert.Equal(encodedHex, MsgPackFixture.Hex(RedisResponseEnvelope.DecodeJson(text).EncodeJson()));
        }
        else
        {
            Assert.Equal("msgpack", encoding);
            Assert.False(RedisWireCodec.IsJsonPayload(bytes));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(decoded.EncodeMsgPack()));
            Assert.Equal(encodedHex, MsgPackFixture.Hex(RedisResponseEnvelope.DecodeMsgPack(bytes).EncodeMsgPack()));
        }
    }

    private static string FixtureHex(System.Text.Json.JsonElement entry) =>
        MsgPackFixture.Hex(MsgPackFixture.HexBytes(entry));
}
