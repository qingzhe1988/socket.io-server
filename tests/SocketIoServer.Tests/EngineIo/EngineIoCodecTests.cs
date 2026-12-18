using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoCodec")]
public sealed class EngineIoCodecTests
{
    private const long LiveMaxHttpBufferSize = 262_144;

    [Fact]
    public void AllPacketTypes_EncodeAndDecodeWithWireDigits0Through6()
    {
        var expectedDigits = new Dictionary<EngineIoPacketType, string>
        {
            [EngineIoPacketType.Open] = "0",
            [EngineIoPacketType.Close] = "1",
            [EngineIoPacketType.Ping] = "2",
            [EngineIoPacketType.Pong] = "3",
            [EngineIoPacketType.Message] = "4",
            [EngineIoPacketType.Upgrade] = "5",
            [EngineIoPacketType.Noop] = "6",
        };

        Assert.Equal(7, Enum.GetValues<EngineIoPacketType>().Length);
        foreach (var (type, digit) in expectedDigits)
        {
            var packet = new EngineIoPacket(type, "payload");
            Assert.Equal(type, packet.Type);
            Assert.Equal("payload", packet.Data);
            Assert.False(packet.IsBinary);
            Assert.Null(packet.BinaryData);
            Assert.Equal(digit + "payload", packet.Encode());

            var decoded = EngineIoPacket.Decode(packet.Encode());
            Assert.Equal(type, decoded.Type);
            Assert.Equal("payload", decoded.Data);
            Assert.False(decoded.IsBinary);
            Assert.Null(decoded.BinaryData);
            Assert.Equal(packet, decoded);
        }
    }

    [Fact]
    public void EmptyData_IsValidForEveryPacketType()
    {
        foreach (var type in Enum.GetValues<EngineIoPacketType>())
        {
            var packet = new EngineIoPacket(type, string.Empty);
            var wire = packet.Encode();
            Assert.Equal(((int)type).ToString(), wire);
            Assert.Single(wire);

            var decoded = EngineIoPacket.Decode(wire);
            Assert.Equal(type, decoded.Type);
            Assert.Equal(string.Empty, decoded.Data);
            Assert.False(decoded.IsBinary);
        }

        // Node decodePacket returns no data property for bare type digits; C# models that as "".
        Assert.Equal(string.Empty, EngineIoPacket.Decode("4").Data);
        Assert.Equal(EngineIoPacketType.Ping, EngineIoPacket.Decode("2").Type);
    }

    [Fact]
    public void TextFrames_PreserveUnicodeAndEncodeAsUtf8ForWebSocket()
    {
        var packet = new EngineIoPacket(EngineIoPacketType.Message, "héllo-世界");
        var wire = packet.Encode();
        Assert.Equal("4héllo-世界", wire);
        Assert.Equal(Encoding.UTF8.GetBytes(wire), packet.EncodeBinary());
        Assert.Equal(packet, EngineIoPacket.Decode(wire));

        var utf8Bytes = Encoding.UTF8.GetBytes(wire);
        Assert.Equal(packet, EngineIoParser.DecodeTextFrame(utf8Bytes));
        Assert.Equal(packet, EngineIoParser.DecodeTextFrame(utf8Bytes.AsSpan()));
    }

    [Fact]
    public void BinaryPacket_RoundTripsRawWebSocketBytesAndPollingBase64()
    {
        var payload = new byte[] { 1, 2, 3, 4 };
        var packet = new EngineIoPacket(EngineIoPacketType.Message, payload);

        Assert.True(packet.IsBinary);
        Assert.Equal(EngineIoPacketType.Message, packet.Type);
        Assert.Equal(string.Empty, packet.Data);
        Assert.Equal(payload, packet.BinaryData);
        Assert.Equal("bAQIDBA==", packet.Encode());
        Assert.Equal(payload, packet.EncodeBinary());

        var fromPolling = EngineIoPacket.Decode("bAQIDBA==");
        Assert.True(fromPolling.IsBinary);
        Assert.Equal(EngineIoPacketType.Message, fromPolling.Type);
        Assert.Equal(string.Empty, fromPolling.Data);
        Assert.Equal(payload, fromPolling.BinaryData);
        Assert.Equal(packet, fromPolling);

        var fromWebSocket = EngineIoPacket.DecodeBinary(payload);
        Assert.True(fromWebSocket.IsBinary);
        Assert.Equal(EngineIoPacketType.Message, fromWebSocket.Type);
        Assert.Equal(payload, fromWebSocket.BinaryData);
        Assert.Equal(packet, fromWebSocket);

        var fromParser = EngineIoParser.DecodeBinaryFrame(payload);
        Assert.Equal(packet, fromParser);

        // Empty binary payload is encoded as the bare "b" prefix and decodes to an empty message.
        var empty = new EngineIoPacket(EngineIoPacketType.Message, Array.Empty<byte>());
        Assert.True(empty.IsBinary);
        Assert.Equal("b", empty.Encode());
        Assert.Empty(empty.EncodeBinary());
        var decodedEmpty = EngineIoPacket.Decode("b");
        Assert.True(decodedEmpty.IsBinary);
        Assert.Equal(EngineIoPacketType.Message, decodedEmpty.Type);
        Assert.NotNull(decodedEmpty.BinaryData);
        Assert.Empty(decodedEmpty.BinaryData!);
    }

    [Fact]
    public void BinaryPacket_DefensivelyCopiesPayloadAndRejectsNonMessageTypes()
    {
        var source = new byte[] { 9, 8, 7 };
        var packet = new EngineIoPacket(EngineIoPacketType.Message, source);
        source[0] = 0;
        Assert.Equal(new byte[] { 9, 8, 7 }, packet.BinaryData);

        var encoded = packet.EncodeBinary();
        encoded[1] = 0;
        Assert.Equal(new byte[] { 9, 8, 7 }, packet.BinaryData);

        foreach (var type in Enum.GetValues<EngineIoPacketType>())
        {
            if (type == EngineIoPacketType.Message)
            {
                continue;
            }

            Assert.Throws<ArgumentException>(() => new EngineIoPacket(type, new byte[] { 1 }));
        }
    }

    [Fact]
    public void PollingPayload_JoinsAndSplitsPacketsWithRecordSeparator()
    {
        Assert.Equal('\u001e', EngineIoParser.PayloadSeparator);
        Assert.Equal("\u001e", EngineIoParser.PayloadSeparatorString);

        var packets = new[]
        {
            new EngineIoPacket(EngineIoPacketType.Message, "hello"),
            new EngineIoPacket(EngineIoPacketType.Message, new byte[] { 1, 2, 3, 4 }),
            new EngineIoPacket(EngineIoPacketType.Ping, string.Empty),
            new EngineIoPacket(EngineIoPacketType.Noop, string.Empty),
        };

        var payload = EngineIoParser.EncodePayload(packets);
        Assert.Equal("4hello\u001ebAQIDBA==\u001e2\u001e6", payload);
        Assert.Equal(Encoding.UTF8.GetBytes(payload), EngineIoParser.EncodePayloadUtf8(packets));
        Assert.Equal("4hello\u001ebAQIDBA==", EngineIoParser.EncodePayload(packets.Take(2)));

        var decoded = EngineIoParser.DecodePayload(payload);
        Assert.Equal(packets.Length, decoded.Count);
        for (var i = 0; i < packets.Length; i++)
        {
            Assert.Equal(packets[i], decoded[i]);
        }

        // Official Engine.IO v4 suite payload shape: 4hello\x1ebAQIDBA==
        var official = EngineIoParser.DecodePayload("4hello\u001ebAQIDBA==");
        Assert.Equal(2, official.Count);
        Assert.Equal("hello", official[0].Data);
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, official[1].BinaryData);

        // Multi text packets from the official suite.
        var multiple = EngineIoParser.DecodePayload("4test1\u001e4test2\u001e4test3");
        Assert.Equal(new[] { "test1", "test2", "test3" }, multiple.Select(p => p.Data).ToArray());

        Assert.Equal(string.Empty, EngineIoParser.EncodePayload(Array.Empty<EngineIoPacket>()));
    }

    [Fact]
    public void MalformedTextFrames_ThrowFormatException()
    {
        var malformed = new[]
        {
            string.Empty,
            "7",
            "7abc",
            "8hello",
            "a",
            "abc",
            "9",
            "!x",
            " 4hello",
            "\u001e",
            "b***",
            "bAQI",
            "bA===",
            "bAB==",
            "b AQIDBA==",
            "bAQ=A",
            "b_-_",
        };

        foreach (var raw in malformed)
        {
            Assert.Throws<FormatException>(() => EngineIoPacket.Decode(raw));
            Assert.Throws<FormatException>(() => EngineIoParser.DecodeTextFrame(raw));
        }

        // Truncated/invalid UTF-8 byte sequence is not a valid text frame.
        Assert.Throws<FormatException>(() =>
            EngineIoParser.DecodeTextFrame(new byte[] { (byte)'4', 0xC3 }));
    }

    [Fact]
    public void MalformedPollingPayloadSegments_ThrowFormatException()
    {
        var malformed = new[]
        {
            string.Empty,
            "4hello\u001e",
            "\u001e4hello",
            "4hello\u001e\u001e4world",
            "4hello\u001eb***",
            "4hello\u001e7bad",
            "\u001e",
        };

        foreach (var payload in malformed)
        {
            Assert.Throws<FormatException>(() => EngineIoParser.DecodePayload(payload));
        }
    }

    [Fact]
    public void NullAndInvalidArguments_ThrowExpectedExceptions()
    {
        Assert.Throws<ArgumentNullException>(() => EngineIoPacket.Decode(null!));
        Assert.Throws<ArgumentNullException>(() => EngineIoParser.DecodeTextFrame((string)null!));
        Assert.Throws<ArgumentNullException>(() => EngineIoParser.DecodePayload(null!));
        Assert.Throws<ArgumentNullException>(() => EngineIoParser.EncodePayload(null!));
        Assert.Throws<ArgumentNullException>(() => new EngineIoPacket(EngineIoPacketType.Message, (string)null!));
        Assert.Throws<ArgumentNullException>(() => new EngineIoPacket(EngineIoPacketType.Message, (byte[])null!));

        Assert.Throws<ArgumentOutOfRangeException>(() => new EngineIoPacket((EngineIoPacketType)7, "x"));
        Assert.Throws<ArgumentOutOfRangeException>(() => EngineIoPacket.Decode("4x", 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => EngineIoPacket.Decode("4x", -1));
        Assert.Throws<ArgumentOutOfRangeException>(() => EngineIoParser.DecodePayload("4x", 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => EngineIoParser.DecodeBinaryFrame(new byte[] { 1 }, 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => EngineIoParser.EnsureWithinMaxPayload(0, 0));
    }

    [Fact]
    public void TextAndBinaryFrames_EnforceExactMaxSizeBoundaryInUtf8Bytes()
    {
        var exactText = "4" + new string('a', (int)LiveMaxHttpBufferSize - 1);
        Assert.Equal(LiveMaxHttpBufferSize, Encoding.UTF8.GetByteCount(exactText));
        var decodedText = EngineIoPacket.Decode(exactText, LiveMaxHttpBufferSize);
        Assert.Equal(EngineIoPacketType.Message, decodedText.Type);
        Assert.Equal((int)LiveMaxHttpBufferSize - 1, decodedText.Data.Length);

        var oneOverText = exactText + "a";
        Assert.Equal(LiveMaxHttpBufferSize + 1, Encoding.UTF8.GetByteCount(oneOverText));
        Assert.Throws<InvalidDataException>(() => EngineIoPacket.Decode(oneOverText, LiveMaxHttpBufferSize));

        var exactBinary = new byte[LiveMaxHttpBufferSize];
        var decodedBinary = EngineIoPacket.DecodeBinary(exactBinary, LiveMaxHttpBufferSize);
        Assert.True(decodedBinary.IsBinary);
        Assert.Equal(LiveMaxHttpBufferSize, decodedBinary.BinaryData!.LongLength);

        var oneOverBinary = new byte[LiveMaxHttpBufferSize + 1];
        Assert.Throws<InvalidDataException>(() => EngineIoPacket.DecodeBinary(oneOverBinary, LiveMaxHttpBufferSize));

        // Node compares encoded UTF-8 bytes, not UTF-16 char count: "4" (1) + two 2-byte chars = 5 bytes.
        var multibyte = "4éé";
        Assert.Equal(5, Encoding.UTF8.GetByteCount(multibyte));
        Assert.Equal("éé", EngineIoParser.DecodeTextFrame(multibyte, 5).Data);
        Assert.Throws<InvalidDataException>(() => EngineIoParser.DecodeTextFrame(multibyte, 4));
    }

    [Fact]
    public void PollingPayload_EnforcesExactMaxSizeOnTotalEncodedPayload()
    {
        var exact = "4" + new string('x', (int)LiveMaxHttpBufferSize - 1);
        Assert.Equal(LiveMaxHttpBufferSize, Encoding.UTF8.GetByteCount(exact));
        var decoded = EngineIoParser.DecodePayload(exact, LiveMaxHttpBufferSize);
        var packet = Assert.Single(decoded);
        Assert.Equal(EngineIoPacketType.Message, packet.Type);
        Assert.Equal((int)LiveMaxHttpBufferSize - 1, packet.Data.Length);

        var oneOver = exact + "x";
        Assert.Equal(LiveMaxHttpBufferSize + 1, Encoding.UTF8.GetByteCount(oneOver));
        Assert.Throws<InvalidDataException>(() => EngineIoParser.DecodePayload(oneOver, LiveMaxHttpBufferSize));

        // Total payload bytes include separators and the type prefixes/base64 encoding.
        Assert.Equal(5, Encoding.UTF8.GetByteCount("4a\u001e4b"));
        Assert.Equal(2, EngineIoParser.DecodePayload("4a\u001e4b", 5).Count);
        Assert.Throws<InvalidDataException>(() => EngineIoParser.DecodePayload("4a\u001e4b", 4));

        // Polling base64 binary packet: max applies to the encoded "b"+base64 text (9 bytes here).
        Assert.Equal(9, Encoding.UTF8.GetByteCount("bAQIDBA=="));
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, Assert.Single(EngineIoParser.DecodePayload("bAQIDBA==", 9)).BinaryData);
        Assert.Throws<InvalidDataException>(() => EngineIoParser.DecodePayload("bAQIDBA==", 8));
    }

    [Fact]
    public void EnsureWithinMaxPayload_EnforcesExactFixtureBoundariesForLargeValuesAndInfinity()
    {
        EngineIoParser.EnsureWithinMaxPayload(LiveMaxHttpBufferSize, LiveMaxHttpBufferSize);
        Assert.Throws<InvalidDataException>(() =>
            EngineIoParser.EnsureWithinMaxPayload(LiveMaxHttpBufferSize + 1, LiveMaxHttpBufferSize));

        foreach (var limit in new long[] { 100_000_000, 104_857_600 })
        {
            EngineIoParser.EnsureWithinMaxPayload(limit, limit);
            Assert.Throws<InvalidDataException>(() => EngineIoParser.EnsureWithinMaxPayload(limit + 1, limit));
        }

        // null represents Node Infinity/unbounded.
        EngineIoParser.EnsureWithinMaxPayload(long.MaxValue, null);
        EngineIoParser.EnsureWithinMaxPayload(104_857_601, null);
    }

    [Fact]
    public void NodeFixture_MaxPayloadBoundaries_MatchCodecSemantics()
    {
        using var document = JsonDocument.Parse(File.ReadAllText(FindRepoFile("tests/interop/fixtures/node-behavior.json")));
        var root = document.RootElement.GetProperty("engineIo").GetProperty("maxPayloadBoundaries");
        var live = root.GetProperty("live");
        var liveMax = live.GetProperty("maxHttpBufferSize").GetInt64();
        Assert.Equal(LiveMaxHttpBufferSize, liveMax);

        // Live fixture: exact size accepted, one over rejected for polling POST, WS text and WS binary.
        Assert.Equal(200, live.GetProperty("pollingPost").GetProperty("exact").GetProperty("status").GetInt32());
        Assert.Equal(413, live.GetProperty("pollingPost").GetProperty("oneOver").GetProperty("status").GetInt32());
        Assert.True(live.GetProperty("wsText").GetProperty("exact").GetProperty("accepted").GetBoolean());
        Assert.False(live.GetProperty("wsText").GetProperty("oneOver").GetProperty("accepted").GetBoolean());
        Assert.True(live.GetProperty("wsBinary").GetProperty("exact").GetProperty("accepted").GetBoolean());
        Assert.False(live.GetProperty("wsBinary").GetProperty("oneOver").GetProperty("accepted").GetBoolean());
        Assert.Equal(1009, live.GetProperty("wsText").GetProperty("oneOver").GetProperty("closeCode").GetInt32());
        Assert.Equal(1009, live.GetProperty("wsBinary").GetProperty("oneOver").GetProperty("closeCode").GetInt32());

        var sawInfinity = false;
        var finiteValues = new List<long>();
        foreach (var entry in root.GetProperty("values").EnumerateArray())
        {
            var isInfinity = entry.GetProperty("isInfinity").GetBoolean();
            var pollingExactRejected = entry.GetProperty("pollingPost").GetProperty("exactRejected").GetBoolean();
            var pollingOneOverRejected = entry.GetProperty("pollingPost").GetProperty("oneOverRejected").GetBoolean();
            var wsExactAccepted = entry.GetProperty("websocket").GetProperty("exactAccepted").GetBoolean();
            var wsOneOverRejected = entry.GetProperty("websocket").GetProperty("oneOverRejected").GetBoolean();

            if (isInfinity)
            {
                sawInfinity = true;
                Assert.Equal(JsonValueKind.Null, entry.GetProperty("openHandshakeMaxPayload").ValueKind);
                Assert.False(pollingExactRejected);
                Assert.False(pollingOneOverRejected);
                Assert.True(wsExactAccepted);
                Assert.False(wsOneOverRejected);
                EngineIoParser.EnsureWithinMaxPayload(long.MaxValue, null);

                // Unbounded null max accepts the fixture's ws binary and text frames regardless of size.
                Assert.True(EngineIoPacket.DecodeBinary(new byte[] { 1, 2, 3 }, null).IsBinary);
                continue;
            }

            var limit = entry.GetProperty("requestedMaxHttpBufferSize").GetInt64();
            finiteValues.Add(limit);
            Assert.Equal(limit, entry.GetProperty("openHandshakeMaxPayload").GetInt64());
            Assert.Equal(limit, entry.GetProperty("pollingPost").GetProperty("exactLimit").GetInt64());
            Assert.False(pollingExactRejected);
            Assert.True(pollingOneOverRejected);
            Assert.True(wsExactAccepted);
            Assert.True(wsOneOverRejected);

            // Codec matches Node: exact frame length accepted, +1 rejected.
            EngineIoParser.EnsureWithinMaxPayload(limit, limit);
            Assert.Throws<InvalidDataException>(() => EngineIoParser.EnsureWithinMaxPayload(limit + 1, limit));
        }

        Assert.True(sawInfinity);
        Assert.Contains(LiveMaxHttpBufferSize, finiteValues);
        Assert.Contains(100_000_000, finiteValues);
        Assert.Contains(104_857_600, finiteValues);
    }

    [Fact]
    public void NodeFixture_WireValues_MatchCodecEncoding()
    {
        using var document = JsonDocument.Parse(File.ReadAllText(FindRepoFile("tests/interop/fixtures/node-behavior.json")));
        var engineIo = document.RootElement.GetProperty("engineIo");

        var upgrade = engineIo.GetProperty("upgrade").GetProperty("probeAndUpgrade");
        Assert.Equal(
            upgrade.GetProperty("probeSent").GetString(),
            new EngineIoPacket(EngineIoPacketType.Ping, "probe").Encode());
        Assert.Equal(
            upgrade.GetProperty("probeReply").GetString(),
            new EngineIoPacket(EngineIoPacketType.Pong, "probe").Encode());
        Assert.Equal(
            upgrade.GetProperty("pendingPollBody").GetString(),
            new EngineIoPacket(EngineIoPacketType.Noop, string.Empty).Encode());
        Assert.True(upgrade.GetProperty("pendingPollContainsNoop").GetBoolean());

        var openHandshake = engineIo.GetProperty("openHandshake").GetProperty("values")[0];
        Assert.Equal(
            openHandshake.GetProperty("packetType").GetString(),
            new EngineIoPacket(EngineIoPacketType.Open, "{}").Encode()[..1]);

        var openPacketStartsWithZero = engineIo.GetProperty("maxPayloadBoundaries")
            .GetProperty("live").GetProperty("wsText").GetProperty("exact")
            .GetProperty("openPacketStartsWithZero").GetBoolean();
        Assert.True(openPacketStartsWithZero);
        Assert.StartsWith("0", new EngineIoPacket(EngineIoPacketType.Open, "{}").Encode());
    }

    private static string FindRepoFile(string relativePath)
    {
        foreach (var start in new[] { AppContext.BaseDirectory, Directory.GetCurrentDirectory() })
        {
            var directory = new DirectoryInfo(start);
            while (directory is not null)
            {
                var candidate = Path.Combine(directory.FullName, relativePath);
                if (File.Exists(candidate))
                {
                    return candidate;
                }

                directory = directory.Parent;
            }
        }

        throw new FileNotFoundException($"Could not locate repository file '{relativePath}'.");
    }
}
