using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoBinary")]
public sealed class SocketIoBinaryTests
{
    // Differential vectors produced with socket.io-parser@4.2.7 Encoder/Decoder
    // (build/cjs/index.js + build/cjs/binary.js) and the vendored Socket.IO v5 protocol suite
    // (tests/interop/protocol-suites/socket.io-protocol/v5-test-suite/test-suite.js:582-630).
    [Fact]
    public void EncodeEvent_DifferentialVectors_MatchNodeParser()
    {
        var one = BinaryEncoder.EncodeEvent(
            "evt",
            new object?[] { Bytes(1, 2, 3) });
        Assert.Equal("51-[\"evt\",{\"_placeholder\":true,\"num\":0}]", one.Header);
        Assert.Equal(SocketIoPacketType.BinaryEvent, one.Packet.Type);
        Assert.Equal(1, one.Packet.Attachments);
        Assert.Single(one.Attachments);
        Assert.Equal(Bytes(1, 2, 3), one.Attachments[0]);

        var nested = BinaryEncoder.EncodeEvent(
            "evt",
            new object?[]
            {
                new Dictionary<string, object?> { ["a"] = Bytes(9) },
                new object?[]
                {
                    Bytes(1, 2),
                    new Dictionary<string, object?> { ["b"] = Bytes(3, 4) },
                },
            });
        Assert.Equal(
            "53-[\"evt\",{\"a\":{\"_placeholder\":true,\"num\":0}},[{\"_placeholder\":true,\"num\":1},{\"b\":{\"_placeholder\":true,\"num\":2}}]]",
            nested.Header);
        Assert.Equal(3, nested.Attachments.Count);
        Assert.Equal(Bytes(9), nested.Attachments[0]);
        Assert.Equal(Bytes(1, 2), nested.Attachments[1]);
        Assert.Equal(Bytes(3, 4), nested.Attachments[2]);

        var withAckAndNamespace = BinaryEncoder.EncodeEvent(
            "evt",
            new object?[] { Bytes(1, 2, 3) },
            @namespace: "/custom",
            id: 789);
        Assert.Equal(
            "51-/custom,789[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            withAckAndNamespace.Header);
        Assert.Equal("/custom", withAckAndNamespace.Packet.Namespace);
        Assert.Equal(789, withAckAndNamespace.Packet.Id!.Value);

        var plain = BinaryEncoder.EncodeEvent("evt", new object?[] { 1 });
        Assert.Equal("2[\"evt\",1]", plain.Header);
        Assert.Equal(SocketIoPacketType.Event, plain.Packet.Type);
        Assert.Empty(plain.Attachments);

        var ack = BinaryEncoder.EncodeAck(
            new object?[] { Bytes(5, 6), "x" },
            id: 42);
        Assert.Equal(
            "61-42[{\"_placeholder\":true,\"num\":0},\"x\"]",
            ack.Header);
        Assert.Equal(SocketIoPacketType.BinaryAck, ack.Packet.Type);
        Assert.Equal(42, ack.Packet.Id!.Value);
        Assert.Single(ack.Attachments);
        Assert.Equal(Bytes(5, 6), ack.Attachments[0]);

        var plainAck = BinaryEncoder.EncodeAck(new object?[] { "ok" }, id: 37);
        Assert.Equal("337[\"ok\"]", plainAck.Header);
        Assert.Equal(SocketIoPacketType.Ack, plainAck.Packet.Type);
        Assert.Empty(plainAck.Attachments);
    }

    [Fact]
    public void EncodeEvent_VendoredSuiteVectors_MatchProtocolSuite()
    {
        var bytes1 = Bytes(1, 2, 3);
        var bytes2 = Bytes(4, 5, 6);

        var eventPacket = BinaryEncoder.EncodeEvent(
            "message",
            new object?[] { bytes1, bytes2 });
        Assert.Equal(
            "52-[\"message\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            eventPacket.Header);

        var eventWithAck = BinaryEncoder.EncodeEvent(
            "message-with-ack",
            new object?[] { bytes1, bytes2 },
            id: 789);
        Assert.Equal(
            "52-789[\"message-with-ack\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            eventWithAck.Header);

        var ackWithId = BinaryEncoder.EncodeAck(
            new object?[] { bytes1, bytes2 },
            id: 789);
        Assert.Equal(
            "62-789[{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            ackWithId.Header);

        var decodedEvent = BinaryReconstructor.Reconstruct(
            eventWithAck.Header,
            eventWithAck.Attachments);
        Assert.Equal(SocketIoPacketType.Event, decodedEvent.Type);
        Assert.Equal(789, decodedEvent.Id!.Value);
        AssertDeepEqual(
            new object?[] { "message-with-ack", bytes1, bytes2 },
            decodedEvent.Payload);

        var decodedAck = BinaryReconstructor.Reconstruct(
            ackWithId.Header,
            ackWithId.Attachments);
        Assert.Equal(SocketIoPacketType.Ack, decodedAck.Type);
        Assert.Equal(789, decodedAck.Id!.Value);
        AssertDeepEqual(new object?[] { bytes1, bytes2 }, decodedAck.Payload);
    }

    [Fact]
    public void Deconstruct_NestedArraysObjects_ReplacesOnlyBinaryWithOrderedPlaceholders()
    {
        var node = BinaryEncoder.Deconstruct(
            new object?[]
            {
                "evt",
                new Dictionary<string, object?>
                {
                    ["keep"] = true,
                    ["nested"] = new object?[] { Bytes(1), null, "s" },
                },
                Bytes(2, 3),
            },
            out var attachments);

        Assert.Equal(
            "[\"evt\",{\"keep\":true,\"nested\":[{\"_placeholder\":true,\"num\":0},null,\"s\"]},{\"_placeholder\":true,\"num\":1}]",
            node!.ToJsonString());
        Assert.Equal(2, attachments.Count);
        Assert.Equal(Bytes(1), attachments[0]);
        Assert.Equal(Bytes(2, 3), attachments[1]);

        var input = Bytes(7, 8);
        var encoded = BinaryEncoder.EncodeEvent("evt", new object?[] { input });
        input[0] = 99;
        Assert.Equal(Bytes(7, 8), encoded.Attachments[0]);
    }

    [Fact]
    public void Reconstructor_TextAndBinaryParts_ReconstructsOriginalNestedPositions()
    {
        var expectedPayload = new object?[]
        {
            "evt",
            new Dictionary<string, object?>
            {
                ["id"] = 1,
                ["blob"] = Bytes(1, 2, 3),
                ["list"] = new object?[] { Bytes(4, 5), "tail" },
            },
        };
        var encoded = BinaryEncoder.EncodeEvent(
            "evt",
            new object?[]
            {
                new Dictionary<string, object?>
                {
                    ["id"] = 1,
                    ["blob"] = Bytes(1, 2, 3),
                    ["list"] = new object?[] { Bytes(4, 5), "tail" },
                },
            });

        var reconstructor = new BinaryReconstructor();
        Assert.False(reconstructor.IsReconstructing);
        Assert.Equal(0, reconstructor.ExpectedAttachments);
        Assert.Equal(0, reconstructor.ReceivedAttachments);

        Assert.Null(reconstructor.AddText(encoded.Header));
        Assert.True(reconstructor.IsReconstructing);
        Assert.Equal(2, reconstructor.ExpectedAttachments);
        Assert.Equal(0, reconstructor.ReceivedAttachments);

        Assert.Null(reconstructor.AddBinary(encoded.Attachments[0]));
        Assert.True(reconstructor.IsReconstructing);
        Assert.Equal(1, reconstructor.ReceivedAttachments);

        var decoded = reconstructor.AddBinary(encoded.Attachments[1]);
        Assert.NotNull(decoded);
        Assert.Equal(SocketIoPacketType.Event, decoded!.Type);
        Assert.Equal("/", decoded.Namespace);
        Assert.Null(decoded.Id);
        Assert.Equal(2, decoded.Attachments);
        AssertDeepEqual(expectedPayload, decoded.Payload);
        Assert.False(reconstructor.IsReconstructing);
        Assert.Equal(0, reconstructor.ExpectedAttachments);
        Assert.Equal(0, reconstructor.ReceivedAttachments);

        // The reconstructed payload owns independent byte[] copies.
        var payloadArray = Assert.IsType<object?[]>(decoded.Payload);
        var blob = Assert.IsType<Dictionary<string, object?>>(payloadArray[1]);
        var bytes = Assert.IsType<byte[]>(blob["blob"]);
        Assert.NotSame(encoded.Attachments[0], bytes);
        Assert.Equal(Bytes(1, 2, 3), bytes);
    }

    [Fact]
    public void Reconstructor_OrderIndependentAndDuplicatePlaceholderNums_MapByNum()
    {
        var reconstructor = new BinaryReconstructor();

        Assert.Null(reconstructor.AddText(
            "52-[\"evt\",{\"_placeholder\":true,\"num\":1},{\"_placeholder\":true,\"num\":0}]"));
        Assert.Null(reconstructor.AddBinary(Bytes(1)));
        var decoded = reconstructor.AddBinary(Bytes(2));

        Assert.NotNull(decoded);
        AssertDeepEqual(
            new object?[] { "evt", Bytes(2), Bytes(1) },
            decoded!.Payload);

        // Node 4.2.7 accepts duplicate placeholder references to the same buffer.
        Assert.Null(reconstructor.AddText(
            "51-[\"evt\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":0}]"));
        var duplicated = reconstructor.AddBinary(Bytes(9, 8));
        Assert.NotNull(duplicated);
        AssertDeepEqual(
            new object?[] { "evt", Bytes(9, 8), Bytes(9, 8) },
            duplicated!.Payload);

        // Node 4.2.7 accepts extra buffers declared by the header without placeholders.
        Assert.Null(reconstructor.AddText(
            "52-[\"evt\",{\"_placeholder\":true,\"num\":0}]"));
        Assert.Null(reconstructor.AddBinary(Bytes(4)));
        var unused = reconstructor.AddBinary(Bytes(5));
        Assert.NotNull(unused);
        Assert.Equal(2, unused!.Attachments);
        AssertDeepEqual(
            new object?[] { "evt", Bytes(4) },
            unused.Payload);
        Assert.False(reconstructor.IsReconstructing);
    }

    [Fact]
    public void Reconstructor_BinaryAckAndAckIdAndNamespace_RoundTrips()
    {
        var bytes = Bytes(10, 20, 30);
        var encoded = BinaryEncoder.EncodeAck(
            new object?[]
            {
                new Dictionary<string, object?> { ["data"] = bytes },
            },
            @namespace: "/admin",
            id: 42);

        var reconstructor = new BinaryReconstructor();
        Assert.Null(reconstructor.AddText(encoded.Header));
        var decoded = reconstructor.AddBinary(encoded.Attachments[0]);

        Assert.NotNull(decoded);
        Assert.Equal(SocketIoPacketType.Ack, decoded!.Type);
        Assert.Equal("/admin", decoded.Namespace);
        Assert.Equal(42, decoded.Id!.Value);
        Assert.Equal(1, decoded.Attachments);
        AssertDeepEqual(
            new object?[]
            {
                new Dictionary<string, object?> { ["data"] = bytes },
            },
            decoded.Payload);
        Assert.False(reconstructor.IsReconstructing);
    }

    [Fact]
    public void Reconstructor_NonBinaryTextPackets_ReturnDecodedPackets()
    {
        var reconstructor = new BinaryReconstructor();

        var evt = reconstructor.AddText("2[\"evt\",1,{\"a\":true}]");
        Assert.NotNull(evt);
        Assert.Equal(SocketIoPacketType.Event, evt!.Type);
        Assert.Equal("/", evt.Namespace);
        Assert.Null(evt.Id);
        Assert.Equal(0, evt.Attachments);
        AssertDeepEqual(
            new object?[] { "evt", 1, new Dictionary<string, object?> { ["a"] = true } },
            evt.Payload);

        var connect = reconstructor.AddText("0/custom,{\"token\":\"abc\"}");
        Assert.NotNull(connect);
        Assert.Equal(SocketIoPacketType.Connect, connect!.Type);
        Assert.Equal("/custom", connect.Namespace);
        AssertDeepEqual(
            new Dictionary<string, object?> { ["token"] = "abc" },
            connect.Payload);

        var emptyAck = reconstructor.AddText("30[]");
        Assert.NotNull(emptyAck);
        Assert.Equal(SocketIoPacketType.Ack, emptyAck!.Type);
        Assert.Equal(0, emptyAck.Id!.Value);
        Assert.Equal(0, emptyAck.Attachments);
        AssertDeepEqual(Array.Empty<object?>(), emptyAck.Payload);

        var disconnect = reconstructor.AddText("1");
        Assert.NotNull(disconnect);
        Assert.Equal(SocketIoPacketType.Disconnect, disconnect!.Type);
        Assert.Null(disconnect.Payload);

        // A plain-text OBJECT payload that happens to look like a placeholder is just JSON.
        var lookalike = reconstructor.AddText("2[\"evt\",{\"_placeholder\":false,\"num\":0}]");
        Assert.NotNull(lookalike);
        AssertDeepEqual(
            new object?[]
            {
                "evt",
                new Dictionary<string, object?> { ["_placeholder"] = false, ["num"] = 0 },
            },
            lookalike!.Payload);
    }

    [Fact]
    public void Reconstruct_Static_ValidatesAttachmentCountAndPacketType()
    {
        var encoded = BinaryEncoder.EncodeEvent(
            "evt",
            new object?[] { Bytes(1), Bytes(2) });

        var decoded = BinaryReconstructor.Reconstruct(encoded.Header, encoded.Attachments);
        Assert.Equal(SocketIoPacketType.Event, decoded.Type);
        Assert.Equal(2, decoded.Attachments);
        AssertDeepEqual(
            new object?[] { "evt", Bytes(1), Bytes(2) },
            decoded.Payload);

        AssertParseError(() => BinaryReconstructor.Reconstruct(
            encoded.Header,
            new[] { Bytes(1) }));
        AssertParseError(() => BinaryReconstructor.Reconstruct(
            encoded.Header,
            new[] { Bytes(1), Bytes(2), Bytes(3) }));
        AssertParseError(() => BinaryReconstructor.Reconstruct(
            "2[\"evt\"]",
            Array.Empty<byte[]>()));
        AssertParseError(() => BinaryReconstructor.Reconstruct(
            encoded.Header,
            new byte[][] { Bytes(1), null! }));
    }

    [Fact]
    public void PlaceholderValidation_MalformedMissingAndOutOfRange_ThrowTypedParseError()
    {
        var cases = new[]
        {
            // Missing num property.
            "51-[\"evt\",{\"_placeholder\":true}]",
            // Wrong num types.
            "51-[\"evt\",{\"_placeholder\":true,\"num\":\"0\"}]",
            "51-[\"evt\",{\"_placeholder\":true,\"num\":null}]",
            "51-[\"evt\",{\"_placeholder\":true,\"num\":true}]",
            // Non-integer / negative / out-of-range nums.
            "51-[\"evt\",{\"_placeholder\":true,\"num\":1.5}]",
            "51-[\"evt\",{\"_placeholder\":true,\"num\":-1}]",
            "51-[\"evt\",{\"_placeholder\":true,\"num\":1}]",
            // Nested out-of-range placeholder.
            "51-[\"evt\",{\"a\":[{\"_placeholder\":true,\"num\":2}]}]",
        };

        foreach (var header in cases)
        {
            var reconstructor = new BinaryReconstructor();
            Assert.Null(reconstructor.AddText(header));
            Assert.True(reconstructor.IsReconstructing);

            AssertParseError(() => reconstructor.AddBinary(Bytes(1)));
            Assert.False(reconstructor.IsReconstructing);
            Assert.Equal(0, reconstructor.ExpectedAttachments);
            Assert.Equal(0, reconstructor.ReceivedAttachments);

            // State was cleaned up: the next packet still reconstructs correctly.
            Assert.NotNull(reconstructor.AddText("2[\"next\"]"));
            Assert.Null(reconstructor.AddText(
                "51-[\"ok\",{\"_placeholder\":true,\"num\":0}]"));
            var recovered = reconstructor.AddBinary(Bytes(7));
            Assert.NotNull(recovered);
            AssertDeepEqual(new object?[] { "ok", Bytes(7) }, recovered!.Payload);
        }

        var validBoundary = new BinaryReconstructor();
        Assert.Null(validBoundary.AddText(
            "52-[\"evt\",{\"_placeholder\":true,\"num\":1}]"));
        Assert.Null(validBoundary.AddBinary(Bytes(1)));
        var lastIndex = validBoundary.AddBinary(Bytes(2));
        Assert.NotNull(lastIndex);
        AssertDeepEqual(new object?[] { "evt", Bytes(2) }, lastIndex!.Payload);
    }

    [Fact]
    public void Reconstructor_PlaintextAndUnexpectedBinary_MismatchesRejectAndCleanState()
    {
        var reconstructor = new BinaryReconstructor();

        // Binary without a pending header.
        AssertParseError(() => reconstructor.AddBinary(Bytes(1)));
        Assert.False(reconstructor.IsReconstructing);

        // Missing attachment: plaintext arrives while still reconstructing.
        Assert.Null(reconstructor.AddText(
            "52-[\"evt\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]"));
        Assert.Null(reconstructor.AddBinary(Bytes(1)));
        AssertParseError(() => reconstructor.AddText("2[\"next\"]"));
        Assert.False(reconstructor.IsReconstructing);
        Assert.Equal(0, reconstructor.ExpectedAttachments);
        Assert.Equal(0, reconstructor.ReceivedAttachments);

        // Recovery after error.
        Assert.NotNull(reconstructor.AddText("2[\"next\"]"));

        // Extra binary after a completed reconstruction is unexpected.
        Assert.Null(reconstructor.AddText(
            "51-[\"evt\",{\"_placeholder\":true,\"num\":0}]"));
        var complete = reconstructor.AddBinary(Bytes(2));
        Assert.NotNull(complete);
        AssertParseError(() => reconstructor.AddBinary(Bytes(3)));
        Assert.False(reconstructor.IsReconstructing);

        // Explicit reset drops partial reconstruction state.
        Assert.Null(reconstructor.AddText(
            "52-[\"evt\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]"));
        Assert.Null(reconstructor.AddBinary(Bytes(1)));
        Assert.True(reconstructor.IsReconstructing);
        reconstructor.Reset();
        Assert.False(reconstructor.IsReconstructing);
        Assert.Equal(0, reconstructor.ExpectedAttachments);
        Assert.Equal(0, reconstructor.ReceivedAttachments);
        Assert.NotNull(reconstructor.AddText("2[\"after-reset\"]"));
    }

    [Fact]
    public void Reconstructor_StateIsIsolatedBetweenInstances()
    {
        var first = new BinaryReconstructor();
        var second = new BinaryReconstructor();

        Assert.Null(first.AddText(
            "52-[\"a\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]"));
        Assert.Null(first.AddBinary(Bytes(1)));
        Assert.True(first.IsReconstructing);
        Assert.Equal(1, first.ReceivedAttachments);

        Assert.NotNull(second.AddText("2[\"between\"]"));
        Assert.Null(second.AddText(
            "51-[\"b\",{\"_placeholder\":true,\"num\":0}]"));
        var secondResult = second.AddBinary(Bytes(2));
        Assert.NotNull(secondResult);
        AssertDeepEqual(new object?[] { "b", Bytes(2) }, secondResult!.Payload);
        Assert.False(second.IsReconstructing);

        // The first instance still owns its own partial attachments and completes cleanly.
        Assert.True(first.IsReconstructing);
        Assert.Equal(1, first.ReceivedAttachments);
        var firstResult = first.AddBinary(Bytes(3));
        Assert.NotNull(firstResult);
        AssertDeepEqual(
            new object?[] { "a", Bytes(1), Bytes(3) },
            firstResult!.Payload);
        Assert.False(first.IsReconstructing);
    }

    [Fact]
    public void AttachmentLimit_DefaultTenAndConfigurableBoundary_MatchNode()
    {
        var ten = Enumerable.Range(0, 10)
            .Select(i => (object?)new byte[] { (byte)i })
            .ToArray();
        var encodedTen = BinaryEncoder.EncodeEvent("evt", ten);
        Assert.Equal(10, encodedTen.Packet.Attachments);
        Assert.StartsWith("510-[", encodedTen.Header);
        var decodedTen = BinaryReconstructor.Reconstruct(encodedTen.Header, encodedTen.Attachments);
        Assert.Equal(10, decodedTen.Attachments);

        var eleven = Enumerable.Range(0, 11)
            .Select(i => (object?)new byte[] { (byte)i })
            .ToArray();
        AssertParseError(() => BinaryEncoder.EncodeEvent("evt", eleven));

        // Header attachment count limit boundaries: 10 accepted, 11 rejected by default.
        var defaultReconstructor = new BinaryReconstructor();
        AssertParseError(() => defaultReconstructor.AddText("511-[\"evt\"]"));
        Assert.False(defaultReconstructor.IsReconstructing);
        Assert.Null(defaultReconstructor.AddText("510-[\"evt\"]"));
        Assert.True(defaultReconstructor.IsReconstructing);
        Assert.Equal(10, defaultReconstructor.ExpectedAttachments);
        defaultReconstructor.Reset();

        // Configurable maxAttachments boundary and validation.
        Assert.Throws<ArgumentOutOfRangeException>(() => new BinaryReconstructor(0));
        Assert.Throws<ArgumentOutOfRangeException>(() => new BinaryReconstructor(-1));

        var limited = new BinaryReconstructor(2);
        AssertParseError(() => limited.AddText("53-[\"evt\"]"));
        Assert.False(limited.IsReconstructing);
        Assert.Null(limited.AddText("52-[\"evt\"]"));
        Assert.True(limited.IsReconstructing);
        limited.Reset();

        var twoAttachments = new object?[] { Bytes(1), Bytes(2) };
        var encodedTwo = BinaryEncoder.EncodeEvent("evt", twoAttachments);
        var decodedTwo = BinaryReconstructor.Reconstruct(
            encodedTwo.Header,
            encodedTwo.Attachments,
            maxAttachments: 2);
        AssertDeepEqual(
            new object?[] { "evt", Bytes(1), Bytes(2) },
            decodedTwo.Payload);
        AssertParseError(() => BinaryReconstructor.Reconstruct(
            encodedTwo.Header,
            encodedTwo.Attachments,
            maxAttachments: 1));
    }

    [Fact]
    public void EngineIoWebSocketAndBase64PollingPaths_ReconstructBinaryPackets()
    {
        var bytes1 = Bytes(1, 2, 3);
        var bytes2 = Bytes(4, 5, 6);
        var encoded = BinaryEncoder.EncodeEvent(
            "message",
            new object?[] { bytes1, bytes2 },
            id: 789);

        // WebSocket: Engine.IO text message frame ("4" + Socket.IO header) followed by raw binary frames.
        var textFrame = EngineIoParser.DecodeTextFrame("4" + encoded.Header);
        Assert.Equal(EngineIoPacketType.Message, textFrame.Type);
        Assert.False(textFrame.IsBinary);
        Assert.Equal(encoded.Header, textFrame.Data);

        var wsReconstructor = new BinaryReconstructor();
        Assert.Null(wsReconstructor.Add(textFrame));
        Assert.Null(wsReconstructor.Add(EngineIoParser.DecodeBinaryFrame(bytes1)));
        var wsDecoded = wsReconstructor.Add(EngineIoParser.DecodeBinaryFrame(bytes2));
        Assert.NotNull(wsDecoded);
        Assert.Equal(SocketIoPacketType.Event, wsDecoded!.Type);
        Assert.Equal(789, wsDecoded.Id!.Value);
        AssertDeepEqual(
            new object?[] { "message", bytes1, bytes2 },
            wsDecoded.Payload);

        // HTTP long-polling: Engine.IO payload with text header and base64 "b" binary packets.
        var pollingPayload = EngineIoParser.EncodePayload(new[]
        {
            new EngineIoPacket(EngineIoPacketType.Message, encoded.Header),
            new EngineIoPacket(EngineIoPacketType.Message, bytes1),
            new EngineIoPacket(EngineIoPacketType.Message, bytes2),
        });
        Assert.Contains("\u001eb", pollingPayload);

        var packets = EngineIoParser.DecodePayload(pollingPayload);
        Assert.Equal(3, packets.Count);
        Assert.False(packets[0].IsBinary);
        Assert.True(packets[1].IsBinary);
        Assert.Equal(bytes1, packets[1].BinaryData);

        var pollingReconstructor = new BinaryReconstructor();
        Assert.Null(pollingReconstructor.Add(packets[0]));
        Assert.Null(pollingReconstructor.Add(packets[1]));
        var pollingDecoded = pollingReconstructor.Add(packets[2]);
        Assert.NotNull(pollingDecoded);
        Assert.Equal(SocketIoPacketType.Event, pollingDecoded!.Type);
        Assert.Equal(789, pollingDecoded.Id!.Value);
        AssertDeepEqual(
            new object?[] { "message", bytes1, bytes2 },
            pollingDecoded.Payload);
        Assert.False(pollingReconstructor.IsReconstructing);

        // Direct polling base64 frame decode also feeds the reconstructor.
        var base64Frame = EngineIoParser.DecodeTextFrame("b" + Convert.ToBase64String(bytes1));
        Assert.True(base64Frame.IsBinary);
        var directReconstructor = new BinaryReconstructor();
        Assert.Null(directReconstructor.AddText(
            "51-[\"evt\",{\"_placeholder\":true,\"num\":0}]"));
        var directDecoded = directReconstructor.Add(base64Frame);
        Assert.NotNull(directDecoded);
        AssertDeepEqual(new object?[] { "evt", bytes1 }, directDecoded!.Payload);
    }

    [Fact]
    public void Add_NonMessageEngineIoPacket_IsRejected()
    {
        var reconstructor = new BinaryReconstructor();
        Assert.Throws<ArgumentException>(() =>
        {
            reconstructor.Add(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
        });
        Assert.False(reconstructor.IsReconstructing);
    }

    private static byte[] Bytes(params byte[] values) => values;

    private static void AssertParseError(Action action)
    {
        var exception = Assert.Throws<SocketIoParseException>(action);
        Assert.IsAssignableFrom<FormatException>(exception);
        Assert.Equal("parse error", exception.CloseReason);
        Assert.Equal(SocketIoParseException.DefaultCloseReason, exception.CloseReason);
        Assert.False(string.IsNullOrWhiteSpace(exception.Message));
    }

    private static void AssertDeepEqual(object? expected, object? actual)
    {
        Assert.True(
            ProtocolValue.DeepEquals(expected, actual),
            $"Expected {Describe(expected)} but got {Describe(actual)}.");
    }

    private static string Describe(object? value)
    {
        if (value is null)
        {
            return "null";
        }

        if (value is byte[] bytes)
        {
            return $"byte[{string.Join(',', bytes)}]";
        }

        return value is JsonNode node ? node.ToJsonString() : value.ToString() ?? value.GetType().Name;
    }
}
