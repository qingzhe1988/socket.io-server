using System.Reflection;
using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoCodec")]
public sealed class SocketIoCodecTests
{
    public static IEnumerable<object?[]> ValidWireVectors()
    {
        // Reference wire strings: socket.io-parser@4.2.7 decodeString/encodeAsString and the
        // vendored official Socket.IO v5 protocol suite (Engine.IO "4" prefix removed).
        yield return new object?[]
        {
            "0", SocketIoPacketType.Connect, "/", "", null, 0,
        };
        yield return new object?[]
        {
            "0{\"token\":\"123\"}", SocketIoPacketType.Connect, "/", "{\"token\":\"123\"}", null, 0,
        };
        yield return new object?[]
        {
            "0/custom,{\"token\":\"abc\"}", SocketIoPacketType.Connect, "/custom", "{\"token\":\"abc\"}", null, 0,
        };
        yield return new object?[]
        {
            "0/custom,", SocketIoPacketType.Connect, "/custom", "", null, 0,
        };
        yield return new object?[]
        {
            "1", SocketIoPacketType.Disconnect, "/", "", null, 0,
        };
        yield return new object?[]
        {
            "1/custom,", SocketIoPacketType.Disconnect, "/custom", "", null, 0,
        };
        yield return new object?[]
        {
            "2[\"message\",1,\"2\",{\"3\":[true]}]",
            SocketIoPacketType.Event,
            "/",
            "[\"message\",1,\"2\",{\"3\":[true]}]",
            null,
            0,
        };
        yield return new object?[]
        {
            "2123[\"event\",\"arg\"]",
            SocketIoPacketType.Event,
            "/",
            "[\"event\",\"arg\"]",
            123,
            0,
        };
        yield return new object?[]
        {
            "2/custom,42[\"evt\",{\"a\":1}]",
            SocketIoPacketType.Event,
            "/custom",
            "[\"evt\",{\"a\":1}]",
            42,
            0,
        };
        yield return new object?[]
        {
            "3[]", SocketIoPacketType.Ack, "/", "[]", null, 0,
        };
        yield return new object?[]
        {
            "3456[1,\"2\",{\"3\":[false]}]",
            SocketIoPacketType.Ack,
            "/",
            "[1,\"2\",{\"3\":[false]}]",
            456,
            0,
        };
        yield return new object?[]
        {
            "3/custom,789[\"ok\"]",
            SocketIoPacketType.Ack,
            "/custom",
            "[\"ok\"]",
            789,
            0,
        };
        yield return new object?[]
        {
            "3/custom,0[]",
            SocketIoPacketType.Ack,
            "/custom",
            "[]",
            0,
            0,
        };
        yield return new object?[]
        {
            "30[]", SocketIoPacketType.Ack, "/", "[]", 0, 0,
        };
        yield return new object?[]
        {
            "4\"Invalid namespace\"",
            SocketIoPacketType.ConnectError,
            "/",
            "\"Invalid namespace\"",
            null,
            0,
        };
        yield return new object?[]
        {
            "4/random,{\"message\":\"Invalid namespace\"}",
            SocketIoPacketType.ConnectError,
            "/random",
            "{\"message\":\"Invalid namespace\"}",
            null,
            0,
        };
        yield return new object?[]
        {
            "4{}", SocketIoPacketType.ConnectError, "/", "{}", null, 0,
        };
        yield return new object?[]
        {
            "51-[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            SocketIoPacketType.BinaryEvent,
            "/",
            "[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            null,
            1,
        };
        yield return new object?[]
        {
            "52-[\"message\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            SocketIoPacketType.BinaryEvent,
            "/",
            "[\"message\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            null,
            2,
        };
        yield return new object?[]
        {
            "52-789[\"message-with-ack\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            SocketIoPacketType.BinaryEvent,
            "/",
            "[\"message-with-ack\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            789,
            2,
        };
        yield return new object?[]
        {
            "52-/custom,789[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            SocketIoPacketType.BinaryEvent,
            "/custom",
            "[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            789,
            2,
        };
        yield return new object?[]
        {
            "61-[{\"_placeholder\":true,\"num\":0}]",
            SocketIoPacketType.BinaryAck,
            "/",
            "[{\"_placeholder\":true,\"num\":0}]",
            null,
            1,
        };
        yield return new object?[]
        {
            "62-789[{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            SocketIoPacketType.BinaryAck,
            "/",
            "[{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
            789,
            2,
        };
        yield return new object?[]
        {
            "62-/custom,789[{\"_placeholder\":true,\"num\":0}]",
            SocketIoPacketType.BinaryAck,
            "/custom",
            "[{\"_placeholder\":true,\"num\":0}]",
            789,
            2,
        };
        yield return new object?[]
        {
            "510-[\"evt\"]",
            SocketIoPacketType.BinaryEvent,
            "/",
            "[\"evt\"]",
            null,
            10,
        };
    }

    [Theory]
    [MemberData(nameof(ValidWireVectors))]
    public void AllPacketTypes_EncodeDecodeDifferential(
        string wire,
        SocketIoPacketType expectedType,
        string expectedNamespace,
        string expectedData,
        int? expectedId,
        int expectedAttachments)
    {
        var decoded = SocketIoParser.Decode(wire);

        Assert.Equal(expectedType, decoded.Type);
        Assert.Equal(expectedNamespace, decoded.Namespace);
        Assert.Equal(expectedData, decoded.Data);
        Assert.Equal(expectedId, decoded.Id);
        Assert.Equal(expectedAttachments, decoded.Attachments);
        Assert.Equal(wire, decoded.Encode());
        Assert.Equal(wire, SocketIoParser.Encode(decoded));

        var constructed = new SocketIoPacket(
            expectedType,
            expectedNamespace,
            expectedData,
            expectedId,
            expectedAttachments);
        Assert.Equal(wire, constructed.Encode());
        Assert.Equal(decoded, SocketIoPacket.Decode(wire));
    }

    [Fact]
    public void NodeFixture_ConnPacketEventPayload_MatchesCodec()
    {
        using var document = JsonDocument.Parse(
            File.ReadAllText(FindRepoFile("tests/interop/fixtures/node-behavior.json")));
        var fixtureWire = document.RootElement
            .GetProperty("socketIo")
            .GetProperty("connPacket")
            .GetProperty("firstMessagePacket")
            .GetProperty("data")
            .GetString();

        Assert.Equal("2[\"probe\",\"hi\"]", fixtureWire);

        var constructed = new SocketIoPacket(
            SocketIoPacketType.Event,
            "/",
            "[\"probe\",\"hi\"]",
            null,
            0);
        Assert.Equal(fixtureWire, constructed.Encode());

        var decoded = SocketIoPacket.Decode(fixtureWire!);
        Assert.Equal(SocketIoPacketType.Event, decoded.Type);
        Assert.Equal("/", decoded.Namespace);
        Assert.Equal("[\"probe\",\"hi\"]", decoded.Data);
        Assert.Null(decoded.Id);
        Assert.Equal(0, decoded.Attachments);

        var payload = Assert.IsType<JsonArray>(JsonNode.Parse(decoded.Data));
        Assert.Equal(2, payload.Count);
        Assert.Equal("probe", payload[0]!.GetValue<string>());
        Assert.Equal("hi", payload[1]!.GetValue<string>());
    }

    [Fact]
    public void AttachmentCount_IsEncodedImmediatelyAfterType_BeforeNamespaceAndId()
    {
        var vectors = new[]
        {
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryEvent,
                    "/",
                    "[\"evt\"]",
                    null,
                    2),
                "52-[\"evt\"]"),
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryEvent,
                    "/",
                    "[\"evt\"]",
                    0,
                    2),
                "52-0[\"evt\"]"),
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryEvent,
                    "/custom",
                    "[\"evt\"]",
                    null,
                    2),
                "52-/custom,[\"evt\"]"),
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryEvent,
                    "/custom",
                    "[\"evt\"]",
                    789,
                    2),
                "52-/custom,789[\"evt\"]"),
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryAck,
                    "/admin",
                    "[]",
                    42,
                    1),
                "61-/admin,42[]"),
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryAck,
                    "/",
                    "[1,2]",
                    null,
                    3),
                "63-[1,2]"),
            (
                new SocketIoPacket(
                    SocketIoPacketType.BinaryEvent,
                    "/",
                    "[\"evt\"]",
                    7,
                    3),
                "53-7[\"evt\"]"),
        };

        foreach (var (packet, expectedWire) in vectors)
        {
            Assert.Equal(expectedWire, packet.Encode());

            var decoded = SocketIoParser.Decode(expectedWire);
            Assert.Equal(packet.Type, decoded.Type);
            Assert.Equal(packet.Namespace, decoded.Namespace);
            Assert.Equal(packet.Data, decoded.Data);
            Assert.Equal(packet.Id, decoded.Id);
            Assert.Equal(packet.Attachments, decoded.Attachments);
            Assert.Equal(expectedWire, decoded.Encode());
        }

        // Legacy codec wrote the ack id before the attachment count; that wire form is invalid.
        AssertParseError("2162-[\"evt\"]");
        AssertParseError("2/custom,7892-[\"evt\"]");
        AssertParseError("51-[\"evt\"]extra");
        AssertParseError("5-[\"evt\"]");
        AssertParseError("50-[\"evt\"]");
        AssertParseError("5x-[\"evt\"]");
        AssertParseError("52[\"evt\"]");
    }

    [Fact]
    public void NamespaceParsingAndValidation_MatchBoundaryRules()
    {
        Assert.True(SocketIoParser.IsValidNamespace("/"));
        Assert.True(SocketIoParser.IsValidNamespace("/custom"));
        Assert.True(SocketIoParser.IsValidNamespace("/socket.io"));
        Assert.True(SocketIoParser.IsValidNamespace("/a/b"));
        Assert.True(SocketIoParser.IsValidNamespace("/SDTU"));

        Assert.False(SocketIoParser.IsValidNamespace(null));
        Assert.False(SocketIoParser.IsValidNamespace(string.Empty));
        Assert.False(SocketIoParser.IsValidNamespace("custom"));
        Assert.False(SocketIoParser.IsValidNamespace("/a,b"));
        Assert.False(SocketIoParser.IsValidNamespace("/nsp,"));

        var rootWithComma = SocketIoParser.Decode("0/,{\"a\": 1}");
        Assert.Equal(SocketIoPacketType.Connect, rootWithComma.Type);
        Assert.Equal("/", rootWithComma.Namespace);
        Assert.Equal("{\"a\":1}", rootWithComma.Data);
        Assert.Equal("0{\"a\":1}", rootWithComma.Encode());

        var noCommaTerminalNamespace = SocketIoParser.Decode("0/random");
        Assert.Equal("/random", noCommaTerminalNamespace.Namespace);
        Assert.Equal(string.Empty, noCommaTerminalNamespace.Data);
        Assert.Null(noCommaTerminalNamespace.Id);
        // Node's encodeAsString always emits the namespace comma delimiter.
        Assert.Equal("0/random,", noCommaTerminalNamespace.Encode());

        var namespacedEvent = SocketIoParser.Decode("2/custom,7[\"evt\"]");
        Assert.Equal("/custom", namespacedEvent.Namespace);
        Assert.Equal(7, namespacedEvent.Id);
        Assert.Equal("[\"evt\"]", namespacedEvent.Data);

        foreach (var invalidNamespace in new[] { string.Empty, "custom", "/a,b", "/nsp," })
        {
            var packet = new SocketIoPacket(
                SocketIoPacketType.Event,
                invalidNamespace,
                "[\"evt\"]",
                null,
                0);
            AssertParseError(() => packet.Encode());
        }

        AssertParseError(() => new SocketIoPacket(
            SocketIoPacketType.Event,
            null!,
            "[\"evt\"]",
            null,
            0).Encode());

        AssertParseError("2/custom[\"evt\"]");
        AssertParseError("2/custom,b[\"evt\"]");
        AssertParseError("0admin");
    }

    [Fact]
    public void PayloadValidationMatrix_AcceptsStrictValidShapes()
    {
        var valid = new[]
        {
            "0",
            "0{}",
            "0{\"token\":\"123\"}",
            "0/custom,{}",
            "1",
            "1/custom,",
            "4\"oops\"",
            "4{\"message\":\"bad\"}",
            "4/random,{\"message\":\"Invalid namespace\",\"data\":{\"code\":1}}",
            "2[\"evt\"]",
            "2[\"evt\",1,null,{\"a\":[true]}]",
            "2[0,\"number-event\"]",
            "3[]",
            "30[]",
            "3/custom,7[1,\"2\"]",
            "51-[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            "61-[]",
            "62-/custom,7[{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1}]",
        };

        foreach (var wire in valid)
        {
            var packet = SocketIoParser.Decode(wire);
            Assert.Equal((SocketIoPacketType)(wire[0] - '0'), packet.Type);
            Assert.Equal(wire, packet.Encode());
        }
    }

    [Fact]
    public void PayloadValidationMatrix_RejectsMalformedJsonAndWrongPayloadShapes()
    {
        var invalid = new[]
        {
            // CONNECT: absent or a JSON object only.
            "0[]",
            "0null",
            "0\"x\"",
            "0true",
            "0{",
            "0{\"a\":}",
            // DISCONNECT: payload must be absent.
            "1{}",
            "1null",
            "1[]",
            "1\"x\"",
            "1/custom,{}",
            "11{}",
            // CONNECT_ERROR: JSON string or object only.
            "4",
            "4[]",
            "4null",
            "4123",
            "4true",
            "4{",
            // EVENT: non-empty array with a number or non-reserved string event name.
            "2",
            "2{}",
            "2[]",
            "2null",
            "2\"evt\"",
            "2[null]",
            "2[true]",
            "2[false]",
            "2[{}]",
            "2[[\"x\"]]",
            "2[\"evt\",]",
            "2[\"evt\"",
            "2[\"evt\"]x",
            "2[\"connect\"]",
            "2[\"connect_error\"]",
            "2[\"disconnect\"]",
            "2[\"disconnecting\"]",
            "2[\"newListener\"]",
            "2[\"removeListener\"]",
            // ACK: any JSON array (including []), payload required.
            "3",
            "3{}",
            "3null",
            "3\"ok\"",
            "3true",
            "3123",
            "3[1",
            "3[1,]",
            // BINARY_EVENT: attachment count + non-empty event array.
            "51-{}",
            "51-null",
            "51-[]",
            "51-[\"evt\"]extra",
            "51-[\"disconnect\"]",
            // BINARY_ACK: attachment count + JSON array.
            "61-{}",
            "61-null",
            "61-\"x\"",
            "61-123",
            "61-",
            "61-[",
        };

        foreach (var wire in invalid)
        {
            AssertParseError(wire);
        }

        var invalidPackets = new[]
        {
            new SocketIoPacket(SocketIoPacketType.Connect, "/", "[]", null, 0),
            new SocketIoPacket(SocketIoPacketType.Disconnect, "/", "{}", null, 0),
            new SocketIoPacket(SocketIoPacketType.Event, "/", "{}", null, 0),
            new SocketIoPacket(SocketIoPacketType.Event, "/", "[]", null, 0),
            new SocketIoPacket(SocketIoPacketType.Ack, "/", "{}", null, 0),
            new SocketIoPacket(SocketIoPacketType.ConnectError, "/", "[]", null, 0),
            new SocketIoPacket(SocketIoPacketType.BinaryEvent, "/", "[\"evt\"]", null, 0),
            new SocketIoPacket(SocketIoPacketType.BinaryAck, "/", "[]", null, 0),
            new SocketIoPacket(SocketIoPacketType.Event, "/", "[\"evt\"]", null, 1),
            new SocketIoPacket(SocketIoPacketType.BinaryEvent, "/", "[\"evt\"]", null, 11),
            new SocketIoPacket(SocketIoPacketType.Ack, "/", null!, null, 0),
        };

        foreach (var packet in invalidPackets)
        {
            AssertParseError(() => packet.Encode());
        }
    }

    [Fact]
    public void MalformedInputs_ThrowTypedParseErrorWithCloseReason()
    {
        var malformed = new[]
        {
            string.Empty,
            " ",
            "\t",
            "7",
            "8",
            "9",
            "!",
            "a",
            "abc",
            "0abc",
            "2abc[\"message-with-ack\",1,\"2\",{\"3\":[false]}]",
            "3abc[]",
            "4abc",
            "40",
            "5",
            "5-",
            "50-[\"evt\"]",
            "5x-[\"evt\"]",
            "511-[\"evt\"]",
            "50000000000000000000-[\"evt\"]",
            "3/custom,abc[]",
            "399999999999999999999[\"evt\"]",
            "2[\"evt\"]{}",
        };

        foreach (var raw in malformed)
        {
            AssertParseError(raw);
            AssertParseError(() => SocketIoPacket.Decode(raw));
        }

        Assert.Throws<ArgumentNullException>(() => SocketIoParser.Decode(null!));
        Assert.Throws<ArgumentNullException>(() => SocketIoPacket.Decode(null!));
        Assert.Throws<ArgumentNullException>(() => SocketIoParser.Encode(null!));
        Assert.Throws<ArgumentOutOfRangeException>(() => SocketIoParser.Decode("0", 0));
        Assert.Throws<ArgumentOutOfRangeException>(() => SocketIoParser.Decode("0", -1));
    }

    [Fact]
    public void MaxAttachments_DefaultTen_AndConfigurableBoundary()
    {
        var ten = SocketIoParser.Decode("510-[\"evt\"]");
        Assert.Equal(10, ten.Attachments);

        AssertParseError("511-[\"evt\"]");

        var eleven = SocketIoParser.Decode("511-[\"evt\"]", 11);
        Assert.Equal(11, eleven.Attachments);

        AssertParseError(() => SocketIoParser.Decode("510-[\"evt\"]", 9));
    }

    [Fact]
    public void JsonPayload_IsCanonicalizedWithNodeCompatibleEscapingAndKeyOrder()
    {
        var decoded = SocketIoParser.Decode("2[\"evt\", {\"b\": 2, \"a\": [1, 2]}]");
        Assert.Equal("2[\"evt\",{\"b\":2,\"a\":[1,2]}]", decoded.Encode());

        var unicode = SocketIoParser.Decode("2[\"evt\",\"héllo-世界\",\"<tag>&\"]");
        Assert.Equal("2[\"evt\",\"héllo-世界\",\"<tag>&\"]", unicode.Encode());

        var connectError = SocketIoParser.Decode("4\"oops\"");
        Assert.Equal("4\"oops\"", connectError.Encode());

        var whitespace = SocketIoParser.Decode("0{ \"token\" : \"123\" }");
        Assert.Equal("0{\"token\":\"123\"}", whitespace.Encode());
    }

    [Fact]
    public void EmptyAck_DecodesToEmptyJsonArray()
    {
        var packet = SocketIoPacket.Decode("3123[]");

        Assert.Equal(SocketIoPacketType.Ack, packet.Type);
        Assert.Equal(123, packet.Id);
        Assert.Equal("[]", packet.Data);

        var payload = Assert.IsType<JsonArray>(JsonNode.Parse(packet.Data));
        Assert.Empty(payload);

        Assert.Equal("3123[]", packet.Encode());
        Assert.Equal(5, SocketIoParser.ProtocolVersion);
    }

    [Fact]
    public async Task LegacySession_EmptyAckPacket_ResolvesPendingOutboundAck()
    {
        var session = new SocketIoConnectionSession(null!);
        var registryField = typeof(SocketIoConnectionSession).GetField(
            "_outboundAckRegistry",
            BindingFlags.Instance | BindingFlags.NonPublic);
        var registry = Assert.IsType<AckRegistry>(registryField!.GetValue(session));

        object[]? receivedArgs = null;
        registry.Register(0, args =>
        {
            receivedArgs = args;
            return Task.CompletedTask;
        });
        Assert.Equal(1, session.PendingAckCount);

        var emptyAck = SocketIoParser.Decode("30[]");
        await session.HandlePacketAsync(emptyAck);

        Assert.Equal(0, session.PendingAckCount);
        Assert.NotNull(receivedArgs);
        Assert.Empty(receivedArgs!);
    }

    private static void AssertParseError(string raw)
    {
        var exception = Assert.Throws<SocketIoParseException>(() => SocketIoParser.Decode(raw));
        Assert.IsAssignableFrom<FormatException>(exception);
        Assert.Equal("parse error", exception.CloseReason);
        Assert.Equal("parse error", SocketIoParser.ParseErrorCloseReason);
        Assert.False(string.IsNullOrWhiteSpace(exception.Message));

        var legacyException = Assert.Throws<SocketIoParseException>(() => SocketIoPacket.Decode(raw));
        Assert.Equal(exception.CloseReason, legacyException.CloseReason);
    }

    private static void AssertParseError(Action action)
    {
        var exception = Assert.Throws<SocketIoParseException>(action);
        Assert.IsAssignableFrom<FormatException>(exception);
        Assert.Equal("parse error", exception.CloseReason);
        Assert.False(string.IsNullOrWhiteSpace(exception.Message));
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
