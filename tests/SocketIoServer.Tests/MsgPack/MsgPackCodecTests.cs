using System.Globalization;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.MsgPack;
using MsgPackCodec = Queeny.Registry.Protocol.MsgPack.MsgPack;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.MsgPack;

[Trait("Category", "MsgPack")]
public sealed class MsgPackCodecTests
{
    [Fact]
    public void PrimitiveFixture_MatchesNotepackBytesForEncodeAndDecode()
    {
        var primitives = MsgPackFixture.Root.GetProperty("notepack").GetProperty("primitives");
        var count = 0;

        foreach (var property in primitives.EnumerateObject())
        {
            count++;
            var entry = property.Value;
            var expectedClr = MsgPackFixture.ToMsgPackClr(entry.GetProperty("value"));
            var fixtureBytes = MsgPackFixture.HexBytes(entry);
            var fixtureHex = MsgPackFixture.Hex(fixtureBytes);

            var decoded = MsgPackCodec.Decode(fixtureBytes);
            if (expectedClr is Dictionary<string, object?>)
            {
                // The fixture normalizes object values with sorted keys; the wire bytes carry the
                // original JavaScript insertion order. Decode, compare unordered, then re-encode to
                // assert the exact wire key order.
                MsgPackFixture.AssertCanonicalEqual(expectedClr, decoded, orderedMaps: false);
                Assert.Equal(fixtureBytes, MsgPackCodec.Encode(decoded));
            }
            else
            {
                var encoded = MsgPackCodec.Encode(expectedClr);
                Assert.Equal(fixtureHex, MsgPackFixture.Hex(encoded));
                Assert.Equal(entry.GetProperty("byteLength").GetInt32(), encoded.Length);
                MsgPackFixture.AssertCanonicalEqual(expectedClr, decoded);
                Assert.Equal(fixtureBytes, MsgPackCodec.Encode(decoded));
            }
        }

        Assert.Equal(32, count);
    }

    [Fact]
    public void MapKeyOrder_MatchesNotepackWireOrder()
    {
        var primitives = MsgPackFixture.Root.GetProperty("notepack").GetProperty("primitives");

        var mapKeyOrder = primitives.GetProperty("mapKeyOrderPreserved");
        var decoded = Assert.IsType<Dictionary<string, object?>>(MsgPackCodec.Decode(MsgPackFixture.HexBytes(mapKeyOrder)));
        Assert.Equal(new[] { "b", "a" }, decoded.Keys.ToArray());
        Assert.Equal(2L, decoded["b"]);
        Assert.Equal(1L, decoded["a"]);
        Assert.Equal(MsgPackFixture.HexBytes(mapKeyOrder), MsgPackCodec.Encode(new Dictionary<string, object?> { ["b"] = 2, ["a"] = 1 }));

        var mapFix = primitives.GetProperty("mapFix");
        var decodedFix = Assert.IsType<Dictionary<string, object?>>(MsgPackCodec.Decode(MsgPackFixture.HexBytes(mapFix)));
        Assert.Equal(new[] { "a", "rooms" }, decodedFix.Keys.ToArray());
        Assert.Equal(
            MsgPackFixture.HexBytes(mapFix),
            MsgPackCodec.Encode(new Dictionary<string, object?> { ["a"] = 1, ["rooms"] = Array.Empty<object?>() }));

        var map16 = primitives.GetProperty("map16");
        var decodedMap16 = Assert.IsType<Dictionary<string, object?>>(MsgPackCodec.Decode(MsgPackFixture.HexBytes(map16)));
        Assert.Equal(Enumerable.Range(0, 16).Select(index => $"k{index}").ToArray(), decodedMap16.Keys.ToArray());
        Assert.Equal(MsgPackFixture.HexBytes(map16), MsgPackCodec.Encode(decodedMap16));
    }

    [Fact]
    public void IntegerEncoding_UsesMinimalSignedAndUnsignedWidths()
    {
        var cases = new (object Value, string Hex)[]
        {
            (0L, "00"),
            (127L, "7f"),
            (128L, "cc80"),
            (255L, "ccff"),
            (256L, "cd0100"),
            (65535L, "cdffff"),
            (65536L, "ce00010000"),
            (uint.MaxValue, "ceffffffff"),
            (4294967296L, "cf0000000100000000"),
            (long.MaxValue, "cf7fffffffffffffff"),
            (-1L, "ff"),
            (-32L, "e0"),
            (-33L, "d0df"),
            (-128L, "d080"),
            (-129L, "d1ff7f"),
            (-32768L, "d18000"),
            (-32769L, "d2ffff7fff"),
            (int.MinValue, "d280000000"),
            (-2147483649L, "d3ffffffff7fffffff"),
            (long.MinValue, "d38000000000000000"),
            (ulong.MaxValue, "cfffffffffffffffff"),
            ((byte)200, "ccc8"),
            ((short)-300, "d1fed4"),
            (4000000000u, "ceee6b2800"),
        };

        foreach (var (value, expectedHex) in cases)
        {
            var encoded = MsgPackCodec.Encode(value);
            Assert.Equal(expectedHex, MsgPackFixture.Hex(encoded));

            var decoded = MsgPackCodec.Decode(encoded);
            if (value is ulong ulongValue && ulongValue > long.MaxValue)
            {
                Assert.Equal(ulongValue, Assert.IsType<ulong>(decoded));
            }
            else
            {
                var expectedLong = Convert.ToInt64(value, CultureInfo.InvariantCulture);
                Assert.Equal(expectedLong, Assert.IsType<long>(decoded));
            }
        }
    }

    [Fact]
    public void FloatAndDouble_AlwaysEncodeAsFloat64()
    {
        var cases = new (object Value, double Expected, string Hex)[]
        {
            (1.5d, 1.5d, "cb3ff8000000000000"),
            (-0.25d, -0.25d, "cbbfd0000000000000"),
            (1.5f, 1.5d, "cb3ff8000000000000"),
        };

        foreach (var (value, expected, expectedHex) in cases)
        {
            var encoded = MsgPackCodec.Encode(value);
            Assert.Equal(expectedHex, MsgPackFixture.Hex(encoded));
            Assert.Equal(0xcb, encoded[0]);
            Assert.Equal(9, encoded.Length);

            var decoded = Assert.IsType<double>(MsgPackCodec.Decode(encoded));
            Assert.Equal(expected, decoded);
        }
    }

    [Fact]
    public void DateTimestamps_MatchNotepackObservedBytesAndDecode()
    {
        var cases = new (DateTimeOffset Value, string Hex)[]
        {
            (new DateTimeOffset(1970, 1, 1, 0, 0, 0, TimeSpan.Zero), "d6ff00000000"),
            (new DateTimeOffset(2026, 12, 18, 0, 0, 0, TimeSpan.Zero), "d6ff6b247780"),
            (new DateTimeOffset(2026, 12, 18, 0, 0, 0, 123, TimeSpan.Zero), "d7ff1d5353006b247780"),
            (new DateTimeOffset(1969, 12, 31, 23, 59, 59, TimeSpan.Zero), "c70cff00000000ffffffffffffffff"),
            (new DateTimeOffset(1969, 12, 31, 23, 59, 59, 500, TimeSpan.Zero), "c70cff1dcd6500ffffffffffffffff"),
        };

        foreach (var (value, expectedHex) in cases)
        {
            var encoded = MsgPackCodec.Encode(value);
            Assert.Equal(expectedHex, MsgPackFixture.Hex(encoded));

            var decoded = Assert.IsType<DateTimeOffset>(MsgPackCodec.Decode(encoded));
            Assert.Equal(value, decoded);
            Assert.Equal(encoded, MsgPackCodec.Encode(decoded));
        }

        // DateTime is converted deterministically to the same UTC instant.
        var utcDateTime = new DateTime(2026, 12, 18, 0, 0, 0, DateTimeKind.Utc);
        Assert.Equal("d6ff6b247780", MsgPackFixture.Hex(MsgPackCodec.Encode(utcDateTime)));
        var offsetDateTime = new DateTimeOffset(2026, 12, 18, 2, 0, 0, TimeSpan.FromHours(2));
        Assert.Equal("d6ff6b247780", MsgPackFixture.Hex(MsgPackCodec.Encode(offsetDateTime)));
    }

    [Fact]
    public void Decoder_RejectsInvalidTrailingAndMalformedBytesWithFormatException()
    {
        var invalidPayloads = new[]
        {
            "",
            "c1",
            "0000",
            "9001",
            "cc",
            "cd01",
            "cb000102",
            "a1",
            "91",
            "81",
            "81a161",
            "c40201",
            "c50100",
            "c6ffffffff",
            "ddffffffff",
            "de0001",
            "dfffffffff",
            "810102",
            "d0",
            "d300000000",
            "d8ff00000000000000000000000000000000",
            "c70cff000000007fffffffffffffffff",
        };

        foreach (var hex in invalidPayloads)
        {
            var bytes = Convert.FromHexString(hex);
            Assert.Throws<FormatException>(() => MsgPackCodec.Decode(bytes));
            // A failed decode must leave the codec usable and deterministic.
            Assert.Throws<FormatException>(() => MsgPackCodec.Decode(bytes));
        }

        Assert.Equal(1L, MsgPackCodec.Decode(new byte[] { 0x01 }));
    }

    [Fact]
    public void Decoder_RejectsExcessiveNestingWithFormatException()
    {
        var deep = new byte[601];
        Array.Fill(deep, (byte)0x91);
        deep[^1] = 0x00;

        Assert.Throws<FormatException>(() => MsgPackCodec.Decode(deep));

        var shallow = new byte[101];
        Array.Fill(shallow, (byte)0x91);
        shallow[^1] = 0x00;
        var decoded = MsgPackCodec.Decode(shallow);
        Assert.NotNull(decoded);
    }

    [Fact]
    public void Encoder_RejectsUnsupportedTypesWithClearNotSupportedException()
    {
        var ex = Assert.Throws<NotSupportedException>(() => MsgPackCodec.Encode(new object()));
        Assert.Contains(typeof(object).FullName!, ex.Message);
        Assert.Throws<NotSupportedException>(() => MsgPackCodec.Encode(Guid.NewGuid()));
        Assert.Throws<NotSupportedException>(() => MsgPackCodec.Encode(new Dictionary<int, string> { [1] = "x" }));
        Assert.Equal("82a16101a162a178", MsgPackFixture.Hex(MsgPackCodec.Encode(new Dictionary<string, object?> { ["a"] = 1, ["b"] = "x" })));
        Assert.Equal("81a161a178", MsgPackFixture.Hex(MsgPackCodec.Encode(new Dictionary<string, string> { ["a"] = "x" })));
    }

    [Fact]
    public void RawOptsFixture_MatchesBytesAndDecodes()
    {
        var rawOptsEntries = MsgPackFixture.Root.GetProperty("notepack").GetProperty("rawOpts");

        foreach (var entryProperty in rawOptsEntries.EnumerateObject())
        {
            var entry = entryProperty.Value;
            var value = Assert.IsType<Dictionary<string, object?>>(MsgPackFixture.ToMsgPackClr(entry.GetProperty("value")));
            var fixtureBytes = MsgPackFixture.HexBytes(entry);
            var fixtureHex = MsgPackFixture.Hex(fixtureBytes);

            var opts = RawOpts.FromValue(value);
            var encoded = MsgPackCodec.Encode(opts.ToValue());
            Assert.Equal(fixtureHex, MsgPackFixture.Hex(encoded));
            Assert.Equal(entry.GetProperty("byteLength").GetInt32(), encoded.Length);

            var decodedMap = Assert.IsType<Dictionary<string, object?>>(MsgPackCodec.Decode(fixtureBytes));
            var decoded = RawOpts.FromValue(decodedMap);
            Assert.True(ProtocolValue.DeepEquals(value, decoded.ToValue()));
            Assert.Equal(fixtureBytes, MsgPackCodec.Encode(decoded.ToValue()));
        }
    }

    [Fact]
    public void BroadcastPayloadAndRequestEnvelopeFixtures_MatchBytesAndDecode()
    {
        var broadcastPayload = MsgPackFixture.Root.GetProperty("broadcastPayload");
        foreach (var caseName in new[] { "multiRoomDedupedExcept", "singleRoom" })
        {
            var payloadEntry = broadcastPayload.GetProperty(caseName).GetProperty("payload");
            var fixtureBytes = MsgPackFixture.HexBytes(payloadEntry);
            var fixtureHex = MsgPackFixture.Hex(fixtureBytes);
            var value = Assert.IsType<object?[]>(MsgPackFixture.ToMsgPackClr(payloadEntry.GetProperty("value")));

            var payload = MsgPayload.FromValue(value);
            Assert.Equal(fixtureHex, MsgPackFixture.Hex(MsgPackCodec.Encode(payload.ToValue())));
            Assert.Equal(payloadEntry.GetProperty("byteLength").GetInt32(), fixtureBytes.Length);

            var decoded = MsgPayload.Decode(fixtureBytes);
            Assert.True(ProtocolValue.DeepEquals(value, decoded.ToValue()));
            Assert.Equal(fixtureBytes, decoded.Encode());
        }

        var requestTypes = MsgPackFixture.Root.GetProperty("requestTypes");
        var type7 = requestTypes.GetProperty("7").GetProperty("request");
        var type7Bytes = MsgPackFixture.HexBytes(type7);
        var type7Value = Assert.IsType<Dictionary<string, object?>>(MsgPackFixture.ToMsgPackClr(type7.GetProperty("value")));
        var request = BroadcastRequest.FromValue(type7Value);
        Assert.Equal(MsgPackFixture.Hex(type7Bytes), MsgPackFixture.Hex(request.Encode()));
        var decodedRequest = BroadcastRequest.Decode(type7Bytes);
        Assert.True(ProtocolValue.DeepEquals(type7Value, decodedRequest.ToValue()));

        var type9 = requestTypes.GetProperty("9").GetProperty("response");
        var type9Bytes = MsgPackFixture.HexBytes(type9);
        var type9Value = Assert.IsType<Dictionary<string, object?>>(MsgPackFixture.ToMsgPackClr(type9.GetProperty("value")));
        var ack = BroadcastAck.FromValue(type9Value);
        Assert.Equal(MsgPackFixture.Hex(type9Bytes), MsgPackFixture.Hex(ack.Encode()));
        var decodedAck = BroadcastAck.Decode(type9Bytes);
        Assert.True(ProtocolValue.DeepEquals(type9Value, decodedAck.ToValue()));
    }
}
