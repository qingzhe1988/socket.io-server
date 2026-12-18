using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.ValueModel;

[Trait("Category", "ValueModel")]
public sealed class ProtocolValueTests
{
    [Fact]
    public void NestedJsonBinaryPayload_RoundTripsThroughJsonAttachmentsAndMsgPack()
    {
        var original = new Dictionary<string, object?>
        {
            ["id"] = "device-7",
            ["adapters"] = new object?[]
            {
                new Dictionary<string, object?> { ["name"] = "websocket", ["port"] = 8080 },
                new Dictionary<string, object?> { ["name"] = "polling", ["port"] = 80 },
            },
            ["data"] = new byte[] { 0, 1, 2, 127, 128, 255 },
        };

        // JsonNode <-> CLR dictionary/array
        var node = ProtocolValue.ToJsonWithAttachments(original, out var attachments);
        Assert.NotNull(node);
        var json = ProtocolValue.ToJsonString(node);
        Assert.Equal(
            "{\"id\":\"device-7\",\"adapters\":[{\"name\":\"websocket\",\"port\":8080},{\"name\":\"polling\",\"port\":80}],\"data\":{\"_placeholder\":true,\"num\":0}}",
            json);
        Assert.Single(attachments);
        Assert.Equal(new byte[] { 0, 1, 2, 127, 128, 255 }, attachments[0]);
        Assert.NotSame(original["data"], attachments[0]);

        var reconstructed = ProtocolValue.ReconstructAttachments(node, attachments);
        Assert.True(ProtocolValue.DeepEquals(original, reconstructed));
        var reconstructedDict = Assert.IsType<Dictionary<string, object?>>(reconstructed);
        var reconstructedData = Assert.IsType<byte[]>(reconstructedDict["data"]);
        Assert.Equal(new byte[] { 0, 1, 2, 127, 128, 255 }, reconstructedData);
        Assert.NotSame(attachments[0], reconstructedData);

        // MsgPack adapter value round-trip (existing codec untouched)
        var msgPackValue = ProtocolValue.ToMsgPackValue(original);
        var decoded = Queeny.Registry.Protocol.MsgPack.MsgPack.Decode(
            Queeny.Registry.Protocol.MsgPack.MsgPack.Encode(msgPackValue));
        var fromMsgPack = ProtocolValue.FromMsgPackValue(decoded);
        Assert.True(ProtocolValue.DeepEquals(original, fromMsgPack));

        // Direct JSON conversion cannot silently encode or drop binary values.
        Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonNode(original));
    }

    [Fact]
    public void JsonNodeConversions_PreserveNullBoolStringArraysAndObjects()
    {
        var clr = new Dictionary<string, object?>
        {
            ["n"] = null,
            ["t"] = true,
            ["f"] = false,
            ["s"] = "hello",
            ["arr"] = new object?[] { null, 1, "x", true },
            ["obj"] = new Dictionary<string, object?> { ["k"] = "v" },
        };

        var node = ProtocolValue.ToJsonNode(clr);
        Assert.IsType<JsonObject>(node);
        Assert.Equal(
            "{\"n\":null,\"t\":true,\"f\":false,\"s\":\"hello\",\"arr\":[null,1,\"x\",true],\"obj\":{\"k\":\"v\"}}",
            ProtocolValue.ToJsonString(node));

        var back = ProtocolValue.FromJsonNode(node);
        Assert.True(ProtocolValue.DeepEquals(clr, back));
        Assert.Null(ProtocolValue.FromJsonNode(null));
        Assert.Null(ProtocolValue.ToJsonNode(null));
        Assert.Equal("null", ProtocolValue.ToJsonString(null));
    }

    [Fact]
    public void NumericConversions_PreserveIntLongDoubleDecimalAndUnsignedValues()
    {
        var values = new Dictionary<string, object?>
        {
            ["int"] = 42,
            ["negativeInt"] = -17,
            ["long"] = 9_007_199_254_740_993L,
            ["minLong"] = long.MinValue,
            ["double"] = 0.1d,
            ["decimal"] = 12345678901234567890.12345678m,
            ["byte"] = (byte)7,
            ["sbyte"] = (sbyte)-5,
            ["short"] = (short)1234,
            ["ushort"] = (ushort)65000,
            ["uint"] = 4_000_000_000u,
            ["ulong"] = ulong.MaxValue,
        };

        var node = ProtocolValue.ToJsonNode(values);
        Assert.Equal(
            "{\"int\":42,\"negativeInt\":-17,\"long\":9007199254740993,\"minLong\":-9223372036854775808,\"double\":0.1,\"decimal\":12345678901234567890.12345678,\"byte\":7,\"sbyte\":-5,\"short\":1234,\"ushort\":65000,\"uint\":4000000000,\"ulong\":18446744073709551615}",
            ProtocolValue.ToJsonString(node));

        var back = Assert.IsType<Dictionary<string, object?>>(ProtocolValue.FromJsonNode(node));
        Assert.IsType<int>(back["int"]);
        Assert.IsType<long>(back["long"]);
        Assert.IsType<double>(back["double"]);
        Assert.IsType<decimal>(back["decimal"]);
        Assert.Equal(ulong.MaxValue, Assert.IsType<ulong>(back["ulong"]));
        Assert.True(ProtocolValue.DeepEquals(values, back));
    }

    [Fact]
    public void DecimalToMsgPack_OnlyAllowsLosslessConversions()
    {
        Assert.Equal(1.5d, ProtocolValue.ToMsgPackValue(1.5m));
        Assert.Equal(0.1d, ProtocolValue.ToMsgPackValue(0.1m));

        var ex = Assert.Throws<NotSupportedException>(() => ProtocolValue.ToMsgPackValue(0.1234567890123456789m));
        Assert.Contains("decimal", ex.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void JsonElement_InputsConvertToProtocolValuesAndPreserveSerialization()
    {
        var element = JsonDocument.Parse("{\"a\":1,\"b\":[true,null,\"x\",1.5],\"c\":9007199254740993}").RootElement;

        var clr = Assert.IsType<Dictionary<string, object?>>(ProtocolValue.FromJsonElement(element));
        Assert.Equal(1L, clr["a"]);
        Assert.Equal(9007199254740993L, clr["c"]);
        var array = Assert.IsType<object?[]>(clr["b"]);
        Assert.Equal(new object?[] { true, null, "x", 1.5m }, array);

        var node = ProtocolValue.ToJsonNode(new Dictionary<string, object?> { ["el"] = element });
        Assert.Equal("{\"el\":{\"a\":1,\"b\":[true,null,\"x\",1.5],\"c\":9007199254740993}}", ProtocolValue.ToJsonString(node));

        Assert.Equal("{\"a\":1,\"b\":[true,null,\"x\",1.5],\"c\":9007199254740993}", ProtocolValue.ToJsonString(element));

        var roundTrip = ProtocolValue.ToJsonElement(clr);
        Assert.Equal(JsonValueKind.Object, roundTrip.ValueKind);
        Assert.True(ProtocolValue.DeepEquals(clr, ProtocolValue.FromJsonElement(roundTrip)));
    }

    [Fact]
    public void JsonElement_UndefinedThrowsExplicitArgumentException()
    {
        Assert.Throws<ArgumentException>(() => ProtocolValue.FromJsonElement(default));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(default(JsonElement)));
    }

    [Fact]
    public void Serialization_MatchesJsonNodeToJsonString()
    {
        var node = JsonNode.Parse("{\"a\":[1,2.5,true,null,\"x\"],\"b\":{\"c\":1}}")!;

        Assert.Equal(node.ToJsonString(), ProtocolValue.ToJsonString(node));
        Assert.Equal("[1,2,3]", ProtocolValue.ToJsonString(new[] { 1, 2, 3 }));
        Assert.Equal("{\"x\":\"y\"}", ProtocolValue.ToJsonString(new Dictionary<string, object?> { ["x"] = "y" }));

        var parsed = ProtocolValue.ParseJsonNode("{\"a\":1}");
        Assert.NotNull(parsed);
        Assert.Equal("{\"a\":1}", parsed!.ToJsonString());
        Assert.True(ProtocolValue.DeepEquals(parsed, ProtocolValue.FromJsonString("{\"a\":1}")));
        Assert.Null(ProtocolValue.FromJsonString("null"));
        Assert.ThrowsAny<JsonException>(() => ProtocolValue.ParseJsonNode("{not-json"));
    }

    [Fact]
    public void JsonObjectAndDictionaryHelpers_RoundTripWithoutAliasing()
    {
        var source = new Dictionary<string, object?>
        {
            ["role"] = "local",
            ["n"] = 1,
            ["nested"] = new Dictionary<string, object?> { ["ok"] = true },
        };

        var jsonObject = ProtocolValue.ToJsonObject(source);
        Assert.IsType<JsonObject>(jsonObject);
        Assert.Equal("{\"role\":\"local\",\"n\":1,\"nested\":{\"ok\":true}}", jsonObject.ToJsonString());

        source["role"] = "changed";
        ((Dictionary<string, object?>)source["nested"]!)["ok"] = false;
        Assert.Equal("{\"role\":\"local\",\"n\":1,\"nested\":{\"ok\":true}}", jsonObject.ToJsonString());

        var dictionary = ProtocolValue.ToDictionary(jsonObject);
        Assert.Equal("local", dictionary["role"]);
        Assert.True(ProtocolValue.DeepEquals(jsonObject, dictionary));

        var fromJsonObject = ProtocolValue.FromJsonObject(jsonObject);
        Assert.Equal("local", fromJsonObject["role"]);
        jsonObject["role"] = "mutated";
        Assert.Equal("local", fromJsonObject["role"]);

        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonObject(null));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonObject(new[] { 1, 2 }));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToDictionary(null));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToDictionary(new[] { 1, 2 }));
        Assert.Throws<ArgumentNullException>(() => ProtocolValue.FromJsonObject(null!));
    }

    [Fact]
    public void Clone_IsDeepAndIndependentForDictionariesArraysBinaryAndJsonNodes()
    {
        var bytes = new byte[] { 1, 2, 3 };
        var source = new Dictionary<string, object?>
        {
            ["id"] = "a",
            ["list"] = new object?[] { 1, "two", new Dictionary<string, object?> { ["x"] = true } },
            ["data"] = bytes,
        };

        var clone = Assert.IsType<Dictionary<string, object?>>(ProtocolValue.Clone(source));
        Assert.NotSame(source, clone);
        Assert.NotSame(source["data"], clone["data"]);
        Assert.NotSame(source["list"], clone["list"]);
        Assert.True(ProtocolValue.DeepEquals(source, clone));

        bytes[0] = 99;
        ((Dictionary<string, object?>)((object?[])source["list"]!)[2]!)["x"] = false;
        source["id"] = "b";
        Assert.Equal(new byte[] { 1, 2, 3 }, Assert.IsType<byte[]>(clone["data"]));
        Assert.Equal("a", clone["id"]);
        Assert.Equal(true, ((Dictionary<string, object?>)((object?[])clone["list"]!)[2]!)["x"]);

        var node = new JsonObject { ["a"] = new JsonArray(1, 2), ["b"] = "text" };
        var clonedNode = Assert.IsType<JsonObject>(ProtocolValue.Clone(node));
        Assert.NotSame(node, clonedNode);
        Assert.NotSame(node["a"], clonedNode["a"]);
        node["a"]![0] = 9;
        Assert.Equal("[1,2]", clonedNode["a"]!.ToJsonString());

        var element = JsonDocument.Parse("{\"a\":1}").RootElement;
        var clonedElement = (JsonElement)ProtocolValue.Clone(element)!;
        Assert.Equal("{\"a\":1}", clonedElement.GetRawText());
    }

    [Fact]
    public void Clone_OfSharedNonCyclicReferencesSucceeds()
    {
        var shared = new Dictionary<string, object?> { ["v"] = 1 };
        var source = new Dictionary<string, object?> { ["a"] = shared, ["b"] = shared };

        var clone = Assert.IsType<Dictionary<string, object?>>(ProtocolValue.Clone(source));
        Assert.True(ProtocolValue.DeepEquals(source, clone));
    }

    [Fact]
    public void DeepEquals_ComparesJsonAndClrShapesAndNumericValuesTypeAgnostically()
    {
        var node = JsonNode.Parse("{\"a\":1,\"b\":[1,2],\"c\":{\"d\":true}}")!;
        var clr = new Dictionary<string, object?>
        {
            ["c"] = new Dictionary<string, object?> { ["d"] = true },
            ["b"] = new object?[] { 1L, 2.0d },
            ["a"] = 1,
        };

        Assert.True(ProtocolValue.DeepEquals(node, clr));
        Assert.True(ProtocolValue.DeepEquals(1, 1L));
        Assert.True(ProtocolValue.DeepEquals(1, 1.0d));
        Assert.True(ProtocolValue.DeepEquals(1m, 1.0d));
        Assert.False(ProtocolValue.DeepEquals(9_007_199_254_740_993L, 9_007_199_254_740_992d));
        Assert.False(ProtocolValue.DeepEquals("1", 1));
        Assert.False(ProtocolValue.DeepEquals(new object?[] { 1, 2 }, new object?[] { 2, 1 }));
        Assert.True(ProtocolValue.DeepEquals(new byte[] { 1, 2 }, new byte[] { 1, 2 }));
        Assert.False(ProtocolValue.DeepEquals(new byte[] { 1, 2 }, new byte[] { 2, 1 }));
        Assert.True(ProtocolValue.DeepEquals(new Dictionary<string, object?> { ["a"] = null }, new Dictionary<string, object?> { ["a"] = null }));
        Assert.False(ProtocolValue.DeepEquals(new Dictionary<string, object?> { ["a"] = null }, new Dictionary<string, object?>()));
    }

    [Fact]
    public void BinaryAttachments_AreExtractedInDepthFirstOrderAndReconstructed()
    {
        var payload = new Dictionary<string, object?>
        {
            ["adapters"] = new object?[]
            {
                new Dictionary<string, object?> { ["meta"] = new byte[] { 10, 11 } },
                new byte[] { 20, 21, 22 },
            },
            ["data"] = new byte[] { 30, 31 },
        };

        var node = ProtocolValue.ToJsonWithAttachments(payload, out var attachments);

        Assert.Equal(
            "{\"adapters\":[{\"meta\":{\"_placeholder\":true,\"num\":0}},{\"_placeholder\":true,\"num\":1}],\"data\":{\"_placeholder\":true,\"num\":2}}",
            ProtocolValue.ToJsonString(node));
        Assert.Equal(3, attachments.Count);
        Assert.Equal(new byte[] { 10, 11 }, attachments[0]);
        Assert.Equal(new byte[] { 20, 21, 22 }, attachments[1]);
        Assert.Equal(new byte[] { 30, 31 }, attachments[2]);

        // Caller payload was not mutated.
        Assert.Equal(new byte[] { 10, 11 }, ((Dictionary<string, object?>)((object?[])payload["adapters"]!)[0]!)["meta"]);
        Assert.Equal(new byte[] { 20, 21, 22 }, ((object?[])payload["adapters"]!)[1]);

        var reconstructed = ProtocolValue.ReconstructAttachments(node, attachments);
        Assert.True(ProtocolValue.DeepEquals(payload, reconstructed));

        // Shared binary reference becomes two independent placeholders/attachments.
        var shared = new byte[] { 5, 6 };
        var sharedPayload = new Dictionary<string, object?> { ["a"] = shared, ["b"] = shared };
        var sharedNode = ProtocolValue.ToJsonWithAttachments(sharedPayload, out var sharedAttachments);
        Assert.Equal(2, sharedAttachments.Count);
        Assert.Equal("{\"a\":{\"_placeholder\":true,\"num\":0},\"b\":{\"_placeholder\":true,\"num\":1}}", ProtocolValue.ToJsonString(sharedNode));
    }

    [Fact]
    public void ReconstructAttachments_ValidatesPlaceholderShapeAndIndex()
    {
        var badIndex = JsonNode.Parse("{\"_placeholder\":true,\"num\":2}")!;
        var ex = Assert.Throws<ArgumentException>(() => ProtocolValue.ReconstructAttachments(badIndex, new[] { new byte[] { 1 } }));
        Assert.Contains("out of range", ex.Message, StringComparison.OrdinalIgnoreCase);

        var badNum = JsonNode.Parse("{\"_placeholder\":true,\"num\":\"x\"}")!;
        Assert.Throws<ArgumentException>(() => ProtocolValue.ReconstructAttachments(badNum, new[] { new byte[] { 1 } }));

        var negative = JsonNode.Parse("{\"_placeholder\":true,\"num\":-1}")!;
        Assert.Throws<ArgumentException>(() => ProtocolValue.ReconstructAttachments(negative, new[] { new byte[] { 1 } }));

        var notPlaceholder = JsonNode.Parse("{\"_placeholder\":false,\"num\":0}")!;
        var value = ProtocolValue.ReconstructAttachments(notPlaceholder, Array.Empty<byte[]>());
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["_placeholder"] = false, ["num"] = 0L },
            value));

        Assert.Throws<ArgumentNullException>(() => ProtocolValue.ReconstructAttachments(badIndex, null!));
    }

    [Fact]
    public void MsgPackConversions_PreserveNumericAndBinaryValues()
    {
        var msgPackValues = new Dictionary<string, object?>
        {
            ["int"] = 42,
            ["long"] = 9_007_199_254_740_993L,
            ["ulong"] = ulong.MaxValue,
            ["double"] = 0.25d,
            ["bool"] = true,
            ["null"] = null,
            ["str"] = "hello",
            ["bin"] = new byte[] { 1, 2, 3 },
            ["arr"] = new object?[] { 1, "two", false, null },
            ["map"] = new Dictionary<string, object?> { ["k"] = "v" },
        };

        var converted = Assert.IsType<Dictionary<string, object?>>(ProtocolValue.ToMsgPackValue(msgPackValues));
        Assert.IsType<long>(converted["int"]);
        Assert.IsType<long>(converted["long"]);
        Assert.Equal(ulong.MaxValue, Assert.IsType<ulong>(converted["ulong"]));
        Assert.Equal(0.25d, Assert.IsType<double>(converted["double"]));
        Assert.IsType<object?[]>(converted["arr"]);
        Assert.NotSame(msgPackValues["bin"], converted["bin"]);

        var fromMsgPack = ProtocolValue.FromMsgPackValue(converted);
        Assert.True(ProtocolValue.DeepEquals(msgPackValues, fromMsgPack));
        Assert.Throws<NotSupportedException>(() => ProtocolValue.FromMsgPackValue(1.5m));
    }

    [Fact]
    public void CyclicObjects_ThrowExplicitArgumentExceptionWithoutPartialState()
    {
        var dict = new Dictionary<string, object?>();
        dict["self"] = dict;
        var dictEx = Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(dict));
        Assert.Contains("cyclic", dictEx.Message, StringComparison.OrdinalIgnoreCase);

        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonString(dict));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToMsgPackValue(dict));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonWithAttachments(dict, out _));
        Assert.Throws<ArgumentException>(() => ProtocolValue.Clone(dict));
        Assert.Throws<ArgumentException>(() => ProtocolValue.DeepEquals(dict, dict));

        var array = new object?[1];
        array[0] = array;
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(array));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToMsgPackValue(array));
        Assert.Throws<ArgumentException>(() => ProtocolValue.Clone(array));
        Assert.Throws<ArgumentException>(() => ProtocolValue.DeepEquals(array, new object?[] { 1 }));

        // Inputs remain untouched after the failure.
        Assert.Same(dict, dict["self"]);
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonString(dict));
    }

    [Fact]
    public void NonFiniteNumbers_ThrowExplicitArgumentException()
    {
        foreach (var value in new object[]
                 {
                     double.NaN, double.PositiveInfinity, double.NegativeInfinity,
                     float.NaN, float.PositiveInfinity, float.NegativeInfinity,
                 })
        {
            var ex = Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(value));
            Assert.Contains("finite", ex.Message, StringComparison.OrdinalIgnoreCase);
            Assert.Throws<ArgumentException>(() => ProtocolValue.ToMsgPackValue(value));
            Assert.Throws<ArgumentException>(() => ProtocolValue.Clone(value));
            Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonWithAttachments(value, out _));
        }

        var nanNode = JsonValue.Create(double.NaN)!;
        Assert.Throws<ArgumentException>(() => ProtocolValue.FromJsonNode(nanNode));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(nanNode));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonString(nanNode));

        var nested = new Dictionary<string, object?> { ["x"] = new object?[] { 1, double.NaN } };
        var ex2 = Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(nested));
        Assert.Contains("finite", ex2.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void UnsupportedTypes_ThrowExplicitNotSupportedException()
    {
        var poco = new UnsupportedPoco();
        var ex = Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonNode(poco));
        Assert.Contains("UnsupportedPoco", ex.Message);
        Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonNode(DateTime.UnixEpoch));
        Assert.Throws<NotSupportedException>(() => ProtocolValue.ToMsgPackValue(Guid.NewGuid()));
        Assert.Throws<NotSupportedException>(() => ProtocolValue.Clone(new object()));
        Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonWithAttachments(new MemoryStream(), out _));
        Assert.Throws<NotSupportedException>(() => ProtocolValue.DeepEquals(poco, poco));

        var nonStringKeyMap = new System.Collections.Hashtable { [1] = "x" };
        var keyEx = Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonNode(nonStringKeyMap));
        Assert.Contains("string", keyEx.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void ByteArrays_CannotBeSilentlyDroppedOrEncodedAsJson()
    {
        var ex = Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonNode(new byte[] { 1, 2 }));
        Assert.Contains("binary", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonString(new byte[] { 1, 2 }));
        Assert.Throws<NotSupportedException>(() => ProtocolValue.ToJsonObject(new Dictionary<string, object?> { ["bin"] = new byte[] { 1 } }));
    }

    [Fact]
    public void ExcessiveNesting_ThrowsExplicitArgumentExceptionInsteadOfStackOverflow()
    {
        object nested = "leaf";
        for (var i = 0; i < ProtocolValue.MaxDepth + 5; i++)
        {
            nested = new Dictionary<string, object?> { ["next"] = nested };
        }

        var ex = Assert.Throws<ArgumentException>(() => ProtocolValue.ToJsonNode(nested));
        Assert.Contains("depth", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Throws<ArgumentException>(() => ProtocolValue.Clone(nested));
        Assert.Throws<ArgumentException>(() => ProtocolValue.ToMsgPackValue(nested));
    }

    private sealed class UnsupportedPoco
    {
        public int Value { get; set; } = 1;
    }
}
