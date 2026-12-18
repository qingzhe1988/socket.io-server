using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.MsgPack;

/// <summary>
/// Loads the Node-generated notepack/redis-adapter wire fixture and converts fixture values into
/// MsgPack-compatible CLR values without losing JSON numeric types or Buffer bytes.
/// </summary>
internal static class MsgPackFixture
{
    private static readonly Lazy<JsonDocument> FixtureDocument = new(LoadFixtureDocument);

    public static JsonElement Root => FixtureDocument.Value.RootElement;

    public static byte[] HexBytes(JsonElement entry)
    {
        var hex = entry.TryGetProperty("hex", out var hexProperty)
            ? hexProperty.GetString()
            : throw new InvalidOperationException("Fixture entry does not contain a string 'hex' property.");
        return Convert.FromHexString(hex ?? throw new InvalidOperationException("Fixture 'hex' property is null."));
    }

    public static string Hex(ReadOnlySpan<byte> bytes) => Convert.ToHexString(bytes).ToLowerInvariant();

    public static object? ToMsgPackClr(JsonElement value)
    {
        switch (value.ValueKind)
        {
            case JsonValueKind.Null:
                return null;
            case JsonValueKind.True:
                return true;
            case JsonValueKind.False:
                return false;
            case JsonValueKind.String:
                return value.GetString();
            case JsonValueKind.Number:
                if (value.TryGetInt64(out var integer))
                {
                    return integer;
                }

                return value.GetDouble();
            case JsonValueKind.Array:
            {
                var items = new object?[value.GetArrayLength()];
                var index = 0;
                foreach (var item in value.EnumerateArray())
                {
                    items[index++] = ToMsgPackClr(item);
                }

                return items;
            }
            case JsonValueKind.Object:
            {
                if (value.TryGetProperty("type", out var typeProperty)
                    && typeProperty.ValueKind == JsonValueKind.String
                    && typeProperty.GetString() == "Buffer"
                    && value.TryGetProperty("hex", out var bufferHex))
                {
                    return Convert.FromHexString(
                        bufferHex.GetString() ?? throw new InvalidOperationException("Buffer fixture hex is null."));
                }

                var map = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var property in value.EnumerateObject())
                {
                    map[property.Name] = ToMsgPackClr(property.Value);
                }

                return map;
            }
            default:
                throw new InvalidOperationException($"Unsupported fixture value kind '{value.ValueKind}'.");
        }
    }

    /// <summary>Asserts two MsgPack-compatible trees are deeply equal and have canonical decoded CLR types.</summary>
    public static void AssertCanonicalEqual(object? expected, object? actual, bool orderedMaps = true)
    {
        if (expected is null)
        {
            Assert.Null(actual);
            return;
        }

        switch (expected)
        {
            case bool boolean:
                Assert.Equal(boolean, Assert.IsType<bool>(actual));
                return;
            case string text:
                Assert.Equal(text, Assert.IsType<string>(actual));
                return;
            case byte[] bytes:
                Assert.Equal(bytes, Assert.IsType<byte[]>(actual));
                return;
            case long integer:
                Assert.Equal(integer, Assert.IsType<long>(actual));
                return;
            case double number:
                Assert.Equal(number, Assert.IsType<double>(actual));
                return;
            case object?[] array:
            {
                var actualArray = Assert.IsType<object?[]>(actual);
                Assert.Equal(array.Length, actualArray.Length);
                for (var i = 0; i < array.Length; i++)
                {
                    AssertCanonicalEqual(array[i], actualArray[i], orderedMaps);
                }

                return;
            }
            case Dictionary<string, object?> map:
            {
                var actualMap = Assert.IsType<Dictionary<string, object?>>(actual);
                Assert.Equal(map.Count, actualMap.Count);
                if (orderedMaps)
                {
                    Assert.Equal(map.Keys.ToArray(), actualMap.Keys.ToArray());
                }
                else
                {
                    Assert.Equal(map.Keys.OrderBy(key => key, StringComparer.Ordinal), actualMap.Keys.OrderBy(key => key, StringComparer.Ordinal));
                }

                foreach (var pair in map)
                {
                    AssertCanonicalEqual(pair.Value, actualMap[pair.Key], orderedMaps);
                }

                return;
            }
            default:
                throw new InvalidOperationException($"Unexpected expected CLR type '{expected.GetType().FullName}'.");
        }
    }

    public static void AssertDeepValueEqual(JsonElement expectedFixtureValue, object? actual, string context = "value")
    {
        var expected = ToMsgPackClr(expectedFixtureValue);
        Assert.True(
            ProtocolValue.DeepEquals(expected, actual),
            $"{context}: expected {ProtocolValue.ToJsonString(expected)} but got {ProtocolValue.ToJsonString(actual)}");
    }

    private static JsonDocument LoadFixtureDocument()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            var candidate = Path.Combine(
                directory.FullName,
                "tests",
                "interop",
                "fixtures",
                "notepack-redis-wire.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }

            directory = directory.Parent;
        }

        throw new FileNotFoundException(
            "Could not locate tests/interop/fixtures/notepack-redis-wire.json above " + AppContext.BaseDirectory);
    }
}
