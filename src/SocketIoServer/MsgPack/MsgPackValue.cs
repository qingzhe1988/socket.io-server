// msgpack/JSON 解码结果 → 强类型字段的严格转换工具
namespace Queeny.Registry.Protocol.MsgPack;

internal static class MsgPackValue
{
    public static object? RequireField(Dictionary<string, object?> map, string key, string context)
    {
        if (!map.TryGetValue(key, out var value))
            throw new FormatException($"{context} 缺少必需字段 '{key}'");
        return value;
    }

    public static Dictionary<string, object?> RequireMap(object? value, string context) => value switch
    {
        Dictionary<string, object?> map => map,
        IReadOnlyDictionary<string, object?> map => new Dictionary<string, object?>(map, StringComparer.Ordinal),
        _ => throw new FormatException($"{context} 需为 map，实际为 {Describe(value)}"),
    };

    public static string RequireString(object? value, string context) => value switch
    {
        string text => text,
        _ => throw new FormatException($"{context} 需为字符串，实际为 {Describe(value)}"),
    };

    public static bool RequireBool(object? value, string context) => value switch
    {
        bool boolean => boolean,
        _ => throw new FormatException($"{context} 需为布尔值，实际为 {Describe(value)}"),
    };

    public static int RequireInt(object? value, string context) => value switch
    {
        int number => number,
        sbyte number => number,
        byte number => number,
        short number => number,
        ushort number => number,
        uint number when number <= int.MaxValue => (int)number,
        long number when number >= int.MinValue && number <= int.MaxValue => (int)number,
        ulong number when number <= int.MaxValue => (int)number,
        _ => throw new FormatException($"{context} 需为 32 位整数，实际为 {Describe(value)}"),
    };

    public static long RequireLong(object? value, string context) => value switch
    {
        long number => number,
        int number => number,
        sbyte number => number,
        byte number => number,
        short number => number,
        ushort number => number,
        uint number => number,
        ulong number when number <= long.MaxValue => (long)number,
        _ => throw new FormatException($"{context} 需为 64 位整数，实际为 {Describe(value)}"),
    };

    public static object?[] RequireArray(object? value, string context) => value switch
    {
        object?[] array => array,
        _ => throw new FormatException($"{context} 需为数组，实际为 {Describe(value)}"),
    };

    public static string[] RequireStringArray(object? value, string context)
    {
        switch (value)
        {
            case string[] strings:
                return strings;
            case object?[] items:
            {
                var result = new string[items.Length];
                for (var i = 0; i < items.Length; i++)
                    result[i] = RequireString(items[i], $"{context}[{i}]");
                return result;
            }
            default:
                throw new FormatException($"{context} 需为字符串数组，实际为 {Describe(value)}");
        }
    }

    public static Dictionary<string, string> RequireStringDictionary(object? value, string context)
    {
        switch (value)
        {
            case Dictionary<string, string> strings:
                return new Dictionary<string, string>(strings, StringComparer.Ordinal);
            case IReadOnlyDictionary<string, string> strings:
                return new Dictionary<string, string>(strings, StringComparer.Ordinal);
            case IDictionary<string, object?> map:
                return StringDictionaryFromPairs(map, context);
            case IReadOnlyDictionary<string, object?> map:
                return StringDictionaryFromPairs(map, context);
            default:
                throw new FormatException($"{context} 需为字符串字典，实际为 {Describe(value)}");
        }
    }

    public static Dictionary<string, object?> RequireObjectMap(object? value, string context)
    {
        switch (value)
        {
            case Dictionary<string, object?> map:
                return new Dictionary<string, object?>(map, StringComparer.Ordinal);
            case IReadOnlyDictionary<string, object?> map:
                return new Dictionary<string, object?>(map, StringComparer.Ordinal);
            case IDictionary<string, string> map:
                return ObjectMapFromStrings(map);
            case IReadOnlyDictionary<string, string> map:
                return ObjectMapFromStrings(map);
            default:
                throw new FormatException($"{context} 需为 map，实际为 {Describe(value)}");
        }
    }

    private static Dictionary<string, string> StringDictionaryFromPairs(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        string context)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var pair in pairs)
            result[pair.Key] = RequireString(pair.Value, $"{context}.{pair.Key}");
        return result;
    }

    private static Dictionary<string, object?> ObjectMapFromStrings(IEnumerable<KeyValuePair<string, string>> pairs)
    {
        var result = new Dictionary<string, object?>(StringComparer.Ordinal);
        foreach (var pair in pairs)
            result[pair.Key] = pair.Value;
        return result;
    }

    private static string Describe(object? value) =>
        value is null ? "nil" : $"{value.GetType().FullName}";
}
