// msgpack 解码结果 → 强类型字段的容错转换工具
namespace Queeny.Registry.Protocol.MsgPack;

internal static class MsgPackValue
{
    public static string? AsString(object? value) => value as string;

    public static int AsInt(object? value, int defaultValue) => value switch
    {
        long l => (int)l,
        int i => i,
        ulong ul => (int)ul,
        _ => defaultValue
    };

    public static int? AsNullableInt(object? value) => value switch
    {
        long l => (int)l,
        int i => i,
        ulong ul => (int)ul,
        _ => null
    };

    public static object?[] AsObjectArray(object? value) => value switch
    {
        object?[] arr => arr,
        _ => Array.Empty<object?>()
    };

    public static string[] AsStringArray(object? value) => value switch
    {
        string[] arr => arr,
        object?[] arr => arr.OfType<string>().ToArray(),
        _ => Array.Empty<string>()
    };
}
