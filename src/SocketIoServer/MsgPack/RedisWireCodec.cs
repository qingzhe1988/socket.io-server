// Redis classic adapter 混合线路编码辅助 — JSON（首字节 0x7b）与 notepack msgpack 自动识别
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>JSON/msgpack 混合线路编解码与首字节探测（与 Node redis-adapter 的 0x7b 判定一致）。</summary>
public static class RedisWireCodec
{
    /// <summary>JSON 对象载荷的第一个字节（'{'）。</summary>
    public const byte JsonObjectFirstByte = 0x7b;

    private static readonly JsonSerializerOptions JsonStringOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        MaxDepth = ProtocolValue.MaxDepth,
    };

    /// <summary>判断载荷是否按 JSON 解码：非空且首字节为 0x7b。</summary>
    public static bool IsJsonPayload(ReadOnlySpan<byte> payload) =>
        payload.Length > 0 && payload[0] == JsonObjectFirstByte;

    /// <summary>按混合规则解码任意 Redis 线路载荷。</summary>
    public static object? DecodeWire(ReadOnlySpan<byte> payload)
    {
        if (payload.Length == 0)
            throw new FormatException("Redis wire payload 为空");
        return IsJsonPayload(payload) ? DecodeJson(payload) : MsgPack.Decode(payload);
    }

    /// <summary>按混合规则解码并要求结果为一个 map。</summary>
    public static Dictionary<string, object?> DecodeWireObject(ReadOnlySpan<byte> payload, string context) =>
        MsgPackValue.RequireMap(DecodeWire(payload), context);

    /// <summary>解码 UTF-8 JSON 载荷，格式错误统一转为 <see cref="FormatException"/>。</summary>
    public static object? DecodeJson(ReadOnlySpan<byte> payload)
    {
        if (payload.Length == 0)
            throw new FormatException("JSON payload 为空");
        try
        {
            using var document = JsonDocument.Parse(
                payload.ToArray(),
                new JsonDocumentOptions { MaxDepth = ProtocolValue.MaxDepth });
            return ProtocolValue.FromJsonElement(document.RootElement);
        }
        catch (Exception ex) when (ex is JsonException or ArgumentException or NotSupportedException)
        {
            throw new FormatException($"非法 Redis JSON payload: {ex.Message}", ex);
        }
    }

    /// <summary>解码 JSON 字符串，格式错误统一转为 <see cref="FormatException"/>。</summary>
    public static object? DecodeJson(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        if (json.Length == 0)
            throw new FormatException("JSON payload 为空");
        return DecodeJson(Encoding.UTF8.GetBytes(json));
    }

    /// <summary>解码 JSON 对象并要求结果为一个 map。</summary>
    public static Dictionary<string, object?> DecodeJsonObject(ReadOnlySpan<byte> payload, string context) =>
        MsgPackValue.RequireMap(DecodeJson(payload), context);

    /// <summary>解码 JSON 字符串对象并要求结果为一个 map。</summary>
    public static Dictionary<string, object?> DecodeJsonObject(string json, string context) =>
        MsgPackValue.RequireMap(DecodeJson(json), context);

    /// <summary>把值树序列化为紧凑 JSON 文本（字符串转义与 Node JSON.stringify 对齐）。</summary>
    public static string EncodeJsonText(object? value)
    {
        var node = ProtocolValue.ToJsonNode(value);
        return node is null ? "null" : node.ToJsonString(JsonStringOptions);
    }

    /// <summary>把值树序列化为 UTF-8 紧凑 JSON 字节。</summary>
    public static byte[] EncodeJson(object? value) => Encoding.UTF8.GetBytes(EncodeJsonText(value));

    /// <summary>把值树编码为 notepack 兼容 msgpack 字节。</summary>
    public static byte[] EncodeMsgPack(object? value) => MsgPack.Encode(value);
}
