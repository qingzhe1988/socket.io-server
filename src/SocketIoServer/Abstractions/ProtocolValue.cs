using System.Buffers;
using System.Collections;
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;

namespace SocketIo.Protocol.Abstractions;

/// <summary>
/// Conversion, cloning, equality, serialization and binary-attachment helpers for the Socket.IO
/// event value model: JSON trees (<see cref="JsonNode"/>), CLR primitives and collections,
/// <see cref="byte"/>[] attachments and MsgPack-compatible values.
/// </summary>
public static class ProtocolValue
{
    /// <summary>Maximum nesting depth accepted before an <see cref="ArgumentException"/> is thrown.</summary>
    public const int MaxDepth = 256;

    private const string PlaceholderKey = "_placeholder";
    private const string PlaceholderNumberKey = "num";

    private static readonly JsonSerializerOptions JsonOptions = new()
    {
        MaxDepth = MaxDepth,
    };

    private static readonly JsonWriterOptions AttachmentWriterOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        MaxDepth = MaxDepth,
        Indented = false,
    };

    internal static string SerializeWithAttachments(object? value, out IReadOnlyList<byte[]> attachments)
    {
        if (TrySerializeSimpleJson(value, out var simpleJson))
        {
            attachments = Array.Empty<byte[]>();
            return simpleJson;
        }

        var collected = new List<byte[]>();
        var buffer = new ArrayBufferWriter<byte>(256);
        using (var writer = new Utf8JsonWriter(buffer, AttachmentWriterOptions))
        {
            WriteValueWithAttachments(
                writer,
                value,
                collected,
                new HashSet<object>(ReferenceEqualityComparer.Instance),
                0,
                nameof(value));
            writer.Flush();
        }

        attachments = collected.Count == 0 ? Array.Empty<byte[]>() : collected.ToArray();
        return Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    internal static bool TryMeasureSimpleJson(object? value, out int length) =>
        TryMeasureSimpleJson(value, 0, out length);

    internal static bool TryMeasureSimpleJsonElements(ReadOnlySpan<object?> items, out int length)
    {
        length = 0;
        if (items.Length == 0)
        {
            return true;
        }

        long total = items.Length - 1;
        for (var index = 0; index < items.Length; index++)
        {
            if (!TryMeasureSimpleJson(items[index], 1, out var itemLength))
            {
                return false;
            }

            total += itemLength;
            if (total > int.MaxValue)
            {
                return false;
            }
        }

        length = (int)total;
        return true;
    }

    internal static void WriteSimpleJsonElementsAscii(
        Span<byte> destination,
        ref int offset,
        ReadOnlySpan<object?> items)
    {
        for (var index = 0; index < items.Length; index++)
        {
            if (index > 0)
            {
                destination[offset++] = (byte)',';
            }

            WriteSimpleJsonValueAscii(destination, ref offset, items[index]);
        }
    }

    private static void WriteSimpleJsonValueAscii(Span<byte> destination, ref int offset, object? value)
    {
        switch (value)
        {
            case null:
                "null"u8.CopyTo(destination[offset..]);
                offset += 4;
                return;
            case bool boolean:
                var literal = boolean ? "true"u8 : "false"u8;
                literal.CopyTo(destination[offset..]);
                offset += literal.Length;
                return;
            case string text:
                destination[offset++] = (byte)'"';
                var written = Encoding.ASCII.GetBytes(text.AsSpan(), destination[offset..]);
                offset += written;
                destination[offset++] = (byte)'"';
                return;
            case object?[] array:
                destination[offset++] = (byte)'[';
                for (var index = 0; index < array.Length; index++)
                {
                    if (index > 0)
                    {
                        destination[offset++] = (byte)',';
                    }

                    WriteSimpleJsonValueAscii(destination, ref offset, array[index]);
                }

                destination[offset++] = (byte)']';
                return;
        }
    }

    private static bool TrySerializeSimpleJson(object? value, out string json)
    {
        if (!TryMeasureSimpleJson(value, 0, out var length))
        {
            json = string.Empty;
            return false;
        }

        json = string.Create(
            length,
            value,
            static (span, state) =>
            {
                var offset = 0;
                WriteSimpleJson(span, ref offset, state, 0);
            });
        return true;
    }

    internal static bool TryMeasureSimpleJson(object? value, int depth, out int length)
    {
        length = 0;
        if (depth > MaxDepth)
        {
            return false;
        }

        switch (value)
        {
            case null:
                length = 4;
                return true;
            case bool boolean:
                length = boolean ? 4 : 5;
                return true;
            case string text:
                return TryMeasureSimpleString(text, out length);
            case object?[] array:
                long total = 2 + Math.Max(0, array.Length - 1);
                for (var index = 0; index < array.Length; index++)
                {
                    if (!TryMeasureSimpleJson(array[index], depth + 1, out var itemLength))
                    {
                        return false;
                    }

                    total += itemLength;
                }

                if (total > int.MaxValue)
                {
                    return false;
                }

                length = (int)total;
                return true;
            default:
                return false;
        }
    }

    internal static bool TryMeasureSimpleString(string text, out int length)
    {
        foreach (var character in text)
        {
            if (character < ' ' || character > '~' || character is '"' or '\\')
            {
                length = 0;
                return false;
            }
        }

        length = text.Length + 2;
        return true;
    }

    private static void WriteSimpleJson(Span<char> destination, ref int offset, object? value, int depth)
    {
        switch (value)
        {
            case null:
                "null".AsSpan().CopyTo(destination[offset..]);
                offset += 4;
                return;
            case bool boolean:
                var literal = boolean ? "true" : "false";
                literal.AsSpan().CopyTo(destination[offset..]);
                offset += literal.Length;
                return;
            case string text:
                destination[offset++] = '"';
                text.AsSpan().CopyTo(destination[offset..]);
                offset += text.Length;
                destination[offset++] = '"';
                return;
            case object?[] array:
                destination[offset++] = '[';
                for (var index = 0; index < array.Length; index++)
                {
                    if (index > 0)
                    {
                        destination[offset++] = ',';
                    }

                    WriteSimpleJson(destination, ref offset, array[index], depth + 1);
                }

                destination[offset++] = ']';
                return;
        }
    }

    /// <summary>
    /// Converts a supported CLR, JSON or MsgPack-style value into a new JSON tree.
    /// Binary <see cref="byte"/>[] values are rejected; use <see cref="ToJsonWithAttachments"/> instead.
    /// </summary>
    /// <param name="value">Value to convert.</param>
    /// <returns>A new JSON node tree, or <see langword="null"/> for null.</returns>
    /// <exception cref="ArgumentException">The value contains a cycle or non-finite number, or exceeds <see cref="MaxDepth"/>.</exception>
    /// <exception cref="NotSupportedException">The value type or a binary value cannot be represented as plain JSON.</exception>
    public static JsonNode? ToJsonNode(object? value) =>
        ToJsonNodeCore(value, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(value));

    /// <summary>
    /// Converts a JSON tree into new CLR values: primitives, <c>object?[]</c> for arrays and
    /// <c>Dictionary&lt;string, object?&gt;</c> for objects.
    /// </summary>
    /// <param name="node">JSON node to convert.</param>
    /// <returns>CLR protocol value, or <see langword="null"/> for null.</returns>
    /// <exception cref="ArgumentException">The node contains a non-finite number or exceeds <see cref="MaxDepth"/>.</exception>
    /// <exception cref="NotSupportedException">The node contains an unsupported value.</exception>
    public static object? FromJsonNode(JsonNode? node) =>
        FromJsonNodeCore(node, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(node));

    /// <summary>
    /// Converts a <see cref="JsonElement"/> into new CLR protocol values.
    /// </summary>
    /// <param name="element">JSON element to convert.</param>
    /// <returns>CLR protocol value.</returns>
    /// <exception cref="ArgumentException">The element is undefined, contains a non-finite number or exceeds <see cref="MaxDepth"/>.</exception>
    public static object? FromJsonElement(JsonElement element) => ReadJsonElementValue(element, nameof(element), 0);

    /// <summary>
    /// Converts a supported value into a new <see cref="JsonElement"/> using the same JSON text as
    /// <see cref="ToJsonString"/>.
    /// </summary>
    /// <param name="value">Value to convert.</param>
    /// <returns>A cloned <see cref="JsonElement"/>.</returns>
    public static JsonElement ToJsonElement(object? value)
    {
        using var document = JsonDocument.Parse(ToJsonString(value), new JsonDocumentOptions { MaxDepth = MaxDepth });
        return document.RootElement.Clone();
    }

    /// <summary>
    /// Serializes a supported value to compact JSON text. For <see cref="JsonNode"/> inputs the
    /// output matches <see cref="JsonNode.ToJsonString(JsonSerializerOptions?)"/>.
    /// </summary>
    /// <param name="value">Value to serialize.</param>
    /// <returns>JSON text, or <c>"null"</c> when <paramref name="value"/> is null.</returns>
    public static string ToJsonString(object? value)
    {
        var node = ToJsonNode(value);
        return node is null ? "null" : node.ToJsonString(JsonOptions);
    }

    /// <summary>Parses JSON text into a new <see cref="JsonNode"/> tree.</summary>
    /// <param name="json">JSON text.</param>
    /// <returns>Parsed JSON node, or <see langword="null"/> for a JSON <c>null</c> literal.</returns>
    /// <exception cref="ArgumentException"><paramref name="json"/> is empty or whitespace.</exception>
    /// <exception cref="JsonException">The JSON text is malformed or exceeds <see cref="MaxDepth"/>.</exception>
    public static JsonNode? ParseJsonNode(string json)
    {
        ArgumentNullException.ThrowIfNull(json);
        if (string.IsNullOrWhiteSpace(json))
        {
            throw new ArgumentException("JSON payload must be a non-empty string.", nameof(json));
        }

        return JsonNode.Parse(json, nodeOptions: null, documentOptions: new JsonDocumentOptions { MaxDepth = MaxDepth });
    }

    /// <summary>Parses JSON text into new CLR protocol values.</summary>
    /// <param name="json">JSON text.</param>
    /// <returns>CLR protocol value, or <see langword="null"/> for a JSON <c>null</c> literal.</returns>
    public static object? FromJsonString(string json) => FromJsonNode(ParseJsonNode(json));

    /// <summary>
    /// Converts a JSON-object-compatible value into a new <see cref="JsonObject"/>.
    /// </summary>
    /// <param name="value">JsonObject, JsonElement object or string-keyed dictionary.</param>
    /// <returns>A new JSON object.</returns>
    /// <exception cref="ArgumentException"><paramref name="value"/> is null or not an object.</exception>
    public static JsonObject ToJsonObject(object? value)
    {
        if (value is null)
        {
            throw new ArgumentException("Expected a JSON object value, but received null.", nameof(value));
        }

        var node = ToJsonNode(value);
        if (node is JsonObject obj)
        {
            return obj;
        }

        throw new ArgumentException($"Expected a JSON object value, but received {DescribeNodeKind(node)}.", nameof(value));
    }

    /// <summary>Converts a <see cref="JsonObject"/> into a new string-keyed CLR dictionary.</summary>
    /// <param name="value">JSON object to convert.</param>
    /// <returns>A new dictionary containing cloned values.</returns>
    public static Dictionary<string, object?> FromJsonObject(JsonObject value)
    {
        ArgumentNullException.ThrowIfNull(value);
        return (Dictionary<string, object?>)FromJsonNodeCore(
            value,
            new HashSet<object>(ReferenceEqualityComparer.Instance),
            0,
            nameof(value))!;
    }

    /// <summary>Converts an object-like value (JsonObject, JsonElement object or string-keyed dictionary) into a new dictionary.</summary>
    /// <param name="value">Object-like value.</param>
    /// <returns>A new dictionary with cloned values.</returns>
    /// <exception cref="ArgumentException"><paramref name="value"/> is null or not an object.</exception>
    public static Dictionary<string, object?> ToDictionary(object? value)
    {
        if (value is null)
        {
            throw new ArgumentException("Expected an object value, but received null.", nameof(value));
        }

        if (value is JsonObject jsonObject)
        {
            return FromJsonObject(jsonObject);
        }

        var node = ToJsonNode(value);
        if (node is JsonObject obj)
        {
            return FromJsonObject(obj);
        }

        throw new ArgumentException($"Expected an object value, but received {DescribeNodeKind(node)}.", nameof(value));
    }

    /// <summary>
    /// Converts a value into a MsgPack-compatible CLR value tree: <see langword="null"/>, bool,
    /// string, long/ulong/double, <see cref="byte"/>[], <c>object?[]</c> and
    /// <c>Dictionary&lt;string, object?&gt;</c>. The existing MsgPack codec stays untouched.
    /// </summary>
    /// <param name="value">Value to convert.</param>
    /// <returns>A new MsgPack-compatible value tree with copied binary attachments.</returns>
    /// <exception cref="ArgumentException">The value contains a cycle or non-finite number, or exceeds <see cref="MaxDepth"/>.</exception>
    /// <exception cref="NotSupportedException">The value type or decimal value cannot be represented without loss.</exception>
    public static object? ToMsgPackValue(object? value) =>
        ToMsgPackValueCore(value, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(value));

    /// <summary>
    /// Converts MsgPack-decoded values (or compatible JSON/CLR trees) into new protocol values with
    /// canonical MsgPack numeric types (<c>long</c>, <c>ulong</c>, <c>double</c>).
    /// </summary>
    /// <param name="value">Value decoded from MsgPack.</param>
    /// <returns>A new canonical value tree.</returns>
    /// <exception cref="ArgumentException">The value contains a cycle, non-finite number or excessive depth.</exception>
    /// <exception cref="NotSupportedException">The value contains an unsupported type or decimal.</exception>
    public static object? FromMsgPackValue(object? value) =>
        FromMsgPackValueCore(value, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(value));

    /// <summary>
    /// Converts a protocol value into a new JSON tree, replacing each <see cref="byte"/>[]
    /// occurrence with a <c>{"_placeholder":true,"num":N}</c> object and collecting copied
    /// attachments in depth-first order.
    /// </summary>
    /// <param name="value">Value to convert.</param>
    /// <param name="attachments">Copied binary attachments in placeholder order.</param>
    /// <returns>A new JSON tree, or <see langword="null"/> for null.</returns>
    public static JsonNode? ToJsonWithAttachments(object? value, out IReadOnlyList<byte[]> attachments)
    {
        var collected = new List<byte[]>();
        var node = ToJsonWithAttachmentsCore(
            value,
            collected,
            new HashSet<object>(ReferenceEqualityComparer.Instance),
            0,
            nameof(value));
        attachments = collected.ToArray();
        return node;
    }

    /// <summary>
    /// Replaces <c>{"_placeholder":true,"num":N}</c> objects in a JSON tree with copied binary
    /// attachments and converts the tree into CLR protocol values.
    /// </summary>
    /// <param name="node">JSON tree produced from placeholder encoding.</param>
    /// <param name="attachments">Binary attachments indexed by placeholder <c>num</c>.</param>
    /// <returns>Reconstructed CLR protocol value tree.</returns>
    public static object? ReconstructAttachments(JsonNode? node, IReadOnlyList<byte[]> attachments)
    {
        ArgumentNullException.ThrowIfNull(attachments);
        return ReconstructAttachmentsCore(
            node,
            attachments,
            new HashSet<object>(ReferenceEqualityComparer.Instance),
            0,
            nameof(node));
    }

    /// <summary>
    /// Deep-clones a supported value. Dictionaries, arrays, JSON nodes and binary attachments are
    /// copied independently from the input.
    /// </summary>
    /// <param name="value">Value to clone.</param>
    /// <returns>An independent clone with the same value.</returns>
    public static object? Clone(object? value) =>
        CloneCore(value, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(value));

    /// <summary>
    /// Compares two supported values structurally and numerically across JSON, CLR and MsgPack
    /// representations. Object key order is ignored; array order and binary bytes are significant.
    /// </summary>
    /// <param name="left">First value.</param>
    /// <param name="right">Second value.</param>
    /// <returns><see langword="true"/> when both values are deeply equal.</returns>
    public static bool DeepEquals(object? left, object? right)
    {
        var normalizedLeft = NormalizeForCompare(left, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(left));
        var normalizedRight = NormalizeForCompare(right, new HashSet<object>(ReferenceEqualityComparer.Instance), 0, nameof(right));
        return CompareNormalized(normalizedLeft, normalizedRight);
    }

    private static JsonNode? ToJsonNodeCore(object? value, HashSet<object> active, int depth, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case JsonNode node:
                return CloneJsonNode(node, active, depth, paramName);
            case JsonElement element:
                return JsonElementToJsonNode(element, paramName);
            case bool boolean:
                return JsonValue.Create(boolean);
            case string text:
                return JsonValue.Create(text);
            case sbyte number:
                return JsonValue.Create(number);
            case byte number:
                return JsonValue.Create(number);
            case short number:
                return JsonValue.Create(number);
            case ushort number:
                return JsonValue.Create(number);
            case int number:
                return JsonValue.Create(number);
            case uint number:
                return JsonValue.Create(number);
            case long number:
                return JsonValue.Create(number);
            case ulong number:
                return JsonValue.Create(number);
            case float number:
                ValidateFinite(number, paramName);
                return JsonValue.Create(number);
            case double number:
                ValidateFinite(number, paramName);
                return JsonValue.Create(number);
            case decimal number:
                return JsonValue.Create(number);
            case byte[]:
                throw new NotSupportedException(
                    "Binary byte[] values cannot be represented directly as JSON. Use ToJsonWithAttachments or ToMsgPackValue to preserve binary payloads.");
            case IDictionary<string, object?> dictionary:
                return DictionaryToJsonNode(dictionary, active, depth, paramName);
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                return DictionaryToJsonNode(readOnlyDictionary, active, depth, paramName);
            case IDictionary nonGenericDictionary:
                return NonGenericDictionaryToJsonNode(nonGenericDictionary, active, depth, paramName);
            case IEnumerable sequence:
                return SequenceToJsonNode(sequence, active, depth, paramName);
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static JsonNode? CloneJsonNode(JsonNode? node, HashSet<object> active, int depth, string paramName)
    {
        if (node is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (node)
        {
            case JsonObject obj:
                if (!active.Add(obj))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var clone = new JsonObject();
                    foreach (var pair in obj)
                    {
                        clone[pair.Key] = CloneJsonNode(pair.Value, active, depth + 1, paramName);
                    }

                    return clone;
                }
                finally
                {
                    active.Remove(obj);
                }

            case JsonArray array:
                if (!active.Add(array))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var clone = new JsonArray();
                    foreach (var item in array)
                    {
                        clone.Add(CloneJsonNode(item, active, depth + 1, paramName));
                    }

                    return clone;
                }
                finally
                {
                    active.Remove(array);
                }

            case JsonValue jsonValue:
                _ = ReadJsonValue(jsonValue, paramName);
                return jsonValue.DeepClone();

            default:
                throw new NotSupportedException($"Unsupported JSON node type '{node.GetType().FullName}'.");
        }
    }

    private static JsonObject DictionaryToJsonNode(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        var owner = pairs;
        if (!active.Add(owner))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var obj = new JsonObject();
            foreach (var pair in pairs)
            {
                obj[pair.Key] = ToJsonNodeCore(pair.Value, active, depth + 1, paramName);
            }

            return obj;
        }
        finally
        {
            active.Remove(owner);
        }
    }

    private static JsonObject NonGenericDictionaryToJsonNode(
        IDictionary dictionary,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var obj = new JsonObject();
            foreach (DictionaryEntry entry in dictionary)
            {
                var key = RequireStringKey(entry.Key);
                obj[key] = ToJsonNodeCore(entry.Value, active, depth + 1, paramName);
            }

            return obj;
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static JsonArray SequenceToJsonNode(IEnumerable sequence, HashSet<object> active, int depth, string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var array = new JsonArray();
            foreach (var item in sequence)
            {
                array.Add(ToJsonNodeCore(item, active, depth + 1, paramName));
            }

            return array;
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static JsonNode? JsonElementToJsonNode(JsonElement element, string paramName)
    {
        if (element.ValueKind == JsonValueKind.Undefined)
        {
            throw new ArgumentException("JSON Undefined is not a valid protocol value.", paramName);
        }

        return JsonNode.Parse(
            element.GetRawText(),
            nodeOptions: null,
            documentOptions: new JsonDocumentOptions { MaxDepth = MaxDepth });
    }

    private static object? FromJsonNodeCore(JsonNode? node, HashSet<object> active, int depth, string paramName)
    {
        if (node is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (node)
        {
            case JsonObject obj:
                if (!active.Add(obj))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
                    foreach (var pair in obj)
                    {
                        dictionary[pair.Key] = FromJsonNodeCore(pair.Value, active, depth + 1, paramName);
                    }

                    return dictionary;
                }
                finally
                {
                    active.Remove(obj);
                }

            case JsonArray array:
                if (!active.Add(array))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var values = new object?[array.Count];
                    for (var index = 0; index < array.Count; index++)
                    {
                        values[index] = FromJsonNodeCore(array[index], active, depth + 1, paramName);
                    }

                    return values;
                }
                finally
                {
                    active.Remove(array);
                }

            case JsonValue jsonValue:
                return ReadJsonValue(jsonValue, paramName);

            default:
                throw new NotSupportedException($"Unsupported JSON node type '{node.GetType().FullName}'.");
        }
    }

    private static object? ReadJsonValue(JsonValue value, string paramName)
    {
        if (value.TryGetValue<JsonElement>(out var element))
        {
            return ReadJsonElementValue(element, paramName, 0);
        }

        if (value.TryGetValue<bool>(out var boolean))
        {
            return boolean;
        }

        if (value.TryGetValue<string>(out var text))
        {
            return text;
        }

        if (value.TryGetValue<sbyte>(out var sbyteValue))
        {
            return sbyteValue;
        }

        if (value.TryGetValue<byte>(out var byteValue))
        {
            return byteValue;
        }

        if (value.TryGetValue<short>(out var shortValue))
        {
            return shortValue;
        }

        if (value.TryGetValue<ushort>(out var ushortValue))
        {
            return ushortValue;
        }

        if (value.TryGetValue<int>(out var intValue))
        {
            return intValue;
        }

        if (value.TryGetValue<uint>(out var uintValue))
        {
            return uintValue;
        }

        if (value.TryGetValue<long>(out var longValue))
        {
            return longValue;
        }

        if (value.TryGetValue<ulong>(out var ulongValue))
        {
            return ulongValue;
        }

        if (value.TryGetValue<float>(out var floatValue))
        {
            ValidateFinite(floatValue, paramName);
            return floatValue;
        }

        if (value.TryGetValue<double>(out var doubleValue))
        {
            ValidateFinite(doubleValue, paramName);
            return doubleValue;
        }

        if (value.TryGetValue<decimal>(out var decimalValue))
        {
            return decimalValue;
        }

        throw new NotSupportedException(
            $"Unsupported JsonValue payload of type '{value.GetType().FullName}'. Supported JSON values are null, bool, string and finite numbers.");
    }

    private static object? ReadJsonElementValue(JsonElement element, string paramName, int depth)
    {
        CheckDepth(depth, paramName);

        switch (element.ValueKind)
        {
            case JsonValueKind.Null:
                return null;
            case JsonValueKind.True:
                return true;
            case JsonValueKind.False:
                return false;
            case JsonValueKind.String:
                return element.GetString();
            case JsonValueKind.Number:
                return ReadJsonNumber(element, paramName);
            case JsonValueKind.Array:
            {
                var values = new object?[element.GetArrayLength()];
                var index = 0;
                foreach (var item in element.EnumerateArray())
                {
                    values[index++] = ReadJsonElementValue(item, paramName, depth + 1);
                }

                return values;
            }
            case JsonValueKind.Object:
            {
                var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var property in element.EnumerateObject())
                {
                    dictionary[property.Name] = ReadJsonElementValue(property.Value, paramName, depth + 1);
                }

                return dictionary;
            }
            case JsonValueKind.Undefined:
                throw new ArgumentException("JSON Undefined is not a valid protocol value.", paramName);
            default:
                throw new ArgumentException($"Unsupported JSON value kind '{element.ValueKind}'.", paramName);
        }
    }

    private static object ReadJsonNumber(JsonElement element, string paramName)
    {
        if (element.TryGetInt64(out var longValue))
        {
            return longValue;
        }

        if (element.TryGetUInt64(out var ulongValue))
        {
            return ulongValue;
        }

        if (element.TryGetDecimal(out var decimalValue))
        {
            return decimalValue;
        }

        if (element.TryGetDouble(out var doubleValue))
        {
            if (!double.IsFinite(doubleValue))
            {
                throw new ArgumentException(
                    $"Non-finite JSON number '{element.GetRawText()}' is not supported. Protocol values require finite numbers.",
                    paramName);
            }

            return doubleValue;
        }

        throw new ArgumentException($"JSON number '{element.GetRawText()}' is not supported.", paramName);
    }

    private static object? ToMsgPackValueCore(object? value, HashSet<object> active, int depth, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case JsonNode node:
                return ToMsgPackValueCore(
                    FromJsonNodeCore(node, new HashSet<object>(ReferenceEqualityComparer.Instance), depth, paramName),
                    active,
                    depth,
                    paramName);
            case JsonElement element:
                return ToMsgPackValueCore(ReadJsonElementValue(element, paramName, depth), active, depth, paramName);
            case bool boolean:
                return boolean;
            case string text:
                return text;
            case sbyte number:
                return (long)number;
            case byte number:
                return (long)number;
            case short number:
                return (long)number;
            case ushort number:
                return (long)number;
            case int number:
                return (long)number;
            case uint number:
                return (long)number;
            case long number:
                return number;
            case ulong number:
                return number <= long.MaxValue ? (long)number : number;
            case float number:
                ValidateFinite(number, paramName);
                return (double)number;
            case double number:
                ValidateFinite(number, paramName);
                return number;
            case decimal number:
                return DecimalToMsgPackDouble(number);
            case byte[] bytes:
                return CloneBytes(bytes);
            case IDictionary<string, object?> dictionary:
                return DictionaryToMsgPack(dictionary, active, depth, paramName);
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                return DictionaryToMsgPack(readOnlyDictionary, active, depth, paramName);
            case IDictionary nonGenericDictionary:
                return NonGenericDictionaryToMsgPack(nonGenericDictionary, active, depth, paramName);
            case IEnumerable sequence:
                return SequenceToMsgPack(sequence, active, depth, paramName);
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static Dictionary<string, object?> DictionaryToMsgPack(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        var owner = pairs;
        if (!active.Add(owner))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var pair in pairs)
            {
                dictionary[pair.Key] = ToMsgPackValueCore(pair.Value, active, depth + 1, paramName);
            }

            return dictionary;
        }
        finally
        {
            active.Remove(owner);
        }
    }

    private static Dictionary<string, object?> NonGenericDictionaryToMsgPack(
        IDictionary dictionary,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var result = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (DictionaryEntry entry in dictionary)
            {
                var key = RequireStringKey(entry.Key);
                result[key] = ToMsgPackValueCore(entry.Value, active, depth + 1, paramName);
            }

            return result;
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static object?[] SequenceToMsgPack(IEnumerable sequence, HashSet<object> active, int depth, string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var values = new List<object?>();
            foreach (var item in sequence)
            {
                values.Add(ToMsgPackValueCore(item, active, depth + 1, paramName));
            }

            return values.ToArray();
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static object? FromMsgPackValueCore(object? value, HashSet<object> active, int depth, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case JsonNode node:
                return FromMsgPackValueCore(
                    FromJsonNodeCore(node, new HashSet<object>(ReferenceEqualityComparer.Instance), depth, paramName),
                    active,
                    depth,
                    paramName);
            case JsonElement element:
                return FromMsgPackValueCore(ReadJsonElementValue(element, paramName, depth), active, depth, paramName);
            case bool boolean:
                return boolean;
            case string text:
                return text;
            case sbyte number:
                return (long)number;
            case byte number:
                return (long)number;
            case short number:
                return (long)number;
            case ushort number:
                return (long)number;
            case int number:
                return (long)number;
            case uint number:
                return (long)number;
            case long number:
                return number;
            case ulong number:
                return number <= long.MaxValue ? (long)number : number;
            case float number:
                ValidateFinite(number, paramName);
                return (double)number;
            case double number:
                ValidateFinite(number, paramName);
                return number;
            case decimal:
                throw new NotSupportedException(
                    "Decimal values are not a MsgPack wire type. Use ToMsgPackValue for lossless decimal-to-double conversion.");
            case byte[] bytes:
                return CloneBytes(bytes);
            case IDictionary<string, object?> dictionary:
                return DictionaryFromMsgPack(dictionary, active, depth, paramName);
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                return DictionaryFromMsgPack(readOnlyDictionary, active, depth, paramName);
            case IDictionary nonGenericDictionary:
                return NonGenericDictionaryFromMsgPack(nonGenericDictionary, active, depth, paramName);
            case IEnumerable sequence:
                return SequenceFromMsgPack(sequence, active, depth, paramName);
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static Dictionary<string, object?> DictionaryFromMsgPack(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        var owner = pairs;
        if (!active.Add(owner))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var pair in pairs)
            {
                dictionary[pair.Key] = FromMsgPackValueCore(pair.Value, active, depth + 1, paramName);
            }

            return dictionary;
        }
        finally
        {
            active.Remove(owner);
        }
    }

    private static Dictionary<string, object?> NonGenericDictionaryFromMsgPack(
        IDictionary dictionary,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var result = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (DictionaryEntry entry in dictionary)
            {
                var key = RequireStringKey(entry.Key);
                result[key] = FromMsgPackValueCore(entry.Value, active, depth + 1, paramName);
            }

            return result;
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static object?[] SequenceFromMsgPack(IEnumerable sequence, HashSet<object> active, int depth, string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var values = new List<object?>();
            foreach (var item in sequence)
            {
                values.Add(FromMsgPackValueCore(item, active, depth + 1, paramName));
            }

            return values.ToArray();
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static void WriteValueWithAttachments(
        Utf8JsonWriter writer,
        object? value,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (value is null)
        {
            writer.WriteNullValue();
            return;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case byte[] bytes:
            {
                var index = attachments.Count;
                attachments.Add(CloneBytes(bytes));
                writer.WriteStartObject();
                writer.WriteBoolean(PlaceholderKey, true);
                writer.WriteNumber(PlaceholderNumberKey, index);
                writer.WriteEndObject();
                return;
            }
            case JsonNode node:
                WriteNodeWithAttachments(writer, node, attachments, active, depth, paramName);
                return;
            case JsonElement element:
                WriteNodeWithAttachments(
                    writer,
                    JsonElementToJsonNode(element, paramName)!,
                    attachments,
                    active,
                    depth,
                    paramName);
                return;
            case bool boolean:
                writer.WriteBooleanValue(boolean);
                return;
            case string text:
                writer.WriteStringValue(text);
                return;
            case sbyte number:
                writer.WriteNumberValue(number);
                return;
            case byte number:
                writer.WriteNumberValue(number);
                return;
            case short number:
                writer.WriteNumberValue(number);
                return;
            case ushort number:
                writer.WriteNumberValue(number);
                return;
            case int number:
                writer.WriteNumberValue(number);
                return;
            case uint number:
                writer.WriteNumberValue(number);
                return;
            case long number:
                writer.WriteNumberValue(number);
                return;
            case ulong number:
                writer.WriteNumberValue(number);
                return;
            case float number:
                ValidateFinite(number, paramName);
                writer.WriteNumberValue(number);
                return;
            case double number:
                ValidateFinite(number, paramName);
                writer.WriteNumberValue(number);
                return;
            case decimal number:
                writer.WriteNumberValue(number);
                return;
            case IDictionary<string, object?> dictionary:
                WriteDictionaryWithAttachments(writer, dictionary, attachments, active, depth, paramName);
                return;
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                WriteDictionaryWithAttachments(writer, readOnlyDictionary, attachments, active, depth, paramName);
                return;
            case IDictionary nonGenericDictionary:
                WriteNonGenericDictionaryWithAttachments(writer, nonGenericDictionary, attachments, active, depth, paramName);
                return;
            case IEnumerable sequence:
                WriteSequenceWithAttachments(writer, sequence, attachments, active, depth, paramName);
                return;
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static void WriteNodeWithAttachments(
        Utf8JsonWriter writer,
        JsonNode node,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        switch (node)
        {
            case JsonObject obj:
                if (!active.Add(obj))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    writer.WriteStartObject();
                    foreach (var pair in obj)
                    {
                        writer.WritePropertyName(pair.Key);
                        WriteValueWithAttachments(
                            writer,
                            pair.Value,
                            attachments,
                            active,
                            depth + 1,
                            paramName);
                    }

                    writer.WriteEndObject();
                }
                finally
                {
                    active.Remove(obj);
                }

                return;

            case JsonArray array:
                if (!active.Add(array))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    writer.WriteStartArray();
                    foreach (var item in array)
                    {
                        WriteValueWithAttachments(
                            writer,
                            item,
                            attachments,
                            active,
                            depth + 1,
                            paramName);
                    }

                    writer.WriteEndArray();
                }
                finally
                {
                    active.Remove(array);
                }

                return;

            case JsonValue jsonValue:
                _ = ReadJsonValue(jsonValue, paramName);
                jsonValue.WriteTo(writer);
                return;

            default:
                throw new NotSupportedException($"Unsupported JSON node type '{node.GetType().FullName}'.");
        }
    }

    private static void WriteDictionaryWithAttachments(
        Utf8JsonWriter writer,
        IEnumerable<KeyValuePair<string, object?>> pairs,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(pairs))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            writer.WriteStartObject();
            foreach (var pair in pairs)
            {
                writer.WritePropertyName(pair.Key);
                WriteValueWithAttachments(
                    writer,
                    pair.Value,
                    attachments,
                    active,
                    depth + 1,
                    paramName);
            }

            writer.WriteEndObject();
        }
        finally
        {
            active.Remove(pairs);
        }
    }

    private static void WriteNonGenericDictionaryWithAttachments(
        Utf8JsonWriter writer,
        IDictionary dictionary,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            writer.WriteStartObject();
            foreach (DictionaryEntry entry in dictionary)
            {
                writer.WritePropertyName(RequireStringKey(entry.Key));
                WriteValueWithAttachments(
                    writer,
                    entry.Value,
                    attachments,
                    active,
                    depth + 1,
                    paramName);
            }

            writer.WriteEndObject();
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static void WriteSequenceWithAttachments(
        Utf8JsonWriter writer,
        IEnumerable sequence,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            writer.WriteStartArray();
            foreach (var item in sequence)
            {
                WriteValueWithAttachments(
                    writer,
                    item,
                    attachments,
                    active,
                    depth + 1,
                    paramName);
            }

            writer.WriteEndArray();
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static JsonNode? ToJsonWithAttachmentsCore(
        object? value,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (value is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case byte[] bytes:
            {
                var index = attachments.Count;
                attachments.Add(CloneBytes(bytes));
                return new JsonObject
                {
                    [PlaceholderKey] = true,
                    [PlaceholderNumberKey] = index,
                };
            }
            case JsonNode node:
                return JsonNodeWithAttachments(node, attachments, active, depth, paramName);
            case JsonElement element:
                return ToJsonWithAttachmentsCore(
                    JsonElementToJsonNode(element, paramName),
                    attachments,
                    active,
                    depth,
                    paramName);
            case bool or string or sbyte or byte or short or ushort or int or uint or long or ulong or float or double or decimal:
                return ToJsonNodeCore(value, active, depth, paramName);
            case IDictionary<string, object?> dictionary:
                return DictionaryWithAttachments(dictionary, attachments, active, depth, paramName);
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                return DictionaryWithAttachments(readOnlyDictionary, attachments, active, depth, paramName);
            case IDictionary nonGenericDictionary:
                return NonGenericDictionaryWithAttachments(nonGenericDictionary, attachments, active, depth, paramName);
            case IEnumerable sequence:
                return SequenceWithAttachments(sequence, attachments, active, depth, paramName);
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static JsonNode? JsonNodeWithAttachments(
        JsonNode node,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        switch (node)
        {
            case JsonObject obj:
                if (!active.Add(obj))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var clone = new JsonObject();
                    foreach (var pair in obj)
                    {
                        clone[pair.Key] = ToJsonWithAttachmentsCore(
                            pair.Value,
                            attachments,
                            active,
                            depth + 1,
                            paramName);
                    }

                    return clone;
                }
                finally
                {
                    active.Remove(obj);
                }

            case JsonArray array:
                if (!active.Add(array))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var clone = new JsonArray();
                    foreach (var item in array)
                    {
                        clone.Add(ToJsonWithAttachmentsCore(item, attachments, active, depth + 1, paramName));
                    }

                    return clone;
                }
                finally
                {
                    active.Remove(array);
                }

            case JsonValue jsonValue:
                _ = ReadJsonValue(jsonValue, paramName);
                return jsonValue.DeepClone();

            default:
                throw new NotSupportedException($"Unsupported JSON node type '{node.GetType().FullName}'.");
        }
    }

    private static JsonObject DictionaryWithAttachments(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        var owner = pairs;
        if (!active.Add(owner))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var obj = new JsonObject();
            foreach (var pair in pairs)
            {
                obj[pair.Key] = ToJsonWithAttachmentsCore(pair.Value, attachments, active, depth + 1, paramName);
            }

            return obj;
        }
        finally
        {
            active.Remove(owner);
        }
    }

    private static JsonObject NonGenericDictionaryWithAttachments(
        IDictionary dictionary,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var obj = new JsonObject();
            foreach (DictionaryEntry entry in dictionary)
            {
                var key = RequireStringKey(entry.Key);
                obj[key] = ToJsonWithAttachmentsCore(entry.Value, attachments, active, depth + 1, paramName);
            }

            return obj;
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static JsonArray SequenceWithAttachments(
        IEnumerable sequence,
        List<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var array = new JsonArray();
            foreach (var item in sequence)
            {
                array.Add(ToJsonWithAttachmentsCore(item, attachments, active, depth + 1, paramName));
            }

            return array;
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static object? ReconstructAttachmentsCore(
        JsonNode? node,
        IReadOnlyList<byte[]> attachments,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (node is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (node)
        {
            case JsonObject obj:
                if (IsBinaryPlaceholder(obj))
                {
                    if (!obj.TryGetPropertyValue(PlaceholderNumberKey, out var numberNode)
                        || !TryGetPlaceholderIndex(numberNode, out var index))
                    {
                        throw new ArgumentException(
                            "Binary placeholder object must contain an integer 'num' property.",
                            paramName);
                    }

                    if (index < 0 || index >= attachments.Count)
                    {
                        throw new ArgumentException(
                            $"Binary placeholder index {index} is out of range for {attachments.Count} attachment(s).",
                            nameof(attachments));
                    }

                    var bytes = attachments[index]
                        ?? throw new ArgumentException($"Binary attachment at index {index} is null.", nameof(attachments));
                    return CloneBytes(bytes);
                }

                if (!active.Add(obj))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
                    foreach (var pair in obj)
                    {
                        dictionary[pair.Key] = ReconstructAttachmentsCore(
                            pair.Value,
                            attachments,
                            active,
                            depth + 1,
                            paramName);
                    }

                    return dictionary;
                }
                finally
                {
                    active.Remove(obj);
                }

            case JsonArray array:
                if (!active.Add(array))
                {
                    throw CyclicReference(paramName);
                }

                try
                {
                    var values = new object?[array.Count];
                    for (var index = 0; index < array.Count; index++)
                    {
                        values[index] = ReconstructAttachmentsCore(
                            array[index],
                            attachments,
                            active,
                            depth + 1,
                            paramName);
                    }

                    return values;
                }
                finally
                {
                    active.Remove(array);
                }

            case JsonValue jsonValue:
                return ReadJsonValue(jsonValue, paramName);

            default:
                throw new NotSupportedException($"Unsupported JSON node type '{node.GetType().FullName}'.");
        }
    }

    private static bool IsBinaryPlaceholder(JsonObject obj)
    {
        if (!obj.TryGetPropertyValue(PlaceholderKey, out var marker) || marker is not JsonValue value)
        {
            return false;
        }

        if (value.TryGetValue<JsonElement>(out var element))
        {
            return element.ValueKind == JsonValueKind.True;
        }

        return value.TryGetValue<bool>(out var boolean) && boolean;
    }

    private static bool TryGetPlaceholderIndex(JsonNode? node, out int index)
    {
        index = 0;
        if (node is null)
        {
            return false;
        }

        object? value;
        try
        {
            value = FromJsonNodeCore(
                node,
                new HashSet<object>(ReferenceEqualityComparer.Instance),
                0,
                PlaceholderNumberKey);
        }
        catch (Exception exception) when (exception is ArgumentException or NotSupportedException)
        {
            return false;
        }

        switch (value)
        {
            case int intValue:
                index = intValue;
                return true;
            case long longValue when longValue >= int.MinValue && longValue <= int.MaxValue:
                index = (int)longValue;
                return true;
            case ulong ulongValue when ulongValue <= int.MaxValue:
                index = (int)ulongValue;
                return true;
            case decimal decimalValue when decimalValue == decimal.Truncate(decimalValue)
                                           && decimalValue >= int.MinValue
                                           && decimalValue <= int.MaxValue:
                index = (int)decimalValue;
                return true;
            case double doubleValue when double.IsFinite(doubleValue)
                                        && doubleValue == Math.Truncate(doubleValue)
                                        && doubleValue >= int.MinValue
                                        && doubleValue <= int.MaxValue:
                index = (int)doubleValue;
                return true;
            default:
                return false;
        }
    }

    private static object? CloneCore(object? value, HashSet<object> active, int depth, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case JsonNode node:
                return CloneJsonNode(node, active, depth, paramName);
            case JsonElement element:
                _ = ReadJsonElementValue(element, paramName, depth);
                return element.Clone();
            case bool boolean:
                return boolean;
            case string text:
                return text;
            case sbyte number:
                return number;
            case byte number:
                return number;
            case short number:
                return number;
            case ushort number:
                return number;
            case int number:
                return number;
            case uint number:
                return number;
            case long number:
                return number;
            case ulong number:
                return number;
            case float number:
                ValidateFinite(number, paramName);
                return number;
            case double number:
                ValidateFinite(number, paramName);
                return number;
            case decimal number:
                return number;
            case byte[] bytes:
                return CloneBytes(bytes);
            case IDictionary<string, object?> dictionary:
                return DictionaryClone(dictionary, active, depth, paramName);
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                return DictionaryClone(readOnlyDictionary, active, depth, paramName);
            case IDictionary nonGenericDictionary:
                return NonGenericDictionaryClone(nonGenericDictionary, active, depth, paramName);
            case IEnumerable sequence:
                return SequenceClone(sequence, active, depth, paramName);
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static Dictionary<string, object?> DictionaryClone(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        var owner = pairs;
        if (!active.Add(owner))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var pair in pairs)
            {
                dictionary[pair.Key] = CloneCore(pair.Value, active, depth + 1, paramName);
            }

            return dictionary;
        }
        finally
        {
            active.Remove(owner);
        }
    }

    private static Dictionary<string, object?> NonGenericDictionaryClone(
        IDictionary dictionary,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var result = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (DictionaryEntry entry in dictionary)
            {
                var key = RequireStringKey(entry.Key);
                result[key] = CloneCore(entry.Value, active, depth + 1, paramName);
            }

            return result;
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static object?[] SequenceClone(IEnumerable sequence, HashSet<object> active, int depth, string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var values = new List<object?>();
            foreach (var item in sequence)
            {
                values.Add(CloneCore(item, active, depth + 1, paramName));
            }

            return values.ToArray();
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static object? NormalizeForCompare(object? value, HashSet<object> active, int depth, string paramName)
    {
        if (value is null)
        {
            return null;
        }

        CheckDepth(depth, paramName);

        switch (value)
        {
            case JsonNode node:
                return FromJsonNodeCore(node, active, depth, paramName);
            case JsonElement element:
                return ReadJsonElementValue(element, paramName, depth);
            case bool boolean:
                return boolean;
            case string text:
                return text;
            case sbyte number:
                return number;
            case byte number:
                return number;
            case short number:
                return number;
            case ushort number:
                return number;
            case int number:
                return number;
            case uint number:
                return number;
            case long number:
                return number;
            case ulong number:
                return number;
            case float number:
                ValidateFinite(number, paramName);
                return number;
            case double number:
                ValidateFinite(number, paramName);
                return number;
            case decimal number:
                return number;
            case byte[] bytes:
                return bytes;
            case IDictionary<string, object?> dictionary:
                return DictionaryForCompare(dictionary, active, depth, paramName);
            case IReadOnlyDictionary<string, object?> readOnlyDictionary:
                return DictionaryForCompare(readOnlyDictionary, active, depth, paramName);
            case IDictionary nonGenericDictionary:
                return NonGenericDictionaryForCompare(nonGenericDictionary, active, depth, paramName);
            case IEnumerable sequence:
                return SequenceForCompare(sequence, active, depth, paramName);
            default:
                throw UnsupportedType(value, paramName);
        }
    }

    private static Dictionary<string, object?> DictionaryForCompare(
        IEnumerable<KeyValuePair<string, object?>> pairs,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        var owner = pairs;
        if (!active.Add(owner))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var dictionary = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (var pair in pairs)
            {
                dictionary[pair.Key] = NormalizeForCompare(pair.Value, active, depth + 1, paramName);
            }

            return dictionary;
        }
        finally
        {
            active.Remove(owner);
        }
    }

    private static Dictionary<string, object?> NonGenericDictionaryForCompare(
        IDictionary dictionary,
        HashSet<object> active,
        int depth,
        string paramName)
    {
        if (!active.Add(dictionary))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var result = new Dictionary<string, object?>(StringComparer.Ordinal);
            foreach (DictionaryEntry entry in dictionary)
            {
                var key = RequireStringKey(entry.Key);
                result[key] = NormalizeForCompare(entry.Value, active, depth + 1, paramName);
            }

            return result;
        }
        finally
        {
            active.Remove(dictionary);
        }
    }

    private static object?[] SequenceForCompare(IEnumerable sequence, HashSet<object> active, int depth, string paramName)
    {
        if (!active.Add(sequence))
        {
            throw CyclicReference(paramName);
        }

        try
        {
            var values = new List<object?>();
            foreach (var item in sequence)
            {
                values.Add(NormalizeForCompare(item, active, depth + 1, paramName));
            }

            return values.ToArray();
        }
        finally
        {
            active.Remove(sequence);
        }
    }

    private static bool CompareNormalized(object? left, object? right)
    {
        if (ReferenceEquals(left, right))
        {
            return true;
        }

        if (left is null || right is null)
        {
            return false;
        }

        if (IsNumber(left) && IsNumber(right))
        {
            return NumberEquals(left, right);
        }

        switch (left)
        {
            case bool leftBoolean when right is bool rightBoolean:
                return leftBoolean == rightBoolean;
            case string leftString when right is string rightString:
                return string.Equals(leftString, rightString, StringComparison.Ordinal);
            case byte[] leftBytes when right is byte[] rightBytes:
                return leftBytes.AsSpan().SequenceEqual(rightBytes);
            case Dictionary<string, object?> leftDictionary when right is Dictionary<string, object?> rightDictionary:
            {
                if (leftDictionary.Count != rightDictionary.Count)
                {
                    return false;
                }

                foreach (var pair in leftDictionary)
                {
                    if (!rightDictionary.TryGetValue(pair.Key, out var rightValue)
                        || !CompareNormalized(pair.Value, rightValue))
                    {
                        return false;
                    }
                }

                return true;
            }
            case object?[] leftArray when right is object?[] rightArray:
            {
                if (leftArray.Length != rightArray.Length)
                {
                    return false;
                }

                for (var index = 0; index < leftArray.Length; index++)
                {
                    if (!CompareNormalized(leftArray[index], rightArray[index]))
                    {
                        return false;
                    }
                }

                return true;
            }
            default:
                return false;
        }
    }

    private static bool IsNumber(object value) =>
        value is sbyte or byte or short or ushort or int or uint or long or ulong or float or double or decimal;

    private static bool NumberEquals(object left, object right)
    {
        if (left is float or double && right is float or double)
        {
            return ToDouble(left) == ToDouble(right);
        }

        return TryToDecimal(left, out var leftDecimal)
               && TryToDecimal(right, out var rightDecimal)
               && leftDecimal == rightDecimal;
    }

    private static double ToDouble(object value) => value switch
    {
        float single => single,
        double number => number,
        _ => Convert.ToDouble(value, CultureInfo.InvariantCulture),
    };

    private static bool TryToDecimal(object value, out decimal result)
    {
        switch (value)
        {
            case sbyte number:
                result = number;
                return true;
            case byte number:
                result = number;
                return true;
            case short number:
                result = number;
                return true;
            case ushort number:
                result = number;
                return true;
            case int number:
                result = number;
                return true;
            case uint number:
                result = number;
                return true;
            case long number:
                result = number;
                return true;
            case ulong number:
                result = number;
                return true;
            case decimal number:
                result = number;
                return true;
            case float single:
                return TryFromDouble(single, out result);
            case double number:
                return TryFromDouble(number, out result);
            default:
                result = 0m;
                return false;
        }
    }

    private static bool TryFromDouble(double value, out decimal result)
    {
        if (!double.IsFinite(value))
        {
            result = 0m;
            return false;
        }

        try
        {
            result = (decimal)value;
            return value == 0d || result != 0m;
        }
        catch (OverflowException)
        {
            result = 0m;
            return false;
        }
    }

    private static double DecimalToMsgPackDouble(decimal value)
    {
        var converted = (double)value;
        if (!double.IsFinite(converted))
        {
            throw new NotSupportedException(
                $"Decimal value '{value.ToString(CultureInfo.InvariantCulture)}' cannot be represented as a finite MsgPack double.");
        }

        try
        {
            if ((decimal)converted != value)
            {
                throw new NotSupportedException(
                    $"Decimal value '{value.ToString(CultureInfo.InvariantCulture)}' cannot be represented losslessly as a MsgPack number (MsgPack supports IEEE-754 double only).");
            }
        }
        catch (OverflowException)
        {
            throw new NotSupportedException(
                $"Decimal value '{value.ToString(CultureInfo.InvariantCulture)}' cannot be represented losslessly as a MsgPack number (MsgPack supports IEEE-754 double only).");
        }

        return converted;
    }

    private static byte[] CloneBytes(byte[] bytes) => (byte[])bytes.Clone();

    private static string RequireStringKey(object? key)
    {
        if (key is string text)
        {
            return text;
        }

        throw new NotSupportedException(
            $"Object keys must be string values; found key of type '{key?.GetType().FullName ?? "null"}'.");
    }

    private static void CheckDepth(int depth, string paramName)
    {
        if (depth > MaxDepth)
        {
            throw new ArgumentException(
                $"Protocol value nesting exceeds the maximum supported depth of {MaxDepth}.",
                paramName);
        }
    }

    private static void ValidateFinite(float value, string paramName)
    {
        if (!float.IsFinite(value))
        {
            throw new ArgumentException(
                "Non-finite floating point values (NaN, Infinity) are not supported; protocol values require finite numbers.",
                paramName);
        }
    }

    private static void ValidateFinite(double value, string paramName)
    {
        if (!double.IsFinite(value))
        {
            throw new ArgumentException(
                "Non-finite floating point values (NaN, Infinity) are not supported; protocol values require finite numbers.",
                paramName);
        }
    }

    private static ArgumentException CyclicReference(string paramName) =>
        new("Cyclic reference detected while converting a protocol value. Cyclic objects are not supported.", paramName);

    private static NotSupportedException UnsupportedType(object value, string paramName) =>
        new($"Unsupported protocol value type '{value.GetType().FullName}'. Supported values are null, bool, string, finite numbers, byte[], JsonNode, JsonElement, string-keyed dictionaries and sequences.");

    private static string DescribeNodeKind(JsonNode? node) => node switch
    {
        null => "null",
        JsonObject => "object",
        JsonArray => "array",
        JsonValue value => value.GetValueKind().ToString().ToLowerInvariant(),
        _ => node.GetType().Name,
    };
}
