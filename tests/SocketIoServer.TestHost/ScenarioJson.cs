using System.Globalization;
using System.Text.Json;
using System.Text.Json.Nodes;
using Microsoft.AspNetCore.Http;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.TestHostApp;

internal static class ScenarioJson
{
    public static Dictionary<string, object?>? TryDictionary(object? value)
    {
        if (value is null)
        {
            return null;
        }

        if (value is Dictionary<string, object?> dictionary)
        {
            return dictionary;
        }

        if (value is IDictionary<string, object?> readOnly)
        {
            return new Dictionary<string, object?>(readOnly, StringComparer.Ordinal);
        }

        if (value is JsonObject jsonObject)
        {
            return ProtocolValue.FromJsonObject(jsonObject);
        }

        if (value is JsonElement element && element.ValueKind == JsonValueKind.Object)
        {
            return ProtocolValue.FromJsonElement(element) as Dictionary<string, object?>;
        }

        try
        {
            return ProtocolValue.ToDictionary(value);
        }
        catch
        {
            return null;
        }
    }

    public static object?[] ToArgs(object? value)
    {
        if (value is null)
        {
            return Array.Empty<object?>();
        }

        if (value is object?[] array)
        {
            return array;
        }

        if (value is JsonArray jsonArray)
        {
            var result = new object?[jsonArray.Count];
            for (var index = 0; index < jsonArray.Count; index++)
            {
                result[index] = jsonArray[index] is null ? null : ProtocolValue.FromJsonNode(jsonArray[index]);
            }

            return result;
        }

        if (value is JsonElement element && element.ValueKind == JsonValueKind.Array)
        {
            return element.EnumerateArray().Select(item => ProtocolValue.FromJsonElement(item)).ToArray();
        }

        if (value is System.Collections.IEnumerable sequence and not string and not byte[])
        {
            var list = new List<object?>();
            foreach (var item in sequence)
            {
                list.Add(item);
            }

            return list.ToArray();
        }

        return new[] { value };
    }

    public static object? ConvertElement(JsonElement element) => ProtocolValue.FromJsonElement(element);

    public static string? GetString(IDictionary<string, object?>? dictionary, string key)
    {
        if (dictionary is null || !dictionary.TryGetValue(key, out var value) || value is null)
        {
            return null;
        }

        return value switch
        {
            string text => text,
            JsonValue jsonValue when jsonValue.TryGetValue<string>(out var jsonText) => jsonText,
            _ => Convert.ToString(value, CultureInfo.InvariantCulture),
        };
    }

    public static int? GetInt(IDictionary<string, object?>? dictionary, string key)
    {
        if (dictionary is null || !dictionary.TryGetValue(key, out var value) || value is null)
        {
            return null;
        }

        return value switch
        {
            int number => number,
            long number => checked((int)number),
            double number => (int)number,
            JsonValue jsonValue when jsonValue.TryGetValue<int>(out var jsonNumber) => jsonNumber,
            string text when int.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) => parsed,
            _ => null,
        };
    }

    public static long? GetLong(IDictionary<string, object?>? dictionary, string key)
    {
        if (dictionary is null || !dictionary.TryGetValue(key, out var value) || value is null)
        {
            return null;
        }

        return value switch
        {
            int number => number,
            long number => number,
            double number => (long)number,
            JsonValue jsonValue when jsonValue.TryGetValue<long>(out var jsonNumber) => jsonNumber,
            string text when long.TryParse(text, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) => parsed,
            _ => null,
        };
    }

    public static bool? GetBool(IDictionary<string, object?>? dictionary, string key)
    {
        if (dictionary is null || !dictionary.TryGetValue(key, out var value) || value is null)
        {
            return null;
        }

        return value switch
        {
            bool flag => flag,
            JsonValue jsonValue when jsonValue.TryGetValue<bool>(out var jsonFlag) => jsonFlag,
            _ => null,
        };
    }

    public static string? GetString(JsonElement element, string property)
    {
        if (!element.TryGetProperty(property, out var value) || value.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            return null;
        }

        return value.ValueKind == JsonValueKind.String ? value.GetString() : value.ToString();
    }

    public static int? GetInt(JsonElement element, string property)
    {
        if (!element.TryGetProperty(property, out var value))
        {
            return null;
        }

        if (value.ValueKind == JsonValueKind.Number && value.TryGetInt32(out var number))
        {
            return number;
        }

        if (value.ValueKind == JsonValueKind.String
            && int.TryParse(value.GetString(), NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed))
        {
            return parsed;
        }

        return null;
    }

    public static bool GetBool(JsonElement element, string property, bool defaultValue = false)
    {
        if (!element.TryGetProperty(property, out var value))
        {
            return defaultValue;
        }

        return value.ValueKind switch
        {
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.String when bool.TryParse(value.GetString(), out var parsed) => parsed,
            _ => defaultValue,
        };
    }

    public static object?[] GetArgs(JsonElement element, string property = "args")
    {
        if (!element.TryGetProperty(property, out var args) || args.ValueKind is JsonValueKind.Null or JsonValueKind.Undefined)
        {
            return Array.Empty<object?>();
        }

        if (args.ValueKind != JsonValueKind.Array)
        {
            return new[] { ConvertElement(args) };
        }

        return args.EnumerateArray().Select(ConvertElement).ToArray();
    }

    public static Dictionary<string, object?> SerializeHandshake(SocketIoHandshake handshake)
    {
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["address"] = handshake.Address,
            ["auth"] = handshake.Auth,
            ["headers"] = handshake.Headers,
            ["issued"] = handshake.Issued,
            ["query"] = handshake.Query,
            ["secure"] = handshake.Secure,
            ["url"] = handshake.Url,
            ["xdomain"] = handshake.Xdomain,
        };
    }

    public static Dictionary<string, object?> SerializeSocket(ISocketIoRemoteSocket socket)
    {
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["id"] = socket.Id,
            ["isLocal"] = socket.IsLocal,
            ["rooms"] = socket.Rooms.OrderBy(room => room, StringComparer.Ordinal).ToArray(),
            ["data"] = socket.Data,
            ["handshake"] = SerializeHandshake(socket.Handshake),
        };
    }

    public static Dictionary<string, object?> SerializeSocket(Queeny.Registry.Protocol.SocketIo.SocketIoSocket socket)
    {
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["id"] = socket.Id,
            ["isLocal"] = true,
            ["rooms"] = socket.Rooms.OrderBy(room => room, StringComparer.Ordinal).ToArray(),
            ["data"] = socket.Data,
            ["handshake"] = SerializeHandshake(socket.Handshake),
        };
    }

    public static JsonObject? AuthObject(SocketIoHandshake handshake) => handshake.Auth;

    public static string? ReadHeader(SocketIoHandshake handshake, string name)
    {
        return handshake.Headers.TryGetValue(name, out var value) ? value : null;
    }

    public static string? ReadQuery(SocketIoHandshake handshake, string name)
    {
        return handshake.Query.TryGetValue(name, out var value) ? value : null;
    }

    public static string? GetJsonString(JsonObject? obj, string key)
    {
        if (obj is not null && obj.TryGetPropertyValue(key, out var node) && node is JsonValue value
            && value.TryGetValue<string>(out var text))
        {
            return text;
        }

        return null;
    }

    public static string? GetAuthString(SocketIoHandshake handshake, string name)
    {
        if (handshake.Auth.TryGetPropertyValue(name, out var node) && node is not null)
        {
            if (node is JsonValue value && value.TryGetValue<string>(out var text))
            {
                return text;
            }

            return node.ToJsonString();
        }

        return null;
    }

    public static bool GetAuthBool(SocketIoHandshake handshake, string name)
    {
        if (handshake.Auth.TryGetPropertyValue(name, out var node) && node is JsonValue value)
        {
            if (value.TryGetValue<bool>(out var flag))
            {
                return flag;
            }

            if (value.TryGetValue<string>(out var text))
            {
                return text.Equals("true", StringComparison.OrdinalIgnoreCase);
            }
        }

        return false;
    }

    public static string? GetAuthString(IDictionary<string, object?>? value, string name) => GetString(value, name);

    public static int? GetAuthInt(IDictionary<string, object?>? value, string name) => GetInt(value, name);
}

internal static class ControlHttp
{
    public static async Task<JsonElement> ReadJsonObjectAsync(HttpContext context)
    {
        using var reader = new StreamReader(context.Request.Body);
        var text = await reader.ReadToEndAsync(context.RequestAborted);
        if (string.IsNullOrWhiteSpace(text))
        {
            using var empty = JsonDocument.Parse("{}");
            return empty.RootElement.Clone();
        }

        try
        {
            using var document = JsonDocument.Parse(text);
            if (document.RootElement.ValueKind != JsonValueKind.Object)
            {
                throw new ArgumentException("Control request body must be a JSON object.");
            }

            return document.RootElement.Clone();
        }
        catch (JsonException exception)
        {
            throw new ArgumentException($"Invalid JSON control request body: {exception.Message}");
        }
    }

    public static async Task WriteJsonAsync(HttpContext context, int statusCode, object payload)
    {
        context.Response.StatusCode = statusCode;
        context.Response.ContentType = "application/json; charset=utf-8";
        await context.Response.WriteAsync(JsonSerializer.Serialize(payload), context.RequestAborted);
    }

    public static async Task WriteErrorAsync(HttpContext context, int statusCode, string message)
    {
        await WriteJsonAsync(context, statusCode, new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["ok"] = false,
            ["error"] = message,
        });
    }
}
