// Socket.IO v5 text parser/encoder and payload validation helpers
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Socket.IO protocol v5 text wire codec matching <c>socket.io-parser@4.2.7</c> encoding order and
/// payload validation rules.
/// </summary>
/// <remarks>
/// <para>
/// Decoded/encoded wire format is
/// <c>&lt;type&gt;[&lt;attachments&gt;-][&lt;namespace&gt;,][&lt;ack id&gt;]&lt;json&gt;</c>.
/// Attachment counts are only valid on <see cref="SocketIoPacketType.BinaryEvent"/> and
/// <see cref="SocketIoPacketType.BinaryAck"/>, must be positive, and are limited to
/// <see cref="MaxAttachments"/> by default (Node's <c>Decoder</c> default <c>maxAttachments</c>).
/// </para>
/// <para>
/// Payload validation is strict per packet type: CONNECT accepts an optional JSON object;
/// DISCONNECT accepts no payload; CONNECT_ERROR requires a JSON string or object; EVENT/BINARY_EVENT
/// require a non-empty array whose first element is a number or a non-reserved event name; ACK and
/// BINARY_ACK require a JSON array (including the empty array <c>[]</c>).
/// </para>
/// <para>
/// Binary placeholders are validated only as JSON here; attachment reconstruction is handled by the
/// binary layer and is intentionally out of scope for this codec.
/// </para>
/// </remarks>
public static class SocketIoParser
{
    /// <summary>Socket.IO protocol version implemented by this codec (<c>protocol = 5</c>).</summary>
    public const int ProtocolVersion = 5;

    /// <summary>Default maximum number of binary attachments accepted by the parser (Node default 10).</summary>
    public const int MaxAttachments = 10;

    /// <summary>Close reason used when a malformed Socket.IO packet is mapped to connection shutdown.</summary>
    public const string ParseErrorCloseReason = SocketIoParseException.DefaultCloseReason;

    private static readonly JsonSerializerOptions JsonWriteOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        MaxDepth = ProtocolValue.MaxDepth,
        WriteIndented = false,
    };

    private static readonly JsonDocumentOptions JsonReadOptions = new()
    {
        MaxDepth = ProtocolValue.MaxDepth,
        AllowTrailingCommas = false,
        CommentHandling = JsonCommentHandling.Disallow,
    };

    private static readonly HashSet<string> ReservedEventNames = new(StringComparer.Ordinal)
    {
        "connect",
        "connect_error",
        "disconnect",
        "disconnecting",
        "newListener",
        "removeListener",
    };

    /// <summary>
    /// Decodes a Socket.IO v5 text wire string using the default attachment limit.
    /// </summary>
    /// <param name="raw">Socket.IO wire string (without the Engine.IO <c>4</c> message prefix).</param>
    /// <returns>Decoded packet with canonical JSON payload text and validated payload shape.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="SocketIoParseException">The packet is malformed or its payload shape is invalid.</exception>
    public static SocketIoPacket Decode(string raw) => Decode(raw, MaxAttachments);

    /// <summary>
    /// Decodes a Socket.IO v5 text wire string with an explicit attachment limit.
    /// </summary>
    /// <param name="raw">Socket.IO wire string (without the Engine.IO <c>4</c> message prefix).</param>
    /// <param name="maxAttachments">Maximum accepted attachment count (positive).</param>
    /// <returns>Decoded packet with canonical JSON payload text and validated payload shape.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAttachments"/> is not positive.</exception>
    /// <exception cref="SocketIoParseException">The packet is malformed or its payload shape is invalid.</exception>
    public static SocketIoPacket Decode(string raw, int maxAttachments)
    {
        ArgumentNullException.ThrowIfNull(raw);
        if (maxAttachments < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxAttachments),
                maxAttachments,
                "maxAttachments must be a positive integer.");
        }

        if (raw.Length == 0)
        {
            throw ParseError("Empty Socket.IO packet.");
        }

        var typeCharacter = raw[0];
        if (typeCharacter < '0' || typeCharacter > '6')
        {
            throw ParseError($"Unknown Socket.IO packet type '{typeCharacter}'.");
        }

        var type = (SocketIoPacketType)(typeCharacter - '0');
        var index = 1;
        var attachments = 0;

        if (IsBinary(type))
        {
            var start = index;
            while (index < raw.Length && raw[index] != '-')
            {
                if (!IsAsciiDigit(raw[index]))
                {
                    throw ParseError("Illegal binary attachment count.");
                }

                index++;
            }

            if (index >= raw.Length || raw[index] != '-')
            {
                throw ParseError("Illegal binary attachment count: missing '-' delimiter.");
            }

            var attachmentText = raw[start..index];
            if (attachmentText.Length == 0
                || !int.TryParse(
                    attachmentText,
                    NumberStyles.None,
                    CultureInfo.InvariantCulture,
                    out var parsedAttachments))
            {
                throw ParseError("Illegal binary attachment count.");
            }

            if (parsedAttachments < 1)
            {
                throw ParseError("Illegal binary attachment count: must be at least 1.");
            }

            if (parsedAttachments > maxAttachments)
            {
                throw ParseError(
                    $"Too many binary attachments: {parsedAttachments} exceeds limit {maxAttachments}.");
            }

            attachments = parsedAttachments;
            index++;
        }

        var @namespace = "/";
        if (index < raw.Length && raw[index] == '/')
        {
            var start = index;
            var commaIndex = raw.IndexOf(',', index);
            if (commaIndex >= 0)
            {
                @namespace = raw[start..commaIndex];
                index = commaIndex + 1;
            }
            else
            {
                @namespace = raw[start..];
                index = raw.Length;
            }

            if (!IsValidNamespace(@namespace))
            {
                throw ParseError($"Invalid namespace '{@namespace}'.");
            }
        }

        int? id = null;
        if (index < raw.Length && IsAsciiDigit(raw[index]))
        {
            var start = index;
            while (index < raw.Length && IsAsciiDigit(raw[index]))
            {
                index++;
            }

            var idText = raw[start..index];
            if (!int.TryParse(idText, NumberStyles.None, CultureInfo.InvariantCulture, out var parsedId))
            {
                throw ParseError($"Invalid acknowledgement id '{idText}'.");
            }

            id = parsedId;
        }

        string data;
        if (index < raw.Length)
        {
            var payload = ParseJson(raw[index..]);
            if (!IsPayloadValid(type, payload, payloadPresent: true))
            {
                throw ParseError($"Invalid payload for Socket.IO packet type '{type}'.");
            }

            data = SerializeJson(payload);
        }
        else
        {
            if (!IsPayloadValid(type, null, payloadPresent: false))
            {
                throw ParseError($"Missing payload for Socket.IO packet type '{type}'.");
            }

            data = string.Empty;
        }

        return new SocketIoPacket(type, @namespace, data, id, attachments);
    }

    /// <summary>
    /// Encodes a packet into Socket.IO v5 text wire format and validates its namespace, payload shape
    /// and attachment count.
    /// </summary>
    /// <param name="packet">Packet to encode.</param>
    /// <returns>Socket.IO wire string without the Engine.IO <c>4</c> message prefix.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="packet"/> is <see langword="null"/>.</exception>
    /// <exception cref="SocketIoParseException">The packet is not valid for Socket.IO protocol v5.</exception>
    public static string Encode(SocketIoPacket packet)
    {
        ArgumentNullException.ThrowIfNull(packet);

        if ((byte)packet.Type > (byte)SocketIoPacketType.BinaryAck)
        {
            throw ParseError($"Unknown Socket.IO packet type '{(byte)packet.Type}'.");
        }

        if (!IsValidNamespace(packet.Namespace))
        {
            throw ParseError($"Invalid namespace '{packet.Namespace}'.");
        }

        if (packet.Id is < 0)
        {
            throw ParseError("Acknowledgement id must be non-negative.");
        }

        if (packet.Attachments < 0)
        {
            throw ParseError("Binary attachment count must be non-negative.");
        }

        var isBinary = IsBinary(packet.Type);
        if (isBinary)
        {
            if (packet.Attachments < 1)
            {
                throw ParseError($"{packet.Type} requires at least one binary attachment.");
            }

            if (packet.Attachments > MaxAttachments)
            {
                throw ParseError(
                    $"Too many binary attachments: {packet.Attachments} exceeds limit {MaxAttachments}.");
            }
        }
        else if (packet.Attachments != 0)
        {
            throw ParseError($"{packet.Type} cannot declare binary attachments.");
        }

        string json;
        if (!string.IsNullOrEmpty(packet.Data))
        {
            var payload = ParseJson(packet.Data);
            if (!IsPayloadValid(packet.Type, payload, payloadPresent: true))
            {
                throw ParseError($"Invalid payload for Socket.IO packet type '{packet.Type}'.");
            }

            json = SerializeJson(payload);
        }
        else
        {
            if (!IsPayloadValid(packet.Type, null, payloadPresent: false))
            {
                throw ParseError($"Missing payload for Socket.IO packet type '{packet.Type}'.");
            }

            json = string.Empty;
        }

        var builder = new StringBuilder();
        builder.Append((char)('0' + (int)packet.Type));

        if (isBinary)
        {
            builder.Append(packet.Attachments.ToString(CultureInfo.InvariantCulture));
            builder.Append('-');
        }

        if (!string.Equals(packet.Namespace, "/", StringComparison.Ordinal))
        {
            builder.Append(packet.Namespace);
            builder.Append(',');
        }

        if (packet.Id.HasValue)
        {
            builder.Append(packet.Id.Value.ToString(CultureInfo.InvariantCulture));
        }

        builder.Append(json);
        return builder.ToString();
    }

    /// <summary>
    /// Validates a Socket.IO namespace string at the dispatch/encode boundary. Namespaces must be
    /// non-empty, start with <c>/</c>, and contain no comma or whitespace characters.
    /// </summary>
    /// <param name="namespace">Namespace string to validate.</param>
    /// <returns><see langword="true"/> when the namespace is valid.</returns>
    public static bool IsValidNamespace(string? @namespace)
    {
        if (string.IsNullOrEmpty(@namespace) || @namespace[0] != '/')
        {
            return false;
        }

        foreach (var character in @namespace)
        {
            if (character == ',' || char.IsWhiteSpace(character) || char.IsControl(character))
            {
                return false;
            }
        }

        return true;
    }

    internal static JsonNode? ParsePayloadNode(string data)
    {
        ArgumentNullException.ThrowIfNull(data);
        return ParseJson(data);
    }

    private static bool IsBinary(SocketIoPacketType type) =>
        type is SocketIoPacketType.BinaryEvent or SocketIoPacketType.BinaryAck;

    private static bool IsAsciiDigit(char character) => character >= '0' && character <= '9';

    private static bool IsPayloadValid(SocketIoPacketType type, JsonNode? payload, bool payloadPresent)
    {
        switch (type)
        {
            case SocketIoPacketType.Connect:
                return !payloadPresent
                    || (payload is not null && payload.GetValueKind() == JsonValueKind.Object);

            case SocketIoPacketType.Disconnect:
                return !payloadPresent;

            case SocketIoPacketType.ConnectError:
                if (!payloadPresent || payload is null)
                {
                    return false;
                }

                var errorKind = payload.GetValueKind();
                return errorKind is JsonValueKind.String or JsonValueKind.Object;

            case SocketIoPacketType.Event:
            case SocketIoPacketType.BinaryEvent:
                if (!payloadPresent || payload is not JsonArray eventArray || eventArray.Count == 0)
                {
                    return false;
                }

                var eventName = eventArray[0];
                if (eventName is null)
                {
                    return false;
                }

                var eventNameKind = eventName.GetValueKind();
                if (eventNameKind == JsonValueKind.Number)
                {
                    return true;
                }

                if (eventNameKind == JsonValueKind.String)
                {
                    var name = ReadString(eventName);
                    return name is not null && !ReservedEventNames.Contains(name);
                }

                return false;

            case SocketIoPacketType.Ack:
            case SocketIoPacketType.BinaryAck:
                return payloadPresent && payload is JsonArray;

            default:
                return false;
        }
    }

    private static string? ReadString(JsonNode node)
    {
        if (node is not JsonValue value)
        {
            return null;
        }

        if (value.TryGetValue<JsonElement>(out var element))
        {
            return element.ValueKind == JsonValueKind.String ? element.GetString() : null;
        }

        return value.TryGetValue<string>(out var text) ? text : null;
    }

    private static JsonNode? ParseJson(string json)
    {
        try
        {
            return JsonNode.Parse(
                json,
                nodeOptions: new JsonNodeOptions { PropertyNameCaseInsensitive = false },
                documentOptions: JsonReadOptions);
        }
        catch (JsonException exception)
        {
            throw ParseError("Invalid Socket.IO JSON payload.", exception);
        }
        catch (ArgumentException exception)
        {
            throw ParseError("Invalid Socket.IO JSON payload.", exception);
        }
    }

    private static string SerializeJson(JsonNode? node) =>
        node is null ? "null" : node.ToJsonString(JsonWriteOptions);

    private static SocketIoParseException ParseError(string message) => new(message);

    private static SocketIoParseException ParseError(string message, Exception innerException) =>
        new(message, innerException);
}
