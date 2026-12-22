// Socket.IO v5 text parser/encoder and payload validation helpers
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;

namespace SocketIo.Protocol.SocketIo;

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

        ParseHeader(
            raw,
            maxAttachments,
            out var type,
            out var @namespace,
            out var id,
            out var attachments,
            out var payloadIndex);

        string data;
        if (payloadIndex < raw.Length)
        {
            var payload = ParseJson(raw[payloadIndex..]);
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

    internal static bool IsReservedEventName(string eventName) => ReservedEventNames.Contains(eventName);

    internal static SocketIoDecodedPacket DecodeEventOrAckUtf8(ReadOnlyMemory<byte> raw, int maxAttachments)
    {
        if (raw.IsEmpty)
        {
            throw ParseError("Empty Socket.IO packet.");
        }

        var span = raw.Span;
        var first = span[0];
        if (first < (byte)'0' || first > (byte)'6')
        {
            throw ParseError($"Unknown Socket.IO packet type '{(char)first}'.");
        }

        var type = (SocketIoPacketType)(first - (byte)'0');
        var index = 1;
        var @namespace = "/";
        if (index < span.Length && span[index] == (byte)'/')
        {
            var start = index;
            var commaIndex = span[start..].IndexOf((byte)',');
            if (commaIndex >= 0)
            {
                @namespace = Encoding.UTF8.GetString(span.Slice(start, commaIndex));
                index = start + commaIndex + 1;
            }
            else
            {
                @namespace = Encoding.UTF8.GetString(span[start..]);
                index = span.Length;
            }

            if (!IsValidNamespace(@namespace))
            {
                throw ParseError($"Invalid namespace '{@namespace}'.");
            }
        }

        int? id = null;
        if (index < span.Length && IsAsciiDigitByte(span[index]))
        {
            var start = index;
            long parsed = 0;
            var overflow = false;
            while (index < span.Length && IsAsciiDigitByte(span[index]))
            {
                var digit = span[index] - (byte)'0';
                if (!overflow)
                {
                    if (parsed > (int.MaxValue - digit) / 10)
                    {
                        overflow = true;
                    }
                    else
                    {
                        parsed = (parsed * 10) + digit;
                    }
                }

                index++;
            }

            if (overflow)
            {
                var idText = Encoding.UTF8.GetString(span[start..index]);
                throw ParseError($"Invalid acknowledgement id '{idText}'.");
            }

            id = (int)parsed;
        }

        if (index >= span.Length)
        {
            throw ParseError($"Missing payload for Socket.IO packet type '{type}'.");
        }

        var payloadMemory = raw[index..];
        if (type is SocketIoPacketType.Event or SocketIoPacketType.Ack
            && TryParseSimpleJsonArrayUtf8(payloadMemory.Span, out var simplePayload)
            && IsSimplePayloadValid(type, simplePayload))
        {
            return new SocketIoDecodedPacket(type, @namespace, id, simplePayload, 0);
        }

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(payloadMemory, JsonReadOptions);
        }
        catch (JsonException exception)
        {
            throw ParseError("Invalid Socket.IO JSON payload.", exception);
        }
        catch (ArgumentException exception)
        {
            throw ParseError("Invalid Socket.IO JSON payload.", exception);
        }

        using (document)
        {
            var root = document.RootElement;
            if (!IsPayloadValidElement(type, root, payloadPresent: true))
            {
                throw ParseError($"Invalid payload for Socket.IO packet type '{type}'.");
            }

            object? payload;
            try
            {
                payload = ProtocolValue.FromJsonElement(root);
            }
            catch (Exception exception) when (exception is ArgumentException or NotSupportedException or JsonException)
            {
                throw ParseError("Invalid Socket.IO JSON payload.", exception);
            }

            return new SocketIoDecodedPacket(type, @namespace, id, payload, 0);
        }
    }

    private static bool TryParseSimpleJsonArrayUtf8(ReadOnlySpan<byte> json, out object?[] values)
    {
        values = Array.Empty<object?>();
        var index = 0;
        SkipJsonWhitespaceUtf8(json, ref index);
        if (index >= json.Length || json[index] != (byte)'[')
        {
            return false;
        }

        index++;
        SkipJsonWhitespaceUtf8(json, ref index);
        if (index < json.Length && json[index] == (byte)']')
        {
            index++;
            SkipJsonWhitespaceUtf8(json, ref index);
            return index == json.Length;
        }

        var items = new object?[4];
        var count = 0;
        while (true)
        {
            SkipJsonWhitespaceUtf8(json, ref index);
            if (index >= json.Length || !TryParseSimpleJsonValueUtf8(json, ref index, out var value))
            {
                return false;
            }

            if (count == items.Length)
            {
                Array.Resize(ref items, items.Length * 2);
            }

            items[count++] = value;
            SkipJsonWhitespaceUtf8(json, ref index);
            if (index >= json.Length)
            {
                return false;
            }

            if (json[index] == (byte)',')
            {
                index++;
                continue;
            }

            if (json[index] != (byte)']')
            {
                return false;
            }

            index++;
            break;
        }

        SkipJsonWhitespaceUtf8(json, ref index);
        if (index != json.Length)
        {
            return false;
        }

        if (count != items.Length)
        {
            Array.Resize(ref items, count);
        }

        values = items;
        return true;
    }

    private static bool TryParseSimpleJsonValueUtf8(
        ReadOnlySpan<byte> json,
        ref int index,
        out object? value)
    {
        value = null;
        var current = json[index];
        if (current == (byte)'"')
        {
            var start = index + 1;
            var end = start;
            while (end < json.Length && json[end] != (byte)'"')
            {
                var character = json[end];
                if (character < 0x20 || character > 0x7E || character == (byte)'\\')
                {
                    return false;
                }

                end++;
            }

            if (end >= json.Length)
            {
                return false;
            }

            value = Encoding.UTF8.GetString(json[start..end]);
            index = end + 1;
            return true;
        }

        if (current == (byte)'-' || (current >= (byte)'0' && current <= (byte)'9'))
        {
            var start = index;
            var negative = current == (byte)'-';
            if (negative)
            {
                index++;
            }

            if (index >= json.Length)
            {
                return false;
            }

            var digitsStart = index;
            ulong magnitude = 0;
            var overflow = false;
            while (index < json.Length && json[index] >= (byte)'0' && json[index] <= (byte)'9')
            {
                var digit = (ulong)(json[index] - (byte)'0');
                if (!overflow)
                {
                    if (magnitude > (ulong.MaxValue - digit) / 10)
                    {
                        overflow = true;
                    }
                    else
                    {
                        magnitude = (magnitude * 10) + digit;
                    }
                }

                index++;
            }

            if (index == digitsStart
                || (index - digitsStart > 1 && json[digitsStart] == (byte)'0')
                || (index < json.Length && json[index] is (byte)'.' or (byte)'e' or (byte)'E')
                || overflow)
            {
                return false;
            }

            if (negative)
            {
                if (magnitude > 9223372036854775808UL)
                {
                    return false;
                }

                value = magnitude == 9223372036854775808UL
                    ? long.MinValue
                    : -(long)magnitude;
            }
            else
            {
                if (magnitude > (ulong)long.MaxValue)
                {
                    return false;
                }

                value = (long)magnitude;
            }

            return true;
        }

        if (MatchesLiteralUtf8(json, index, "true"u8))
        {
            value = true;
            index += 4;
            return true;
        }

        if (MatchesLiteralUtf8(json, index, "false"u8))
        {
            value = false;
            index += 5;
            return true;
        }

        if (MatchesLiteralUtf8(json, index, "null"u8))
        {
            index += 4;
            return true;
        }

        return false;
    }

    private static bool IsAsciiDigitByte(byte value) => value >= (byte)'0' && value <= (byte)'9';

    private static bool MatchesLiteralUtf8(ReadOnlySpan<byte> json, int index, ReadOnlySpan<byte> literal) =>
        json.Length - index >= literal.Length
        && json.Slice(index, literal.Length).SequenceEqual(literal);

    private static void SkipJsonWhitespaceUtf8(ReadOnlySpan<byte> json, ref int index)
    {
        while (index < json.Length
            && json[index] is (byte)' ' or (byte)'\t' or (byte)'\r' or (byte)'\n')
        {
            index++;
        }
    }

    internal static SocketIoDecodedPacket DecodeNonBinaryForReconstructor(string raw, int maxAttachments)
    {
        ArgumentNullException.ThrowIfNull(raw);
        if (maxAttachments < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxAttachments),
                maxAttachments,
                "maxAttachments must be a positive integer.");
        }

        ParseHeader(
            raw,
            maxAttachments,
            out var type,
            out var @namespace,
            out var id,
            out var attachments,
            out var payloadIndex);

        if (payloadIndex >= raw.Length)
        {
            if (!IsPayloadValid(type, null, payloadPresent: false))
            {
                throw ParseError($"Missing payload for Socket.IO packet type '{type}'.");
            }

            return new SocketIoDecodedPacket(type, @namespace, id, null, attachments);
        }

        if (type is SocketIoPacketType.Event or SocketIoPacketType.Ack
            && TryParseSimpleJsonArray(raw.AsSpan(payloadIndex), out var simplePayload)
            && IsSimplePayloadValid(type, simplePayload))
        {
            return new SocketIoDecodedPacket(type, @namespace, id, simplePayload, attachments);
        }

        JsonDocument document;
        try
        {
            document = JsonDocument.Parse(raw.AsMemory(payloadIndex), JsonReadOptions);
        }
        catch (JsonException exception)
        {
            throw ParseError("Invalid Socket.IO JSON payload.", exception);
        }
        catch (ArgumentException exception)
        {
            throw ParseError("Invalid Socket.IO JSON payload.", exception);
        }

        using (document)
        {
            var root = document.RootElement;
            if (!IsPayloadValidElement(type, root, payloadPresent: true))
            {
                throw ParseError($"Invalid payload for Socket.IO packet type '{type}'.");
            }

            object? payload;
            try
            {
                payload = ProtocolValue.FromJsonElement(root);
            }
            catch (Exception exception) when (exception is ArgumentException or NotSupportedException or JsonException)
            {
                throw ParseError("Invalid Socket.IO JSON payload.", exception);
            }

            return new SocketIoDecodedPacket(type, @namespace, id, payload, attachments);
        }
    }

    private static bool TryParseSimpleJsonArray(ReadOnlySpan<char> json, out object?[] values)
    {
        values = Array.Empty<object?>();
        var index = 0;
        SkipJsonWhitespace(json, ref index);
        if (index >= json.Length || json[index] != '[')
        {
            return false;
        }

        index++;
        SkipJsonWhitespace(json, ref index);
        if (index < json.Length && json[index] == ']')
        {
            index++;
            SkipJsonWhitespace(json, ref index);
            return index == json.Length;
        }

        var items = new object?[4];
        var count = 0;
        while (true)
        {
            SkipJsonWhitespace(json, ref index);
            if (index >= json.Length || !TryParseSimpleJsonValue(json, ref index, out var value))
            {
                return false;
            }

            if (count == items.Length)
            {
                Array.Resize(ref items, items.Length * 2);
            }

            items[count++] = value;
            SkipJsonWhitespace(json, ref index);
            if (index >= json.Length)
            {
                return false;
            }

            if (json[index] == ',')
            {
                index++;
                continue;
            }

            if (json[index] != ']')
            {
                return false;
            }

            index++;
            break;
        }

        SkipJsonWhitespace(json, ref index);
        if (index != json.Length)
        {
            return false;
        }

        if (count != items.Length)
        {
            Array.Resize(ref items, count);
        }

        values = items;
        return true;
    }

    private static bool TryParseSimpleJsonValue(
        ReadOnlySpan<char> json,
        ref int index,
        out object? value)
    {
        value = null;
        var current = json[index];
        if (current == '"')
        {
            var start = index + 1;
            var end = start;
            while (end < json.Length && json[end] != '"')
            {
                var character = json[end];
                if (character < ' ' || character > '~' || character == '\\')
                {
                    return false;
                }

                end++;
            }

            if (end >= json.Length)
            {
                return false;
            }

            value = json[start..end].ToString();
            index = end + 1;
            return true;
        }

        if (current == '-' || (current >= '0' && current <= '9'))
        {
            var start = index;
            if (current == '-')
            {
                index++;
            }

            if (index >= json.Length)
            {
                return false;
            }

            var digitsStart = index;
            while (index < json.Length && json[index] >= '0' && json[index] <= '9')
            {
                index++;
            }

            if (index == digitsStart
                || (index - digitsStart > 1 && json[digitsStart] == '0')
                || (index < json.Length && json[index] is '.' or 'e' or 'E'))
            {
                return false;
            }

            if (!long.TryParse(
                    json[start..index],
                    NumberStyles.AllowLeadingSign,
                    CultureInfo.InvariantCulture,
                    out var number))
            {
                return false;
            }

            value = number;
            return true;
        }

        if (MatchesLiteral(json, index, "true"))
        {
            value = true;
            index += 4;
            return true;
        }

        if (MatchesLiteral(json, index, "false"))
        {
            value = false;
            index += 5;
            return true;
        }

        if (MatchesLiteral(json, index, "null"))
        {
            index += 4;
            return true;
        }

        return false;
    }

    private static bool MatchesLiteral(ReadOnlySpan<char> json, int index, ReadOnlySpan<char> literal) =>
        json.Length - index >= literal.Length
        && json.Slice(index, literal.Length).SequenceEqual(literal);

    private static void SkipJsonWhitespace(ReadOnlySpan<char> json, ref int index)
    {
        while (index < json.Length && json[index] is ' ' or '\t' or '\r' or '\n')
        {
            index++;
        }
    }

    private static bool IsSimplePayloadValid(SocketIoPacketType type, object?[] payload) =>
        type switch
        {
            SocketIoPacketType.Event =>
                payload.Length > 0
                && ((payload[0] is string name && !ReservedEventNames.Contains(name))
                    || payload[0] is long),
            SocketIoPacketType.Ack => true,
            _ => false,
        };

    private static void ParseHeader(
        string raw,
        int maxAttachments,
        out SocketIoPacketType type,
        out string @namespace,
        out int? id,
        out int attachments,
        out int payloadIndex)
    {
        if (raw.Length == 0)
        {
            throw ParseError("Empty Socket.IO packet.");
        }

        var typeCharacter = raw[0];
        if (typeCharacter < '0' || typeCharacter > '6')
        {
            throw ParseError($"Unknown Socket.IO packet type '{typeCharacter}'.");
        }

        type = (SocketIoPacketType)(typeCharacter - '0');
        var index = 1;
        attachments = 0;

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

        @namespace = "/";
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

        id = null;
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

        payloadIndex = index;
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

        ValidateEncodeEnvelope(packet.Type, packet.Namespace, packet.Id, packet.Attachments, out var isBinary);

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

        return BuildHeader(packet.Type, packet.Namespace, json, packet.Id, packet.Attachments, isBinary);
    }

    internal static string EncodeValidatedPayload(
        SocketIoPacketType type,
        string @namespace,
        JsonNode? payload,
        string canonicalJson,
        int? id,
        int attachments)
    {
        ValidateEncodeEnvelope(type, @namespace, id, attachments, out var isBinary);
        if (!IsPayloadValid(type, payload, payloadPresent: true))
        {
            throw ParseError($"Invalid payload for Socket.IO packet type '{type}'.");
        }

        return BuildHeader(type, @namespace, canonicalJson, id, attachments, isBinary);
    }

    internal static string EncodeValidatedPayload(
        SocketIoPacketType type,
        string @namespace,
        string canonicalJson,
        int? id,
        int attachments)
    {
        ValidateEncodeEnvelope(type, @namespace, id, attachments, out var isBinary);
        return BuildHeader(type, @namespace, canonicalJson, id, attachments, isBinary);
    }

    internal static void ValidateEventNameForEncode(SocketIoPacketType type, string eventName)
    {
        if (ReservedEventNames.Contains(eventName))
        {
            throw ParseError($"Invalid payload for Socket.IO packet type '{type}'.");
        }
    }

    private static void ValidateEncodeEnvelope(
        SocketIoPacketType type,
        string @namespace,
        int? id,
        int attachments,
        out bool isBinary)
    {
        if ((byte)type > (byte)SocketIoPacketType.BinaryAck)
        {
            throw ParseError($"Unknown Socket.IO packet type '{(byte)type}'.");
        }

        if (!IsValidNamespace(@namespace))
        {
            throw ParseError($"Invalid namespace '{@namespace}'.");
        }

        if (id is < 0)
        {
            throw ParseError("Acknowledgement id must be non-negative.");
        }

        if (attachments < 0)
        {
            throw ParseError("Binary attachment count must be non-negative.");
        }

        isBinary = IsBinary(type);
        if (isBinary)
        {
            if (attachments < 1)
            {
                throw ParseError($"{type} requires at least one binary attachment.");
            }

            if (attachments > MaxAttachments)
            {
                throw ParseError(
                    $"Too many binary attachments: {attachments} exceeds limit {MaxAttachments}.");
            }
        }
        else if (attachments != 0)
        {
            throw ParseError($"{type} cannot declare binary attachments.");
        }
    }

    private static string BuildHeader(
        SocketIoPacketType type,
        string @namespace,
        string json,
        int? id,
        int attachments,
        bool isBinary)
    {
        var attachmentDigits = isBinary ? CountDigits(attachments) + 1 : 0;
        var namespaceLength = string.Equals(@namespace, "/", StringComparison.Ordinal)
            ? 0
            : @namespace.Length + 1;
        var idDigits = id.HasValue ? CountDigits(id.Value) : 0;
        var totalLength = 1 + attachmentDigits + namespaceLength + idDigits + json.Length;
        return string.Create(
            totalLength,
            (type, @namespace, json, id, attachments, isBinary, namespaceLength),
            static (span, state) =>
            {
                var offset = 0;
                span[offset++] = (char)('0' + (int)state.type);
                if (state.isBinary)
                {
                    state.attachments.TryFormat(
                        span[offset..],
                        out var written,
                        provider: CultureInfo.InvariantCulture);
                    offset += written;
                    span[offset++] = '-';
                }

                if (state.namespaceLength > 0)
                {
                    state.@namespace.AsSpan().CopyTo(span[offset..]);
                    offset += state.@namespace.Length;
                    span[offset++] = ',';
                }

                if (state.id.HasValue)
                {
                    state.id.Value.TryFormat(
                        span[offset..],
                        out var written,
                        provider: CultureInfo.InvariantCulture);
                    offset += written;
                }

                state.json.AsSpan().CopyTo(span[offset..]);
            });
    }

    private static int CountDigits(int value)
    {
        var digits = 1;
        while (value >= 10)
        {
            value /= 10;
            digits++;
        }

        return digits;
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

    private static bool IsPayloadValidElement(SocketIoPacketType type, JsonElement payload, bool payloadPresent)
    {
        switch (type)
        {
            case SocketIoPacketType.Connect:
                return !payloadPresent || payload.ValueKind == JsonValueKind.Object;

            case SocketIoPacketType.Disconnect:
                return !payloadPresent;

            case SocketIoPacketType.ConnectError:
                return payloadPresent
                    && payload.ValueKind is JsonValueKind.String or JsonValueKind.Object;

            case SocketIoPacketType.Event:
            case SocketIoPacketType.BinaryEvent:
                if (!payloadPresent
                    || payload.ValueKind != JsonValueKind.Array
                    || payload.GetArrayLength() == 0)
                {
                    return false;
                }

                var eventName = payload[0];
                if (eventName.ValueKind == JsonValueKind.Number)
                {
                    return true;
                }

                if (eventName.ValueKind == JsonValueKind.String)
                {
                    var name = eventName.GetString();
                    return name is not null && !ReservedEventNames.Contains(name);
                }

                return false;

            case SocketIoPacketType.Ack:
            case SocketIoPacketType.BinaryAck:
                return payloadPresent && payload.ValueKind == JsonValueKind.Array;

            default:
                return false;
        }
    }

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

    internal static string SerializeJson(JsonNode? node) =>
        node is null ? "null" : node.ToJsonString(JsonWriteOptions);

    private static SocketIoParseException ParseError(string message) => new(message);

    private static SocketIoParseException ParseError(string message, Exception innerException) =>
        new(message, innerException);
}
