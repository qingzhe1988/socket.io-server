// Engine.IO v4 parser helpers — text/binary frames and polling payloads
using System.Text;

namespace SocketIo.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 framing helpers matching Node Engine.IO 6.6.13 / engine.io-parser 5.2.3 behavior.
/// </summary>
/// <remarks>
/// <para>
/// WebSocket text frames and polling packets encode a single Engine.IO packet as
/// <c>&lt;type digit&gt;&lt;data&gt;</c> (<c>0</c>-<c>6</c>), or a binary message as <c>b&lt;base64&gt;</c>
/// in polling payloads. Raw WebSocket binary frames always decode as binary <c>message</c> packets.
/// </para>
/// <para>
/// HTTP long-polling payloads concatenate encoded packets with the ASCII record separator
/// <see cref="PayloadSeparator"/> (<c>0x1E</c>, <c>"\x1e"</c>). Empty payloads and empty segments are
/// malformed frames.
/// </para>
/// <para>
/// Payload limits match the Node fixture in <c>tests/interop/fixtures/node-behavior.json</c>: the maximum is
/// checked against the encoded wire byte count—UTF-8 text frame bytes including the type digit, raw
/// WebSocket binary bytes, or the total encoded polling payload UTF-8 bytes (including separators and base64
/// expansion). The exact maximum is accepted and maximum + 1 is rejected. A <see langword="null"/> maximum
/// represents Node <c>Infinity</c> (unbounded).
/// </para>
/// </remarks>
public static class EngineIoParser
{
    /// <summary>ASCII record separator (<c>0x1E</c>) joining packets in an HTTP long-polling payload.</summary>
    public const char PayloadSeparator = '\u001e';

    /// <summary>String form of <see cref="PayloadSeparator"/> (<c>"\x1e"</c>).</summary>
    public const string PayloadSeparatorString = "\u001e";

    private static readonly UTF8Encoding StrictUtf8 = new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    /// <summary>
    /// Encodes packets into an HTTP long-polling payload string, forcing binary packets to
    /// <c>b&lt;base64&gt;</c> form and joining them with <see cref="PayloadSeparator"/>.
    /// </summary>
    /// <param name="packets">Packets to encode.</param>
    /// <returns>Joined polling payload; empty string for an empty sequence.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="packets"/> or an item is <see langword="null"/>.</exception>
    public static string EncodePayload(IEnumerable<EngineIoPacket> packets)
    {
        ArgumentNullException.ThrowIfNull(packets);
        var builder = new StringBuilder();
        var first = true;
        foreach (var packet in packets)
        {
            if (packet is null)
            {
                throw new ArgumentNullException(nameof(packets), "Engine.IO payload packets must not be null.");
            }

            if (!first)
            {
                builder.Append(PayloadSeparator);
            }

            builder.Append(packet.Encode());
            first = false;
        }

        return builder.ToString();
    }

    /// <summary>
    /// Encodes packets into a UTF-8 HTTP long-polling payload byte array.
    /// </summary>
    /// <param name="packets">Packets to encode.</param>
    /// <returns>UTF-8 encoded polling payload.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="packets"/> or an item is <see langword="null"/>.</exception>
    public static byte[] EncodePayloadUtf8(IEnumerable<EngineIoPacket> packets) =>
        Encoding.UTF8.GetBytes(EncodePayload(packets));

    /// <summary>
    /// Decodes an HTTP long-polling payload into packets, splitting on <see cref="PayloadSeparator"/>.
    /// </summary>
    /// <param name="payload">Polling payload text.</param>
    /// <param name="maxPayload">
    /// Maximum total encoded payload length in UTF-8 bytes, or <see langword="null"/> for unbounded. Matches
    /// Node polling POST behavior where the HTTP body length (including type digits, separators and base64
    /// expansion) is compared with <c>maxHttpBufferSize</c>; exact limit is accepted, limit + 1 throws
    /// <see cref="InvalidDataException"/>.
    /// </param>
    /// <returns>Decoded packets in payload order.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="payload"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="FormatException">
    /// The payload or a segment is empty, a segment has an unknown type prefix, or a <c>b</c> segment has
    /// invalid base64.
    /// </exception>
    /// <exception cref="InvalidDataException">The encoded payload exceeds <paramref name="maxPayload"/>.</exception>
    public static IReadOnlyList<EngineIoPacket> DecodePayload(string payload, long? maxPayload = null)
    {
        ArgumentNullException.ThrowIfNull(payload);
        EnsureWithinMaxPayloadUtf16(payload, maxPayload);

        if (payload.Length == 0)
        {
            throw new FormatException("Empty Engine.IO payload frame.");
        }

        var segments = payload.Split(PayloadSeparator);
        var packets = new List<EngineIoPacket>(segments.Length);
        foreach (var segment in segments)
        {
            packets.Add(DecodePacketCore(segment));
        }

        return packets;
    }

    /// <summary>
    /// Decodes a single text wire frame (or polling <c>b&lt;base64&gt;</c> binary frame).
    /// </summary>
    /// <param name="raw">Raw text frame.</param>
    /// <param name="maxPayload">
    /// Maximum encoded frame length in UTF-8 bytes, or <see langword="null"/> for unbounded. The text frame
    /// length includes its 1-byte ASCII type digit, matching Node <c>maxHttpBufferSize</c> boundary behavior;
    /// exact limit is accepted, limit + 1 throws <see cref="InvalidDataException"/>.
    /// </param>
    /// <returns>Decoded packet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="FormatException">The frame is empty, has an unknown type prefix, or has invalid base64.</exception>
    /// <exception cref="InvalidDataException">The encoded frame exceeds <paramref name="maxPayload"/>.</exception>
    public static EngineIoPacket DecodeTextFrame(string raw, long? maxPayload = null)
    {
        ArgumentNullException.ThrowIfNull(raw);
        EnsureWithinMaxPayloadUtf16(raw, maxPayload);
        return DecodePacketCore(raw);
    }

    /// <summary>
    /// Decodes a UTF-8 text wire frame from raw bytes, rejecting malformed/truncated UTF-8 sequences.
    /// </summary>
    /// <param name="raw">Raw UTF-8 text frame bytes.</param>
    /// <param name="maxPayload">
    /// Maximum raw frame byte count, or <see langword="null"/> for unbounded. Includes the type digit; exact
    /// limit accepted, limit + 1 rejected.
    /// </param>
    /// <returns>Decoded packet.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="FormatException">The bytes are not valid UTF-8 or the decoded frame is malformed.</exception>
    /// <exception cref="InvalidDataException">The frame exceeds <paramref name="maxPayload"/>.</exception>
    public static EngineIoPacket DecodeTextFrame(ReadOnlySpan<byte> raw, long? maxPayload = null)
    {
        EnsureWithinMaxPayload(raw.Length, maxPayload);

        string text;
        try
        {
            text = StrictUtf8.GetString(raw);
        }
        catch (DecoderFallbackException exception)
        {
            throw new FormatException("Malformed Engine.IO text frame: invalid or truncated UTF-8.", exception);
        }

        return DecodePacketCore(text);
    }

    /// <summary>
    /// Decodes a raw WebSocket binary frame into a binary <see cref="EngineIoPacketType.Message"/> packet.
    /// </summary>
    /// <param name="raw">Raw binary WebSocket frame.</param>
    /// <param name="maxPayload">
    /// Maximum raw frame byte count, or <see langword="null"/> for unbounded. Exact limit is accepted,
    /// limit + 1 throws <see cref="InvalidDataException"/>.
    /// </param>
    /// <returns>Decoded binary message packet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="InvalidDataException">The frame exceeds <paramref name="maxPayload"/>.</exception>
    public static EngineIoPacket DecodeBinaryFrame(byte[] raw, long? maxPayload = null)
    {
        ArgumentNullException.ThrowIfNull(raw);
        return DecodeBinaryFrame(raw.AsSpan(), maxPayload);
    }

    /// <summary>
    /// Decodes a raw WebSocket binary frame span into a binary <see cref="EngineIoPacketType.Message"/> packet.
    /// </summary>
    /// <param name="raw">Raw binary WebSocket frame.</param>
    /// <param name="maxPayload">
    /// Maximum raw frame byte count, or <see langword="null"/> for unbounded. Exact limit is accepted,
    /// limit + 1 throws <see cref="InvalidDataException"/>.
    /// </param>
    /// <returns>Decoded binary message packet.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="InvalidDataException">The frame exceeds <paramref name="maxPayload"/>.</exception>
    public static EngineIoPacket DecodeBinaryFrame(ReadOnlySpan<byte> raw, long? maxPayload = null)
    {
        EnsureWithinMaxPayload(raw.Length, maxPayload);
        return EngineIoPacket.CreateOwnedBinary(raw.ToArray());
    }

    /// <summary>
    /// Validates an encoded Engine.IO frame/payload byte count against a Node-compatible size limit.
    /// </summary>
    /// <param name="encodedByteLength">Encoded wire byte count (includes type digits/separators/base64).</param>
    /// <param name="maxPayload">Maximum bytes, or <see langword="null"/> for unbounded (Node Infinity).</param>
    /// <exception cref="ArgumentOutOfRangeException">
    /// <paramref name="encodedByteLength"/> is negative or <paramref name="maxPayload"/> is not positive.
    /// </exception>
    /// <exception cref="InvalidDataException">
    /// <paramref name="encodedByteLength"/> is greater than <paramref name="maxPayload"/> (the exact limit is
    /// accepted).
    /// </exception>
    public static void EnsureWithinMaxPayload(long encodedByteLength, long? maxPayload)
    {
        if (encodedByteLength < 0)
        {
            throw new ArgumentOutOfRangeException(nameof(encodedByteLength), encodedByteLength, "Encoded byte length must be non-negative.");
        }

        if (maxPayload is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxPayload),
                maxPayload,
                "maxPayload must be null (unbounded) or a positive byte limit.");
        }

        if (maxPayload.HasValue && encodedByteLength > maxPayload.Value)
        {
            throw new InvalidDataException(
                $"Engine.IO payload of {encodedByteLength} bytes exceeds maxHttpBufferSize ({maxPayload.Value} bytes).");
        }
    }

    private static void EnsureWithinMaxPayloadUtf16(string text, long? maxPayload)
    {
        if (maxPayload is null)
        {
            return;
        }

        if (maxPayload <= 0)
        {
            EnsureWithinMaxPayload(0, maxPayload);
            return;
        }

        if ((long)text.Length <= maxPayload.Value / 3)
        {
            return;
        }

        EnsureWithinMaxPayload(Encoding.UTF8.GetByteCount(text), maxPayload);
    }

    private static EngineIoPacket DecodePacketCore(string raw)
    {
        if (raw.Length == 0)
        {
            throw new FormatException("Empty Engine.IO frame.");
        }

        var prefix = raw[0];
        if (prefix == 'b')
        {
            var bytes = DecodeBase64Strict(raw[1..]);
            return new EngineIoPacket(EngineIoPacketType.Message, bytes);
        }

        if (prefix < '0' || prefix > '6')
        {
            throw new FormatException($"Invalid Engine.IO packet type: '{prefix}'.");
        }

        var type = (EngineIoPacketType)(prefix - '0');
        var data = raw.Length > 1 ? raw[1..] : string.Empty;
        return new EngineIoPacket(type, data);
    }

    private static byte[] DecodeBase64Strict(string base64)
    {
        // Node's "b" prefix with no data denotes an empty binary payload.
        if (base64.Length == 0)
        {
            return Array.Empty<byte>();
        }

        if (base64.Length % 4 != 0)
        {
            throw new FormatException("Invalid base64 Engine.IO binary frame: length must be a multiple of 4.");
        }

        var padding = 0;
        for (var i = 0; i < base64.Length; i++)
        {
            var character = base64[i];
            if (character == '=')
            {
                if (i < base64.Length - 2)
                {
                    throw new FormatException("Invalid base64 Engine.IO binary frame: misplaced padding.");
                }

                padding++;
                if (padding > 2)
                {
                    throw new FormatException("Invalid base64 Engine.IO binary frame: too much padding.");
                }

                continue;
            }

            if (padding > 0)
            {
                throw new FormatException("Invalid base64 Engine.IO binary frame: data after padding.");
            }

            if (!IsBase64Character(character))
            {
                throw new FormatException($"Invalid base64 Engine.IO binary frame: unexpected character '{character}'.");
            }
        }

        byte[] bytes;
        try
        {
            bytes = Convert.FromBase64String(base64);
        }
        catch (FormatException exception)
        {
            throw new FormatException("Invalid base64 Engine.IO binary frame.", exception);
        }

        if (!string.Equals(Convert.ToBase64String(bytes), base64, StringComparison.Ordinal))
        {
            throw new FormatException("Invalid base64 Engine.IO binary frame: non-canonical encoding.");
        }

        return bytes;
    }

    private static bool IsBase64Character(char character) =>
        (character >= 'A' && character <= 'Z')
        || (character >= 'a' && character <= 'z')
        || (character >= '0' && character <= '9')
        || character == '+'
        || character == '/';
}
