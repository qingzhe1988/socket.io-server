// Engine.IO 数据包 — Engine.IO v4 协议层的文本/二进制帧表示
using System.Text;

namespace SocketIo.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 packet.
/// </summary>
/// <remarks>
/// <para>
/// Text frames are encoded as one ASCII type digit (<c>0</c>-<c>6</c>, see <see cref="EngineIoPacketType"/>)
/// followed by an optional UTF-8 payload. Text packets carry data in <see cref="Data"/>.
/// </para>
/// <para>
/// Binary frames are always Engine.IO <see cref="EngineIoPacketType.Message"/> packets. Over WebSocket they
/// travel as raw binary data (no type prefix); in HTTP long-polling payloads they are encoded as a lowercase
/// <c>b</c> prefix followed by standard base64. <see cref="Encode()"/> returns the polling/text wire form
/// (<c>b&lt;base64&gt;</c> for binary packets), while <see cref="EncodeBinary"/> returns the raw WebSocket
/// representation (raw binary bytes for binary packets, UTF-8 bytes of the text frame otherwise).
/// </para>
/// <para>
/// Size limits follow Node Engine.IO 6.6.13: <c>maxHttpBufferSize</c> is compared against the encoded frame
/// or payload byte length. For text frames that length includes the 1-byte ASCII type prefix; for WebSocket
/// binary frames it is the raw frame byte count; for polling payloads it is the total UTF-8 byte count of
/// the encoded HTTP body (including record separators and base64 expansion). The exact limit is accepted and
/// limit + 1 is rejected, as verified by <c>tests/interop/fixtures/node-behavior.json</c>.
/// </para>
/// </remarks>
public sealed record EngineIoPacket
{
    /// <summary>
    /// Legacy default maximum frame size in bytes (100 MiB). Node's default <c>maxHttpBufferSize</c> is
    /// <c>1,000,000</c>; callers should pass the configured limit explicitly to
    /// <see cref="Decode(string, long?)"/> or <see cref="EngineIoParser.DecodePayload"/>.
    /// </summary>
    public const int MaxPayloadBytes = 104_857_600;

    /// <summary>Engine.IO packet type.</summary>
    public EngineIoPacketType Type { get; init; }

    /// <summary>
    /// Text payload. Empty when no data was present (<c>4</c>) or when <see cref="IsBinary"/> is
    /// <see langword="true"/>.
    /// </summary>
    public string Data { get; init; }

    /// <summary>
    /// Raw binary payload for binary <see cref="EngineIoPacketType.Message"/> packets, or
    /// <see langword="null"/> for text packets. A non-null (possibly empty) array marks the packet as binary.
    /// </summary>
    public byte[]? BinaryData { get; init; }

    /// <summary>Whether this packet carries a binary payload (<see cref="BinaryData"/> is non-null).</summary>
    public bool IsBinary => BinaryData is not null;

    /// <summary>
    /// Creates a text packet.
    /// </summary>
    /// <param name="type">Engine.IO packet type (0-6).</param>
    /// <param name="data">Text payload; an empty string encodes as the bare type digit.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="type"/> is not a defined packet type.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="data"/> is <see langword="null"/>.</exception>
    public EngineIoPacket(EngineIoPacketType type, string data)
    {
        Type = ValidateType(type);
        ArgumentNullException.ThrowIfNull(data);
        Data = data;
        BinaryData = null;
    }

    /// <summary>
    /// Creates a binary message packet. Engine.IO decodes every binary frame as a <c>message</c> packet, so
    /// only <see cref="EngineIoPacketType.Message"/> is allowed.
    /// </summary>
    /// <param name="type">Must be <see cref="EngineIoPacketType.Message"/>.</param>
    /// <param name="data">Binary payload; defensively copied.</param>
    /// <exception cref="ArgumentException"><paramref name="type"/> is not <see cref="EngineIoPacketType.Message"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="type"/> is not a defined packet type.</exception>
    /// <exception cref="ArgumentNullException"><paramref name="data"/> is <see langword="null"/>.</exception>
    public EngineIoPacket(EngineIoPacketType type, byte[] data)
        : this(type, data, takeOwnership: false)
    {
    }

    private EngineIoPacket(EngineIoPacketType type, byte[] data, bool takeOwnership)
    {
        Type = ValidateType(type);
        if (type != EngineIoPacketType.Message)
        {
            throw new ArgumentException(
                "Binary Engine.IO packets are always message packets.",
                nameof(type));
        }

        ArgumentNullException.ThrowIfNull(data);
        Data = string.Empty;
        BinaryData = takeOwnership ? data : (byte[])data.Clone();
    }

    internal static EngineIoPacket CreateOwnedBinary(byte[] data)
    {
        ArgumentNullException.ThrowIfNull(data);
        return new EngineIoPacket(EngineIoPacketType.Message, data, takeOwnership: true);
    }

    /// <summary>
    /// Encodes the packet into text wire form: <c>&lt;type digit&gt;&lt;data&gt;</c> for text packets, or
    /// <c>b&lt;base64&gt;</c> for binary packets (the HTTP long-polling representation).
    /// </summary>
    /// <returns>Wire text frame or polling packet string.</returns>
    public string Encode()
    {
        if (BinaryData is not null)
        {
            return "b" + Convert.ToBase64String(BinaryData);
        }

        return $"{(byte)Type}{Data}";
    }

    /// <summary>
    /// Encodes the packet for a WebSocket frame: binary packets return a copy of the raw payload bytes (no
    /// type prefix); text packets return the UTF-8 bytes of <see cref="Encode"/>.
    /// </summary>
    /// <returns>Raw WebSocket frame bytes.</returns>
    public byte[] EncodeBinary()
    {
        if (BinaryData is not null)
        {
            return (byte[])BinaryData.Clone();
        }

        return Encoding.UTF8.GetBytes(Encode());
    }

    /// <summary>
    /// Decodes a text wire frame (or a polling <c>b&lt;base64&gt;</c> binary frame) using the legacy
    /// 100 MiB default limit.
    /// </summary>
    /// <param name="raw">Raw text frame.</param>
    /// <returns>Decoded packet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="FormatException">The frame is empty, has an unknown type digit, or has invalid base64.</exception>
    /// <exception cref="InvalidDataException">The encoded frame exceeds <see cref="MaxPayloadBytes"/>.</exception>
    public static EngineIoPacket Decode(string raw) => Decode(raw, MaxPayloadBytes);

    /// <summary>
    /// Decodes a text wire frame (or a polling <c>b&lt;base64&gt;</c> binary frame).
    /// </summary>
    /// <param name="raw">Raw text frame.</param>
    /// <param name="maxPayload">
    /// Maximum encoded wire frame length in bytes, or <see langword="null"/> for unbounded (Node
    /// <c>Infinity</c>). The check matches Node Engine.IO: the UTF-8 byte count of <paramref name="raw"/>
    /// includes the ASCII type digit (or the <c>b</c> base64 prefix); exact limit is accepted, limit + 1
    /// throws <see cref="InvalidDataException"/>.
    /// </param>
    /// <returns>Decoded packet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="FormatException">The frame is empty, has an unknown type prefix, or has invalid base64.</exception>
    /// <exception cref="InvalidDataException">The encoded frame exceeds <paramref name="maxPayload"/>.</exception>
    public static EngineIoPacket Decode(string raw, long? maxPayload) =>
        EngineIoParser.DecodeTextFrame(raw, maxPayload);

    /// <summary>
    /// Decodes a raw WebSocket binary frame into a binary <see cref="EngineIoPacketType.Message"/> packet.
    /// </summary>
    /// <param name="raw">Raw binary WebSocket frame.</param>
    /// <returns>Decoded binary message packet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidDataException">The frame exceeds <see cref="MaxPayloadBytes"/>.</exception>
    public static EngineIoPacket DecodeBinary(byte[] raw) => DecodeBinary(raw, MaxPayloadBytes);

    /// <summary>
    /// Decodes a raw WebSocket binary frame into a binary <see cref="EngineIoPacketType.Message"/> packet.
    /// </summary>
    /// <param name="raw">Raw binary WebSocket frame.</param>
    /// <param name="maxPayload">
    /// Maximum raw frame byte count, or <see langword="null"/> for unbounded (Node <c>Infinity</c>).
    /// Exact limit is accepted, limit + 1 throws <see cref="InvalidDataException"/>.
    /// </param>
    /// <returns>Decoded binary message packet.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxPayload"/> is not positive.</exception>
    /// <exception cref="InvalidDataException">The frame exceeds <paramref name="maxPayload"/>.</exception>
    public static EngineIoPacket DecodeBinary(byte[] raw, long? maxPayload) =>
        EngineIoParser.DecodeBinaryFrame(raw, maxPayload);

    /// <summary>Value-based equality, including byte-by-byte binary payload comparison.</summary>
    /// <param name="other">Other packet.</param>
    /// <returns><see langword="true"/> when both packets have the same type and payload.</returns>
    public bool Equals(EngineIoPacket? other)
    {
        if (other is null)
        {
            return false;
        }

        if (ReferenceEquals(this, other))
        {
            return true;
        }

        if (Type != other.Type || !string.Equals(Data, other.Data, StringComparison.Ordinal))
        {
            return false;
        }

        if (BinaryData is null || other.BinaryData is null)
        {
            return BinaryData is null && other.BinaryData is null;
        }

        return BinaryData.AsSpan().SequenceEqual(other.BinaryData);
    }

    /// <summary>Hash code consistent with <see cref="Equals(EngineIoPacket?)"/>.</summary>
    /// <returns>Packet hash code.</returns>
    public override int GetHashCode()
    {
        var hash = new HashCode();
        hash.Add(Type);
        hash.Add(Data, StringComparer.Ordinal);
        if (BinaryData is not null)
        {
            hash.Add(1);
            hash.AddBytes(BinaryData);
        }

        return hash.ToHashCode();
    }

    private static EngineIoPacketType ValidateType(EngineIoPacketType type)
    {
        if ((byte)type > (byte)EngineIoPacketType.Noop)
        {
            throw new ArgumentOutOfRangeException(
                nameof(type),
                type,
                "Engine.IO packet type must be between 0 (open) and 6 (noop).");
        }

        return type;
    }
}
