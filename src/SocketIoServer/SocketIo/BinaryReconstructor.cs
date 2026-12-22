using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.EngineIo;

namespace SocketIo.Protocol.SocketIo;

/// <summary>
/// Decoded Socket.IO packet with binary placeholders replaced by <see cref="byte"/>[] values.
/// Binary EVENT/BINARY_ACK types are normalized to EVENT/ACK as in Node <c>socket.io-parser</c>.
/// </summary>
/// <param name="Type">Normalized packet type.</param>
/// <param name="Namespace">Target namespace.</param>
/// <param name="Id">Optional acknowledgement id.</param>
/// <param name="Payload">Reconstructed CLR/JSON payload, or <see langword="null"/> when absent.</param>
/// <param name="Attachments">Number of reconstructed binary attachments.</param>
public sealed record SocketIoDecodedPacket(
    SocketIoPacketType Type,
    string Namespace,
    int? Id,
    object? Payload,
    int Attachments
);

/// <summary>
/// Socket.IO v5 binary reconstructor matching <c>socket.io-parser@4.2.7</c> Decoder/BinaryReconstructor
/// state and validation semantics. Create one instance per connection or packet stream.
/// </summary>
public sealed class BinaryReconstructor
{
    /// <summary>Default maximum accepted attachment count (Node default 10).</summary>
    public const int DefaultMaxAttachments = SocketIoParser.MaxAttachments;

    private readonly List<byte[]> _attachments = new();
    private SocketIoPacket? _pendingHeader;

    /// <summary>Maximum attachment count accepted for a binary packet header.</summary>
    public int MaxAttachments { get; }

    /// <summary>Creates a reconstructor with the default attachment limit (10).</summary>
    public BinaryReconstructor()
        : this(DefaultMaxAttachments)
    {
    }

    /// <summary>Creates a reconstructor with an explicit attachment limit.</summary>
    /// <param name="maxAttachments">Positive maximum attachment count.</param>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAttachments"/> is not positive.</exception>
    public BinaryReconstructor(int maxAttachments)
    {
        ValidateMaxAttachments(maxAttachments);
        MaxAttachments = maxAttachments;
    }

    /// <summary>Whether a text binary header is waiting for attachments.</summary>
    public bool IsReconstructing => _pendingHeader is not null;

    /// <summary>Declared attachment count of the pending binary header, or <c>0</c> when idle.</summary>
    public int ExpectedAttachments => _pendingHeader?.Attachments ?? 0;

    /// <summary>Number of binary attachments received for the pending binary header.</summary>
    public int ReceivedAttachments => _attachments.Count;

    /// <summary>
    /// Processes an incoming Socket.IO text packet. Binary headers start reconstruction and return
    /// <see langword="null"/>; non-binary packets return immediately.
    /// </summary>
    /// <param name="raw">Socket.IO wire string without the Engine.IO <c>4</c> message prefix.</param>
    /// <returns>Decoded packet, or <see langword="null"/> when binary attachments are still expected.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="SocketIoParseException">
    /// Plaintext arrived during reconstruction, the packet is malformed, or its attachment count exceeds
    /// the limit. Pending reconstruction state is cleared on error.
    /// </exception>
    internal SocketIoDecodedPacket? AddUtf8(ReadOnlyMemory<byte> raw)
    {
        if (_pendingHeader is not null)
        {
            Reset();
            throw new SocketIoParseException("got plaintext data when reconstructing a packet");
        }

        if (raw.IsEmpty)
        {
            return AddText(string.Empty);
        }

        var first = raw.Span[0];
        if (first is (byte)'2' or (byte)'3')
        {
            return SocketIoParser.DecodeEventOrAckUtf8(raw, MaxAttachments);
        }

        return AddText(Encoding.UTF8.GetString(raw.Span));
    }

    public SocketIoDecodedPacket? AddText(string raw)
    {
        ArgumentNullException.ThrowIfNull(raw);
        if (_pendingHeader is not null)
        {
            Reset();
            throw new SocketIoParseException("got plaintext data when reconstructing a packet");
        }

        if (raw.Length > 0 && (raw[0] == '5' || raw[0] == '6'))
        {
            var packet = SocketIoParser.Decode(raw, MaxAttachments);
            if (IsBinary(packet.Type))
            {
                _pendingHeader = packet;
                _attachments.Clear();
                return null;
            }
        }

        return SocketIoParser.DecodeNonBinaryForReconstructor(raw, MaxAttachments);
    }

    /// <summary>
    /// Processes one incoming binary attachment. Returns the reconstructed packet when the declared
    /// attachment count is reached, otherwise <see langword="null"/>.
    /// </summary>
    /// <param name="attachment">Raw binary attachment bytes.</param>
    /// <returns>Reconstructed packet, or <see langword="null"/> when more attachments are expected.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="attachment"/> is <see langword="null"/>.</exception>
    /// <exception cref="SocketIoParseException">
    /// No binary header is pending, or a placeholder index is malformed/out of range. Pending reconstruction
    /// state is cleared on error.
    /// </exception>
    public SocketIoDecodedPacket? AddBinary(byte[] attachment)
    {
        ArgumentNullException.ThrowIfNull(attachment);
        if (_pendingHeader is null)
        {
            throw new SocketIoParseException("got binary data when not reconstructing a packet");
        }

        _attachments.Add(attachment);
        if (_attachments.Count < _pendingHeader.Attachments)
        {
            return null;
        }

        var header = _pendingHeader;
        var attachments = _attachments.ToArray();
        Reset();
        return ReconstructCore(header, attachments, MaxAttachments);
    }

    /// <summary>
    /// Processes an Engine.IO message packet (text header or binary attachment) through the
    /// reconstructor. WebSocket binary frames and decoded polling <c>b&lt;base64&gt;</c> packets both map
    /// to binary Engine.IO message packets.
    /// </summary>
    /// <param name="packet">Engine.IO message packet.</param>
    /// <returns>Decoded packet, or <see langword="null"/> when more attachments are expected.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="packet"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="packet"/> is not an Engine.IO message packet.</exception>
    /// <exception cref="SocketIoParseException">The Socket.IO packet or reconstruction state is invalid.</exception>
    public SocketIoDecodedPacket? Add(EngineIoPacket packet)
    {
        ArgumentNullException.ThrowIfNull(packet);
        if (packet.Type != EngineIoPacketType.Message)
        {
            throw new ArgumentException(
                "Only Engine.IO message packets can carry Socket.IO packets.",
                nameof(packet));
        }

        return packet.IsBinary ? AddBinary(packet.BinaryData!) : AddText(packet.Data);
    }

    /// <summary>Discards any pending binary header and partially received attachments.</summary>
    public void Reset()
    {
        _pendingHeader = null;
        _attachments.Clear();
    }

    /// <summary>
    /// Reconstructs a binary packet from a parsed header packet and its ordered attachments.
    /// </summary>
    /// <param name="packet">Decoded BINARY_EVENT or BINARY_ACK header packet.</param>
    /// <param name="attachments">Attachments indexed by placeholder <c>num</c>; count must equal the header count.</param>
    /// <param name="maxAttachments">Maximum accepted attachment count.</param>
    /// <returns>Reconstructed packet with normalized EVENT/ACK type and CLR payload containing <see cref="byte"/>[] values.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="packet"/> or <paramref name="attachments"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAttachments"/> is not positive.</exception>
    /// <exception cref="SocketIoParseException">
    /// The packet type, namespace, attachment count or payload is invalid, or a placeholder is malformed or out of range.
    /// </exception>
    public static SocketIoDecodedPacket Reconstruct(
        SocketIoPacket packet,
        IReadOnlyList<byte[]> attachments,
        int maxAttachments = DefaultMaxAttachments)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(attachments);
        ValidateMaxAttachments(maxAttachments);

        if (!IsBinary(packet.Type))
        {
            throw new SocketIoParseException($"Packet type '{packet.Type}' does not carry binary attachments.");
        }

        if (!SocketIoParser.IsValidNamespace(packet.Namespace))
        {
            throw new SocketIoParseException($"Invalid namespace '{packet.Namespace}'.");
        }

        if (packet.Attachments < 1 || packet.Attachments > maxAttachments)
        {
            throw new SocketIoParseException(
                $"Illegal binary attachment count: {packet.Attachments} (limit {maxAttachments}).");
        }

        if (attachments.Count != packet.Attachments)
        {
            throw new SocketIoParseException(
                $"Expected {packet.Attachments} binary attachment(s), received {attachments.Count}.");
        }

        var copy = new byte[attachments.Count][];
        for (var index = 0; index < attachments.Count; index++)
        {
            copy[index] = attachments[index]
                ?? throw new SocketIoParseException($"Binary attachment {index} is null.");
        }

        return ReconstructCore(packet, copy, maxAttachments);
    }

    /// <summary>
    /// Decodes a binary packet header wire string and reconstructs it from ordered attachments.
    /// </summary>
    /// <param name="raw">Socket.IO wire string without the Engine.IO <c>4</c> message prefix.</param>
    /// <param name="attachments">Attachments indexed by placeholder <c>num</c>; count must equal the header count.</param>
    /// <param name="maxAttachments">Maximum accepted attachment count.</param>
    /// <returns>Reconstructed packet with normalized EVENT/ACK type and CLR payload containing <see cref="byte"/>[] values.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> or <paramref name="attachments"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAttachments"/> is not positive.</exception>
    /// <exception cref="SocketIoParseException">The header, attachment count or placeholder is invalid.</exception>
    public static SocketIoDecodedPacket Reconstruct(
        string raw,
        IReadOnlyList<byte[]> attachments,
        int maxAttachments = DefaultMaxAttachments)
    {
        ArgumentNullException.ThrowIfNull(raw);
        ArgumentNullException.ThrowIfNull(attachments);
        ValidateMaxAttachments(maxAttachments);
        return Reconstruct(SocketIoParser.Decode(raw, maxAttachments), attachments, maxAttachments);
    }

    private static SocketIoDecodedPacket ReconstructCore(
        SocketIoPacket header,
        IReadOnlyList<byte[]> attachments,
        int maxAttachments)
    {
        if (!IsBinary(header.Type))
        {
            throw new SocketIoParseException($"Packet type '{header.Type}' does not carry binary attachments.");
        }

        if (header.Attachments < 1 || header.Attachments > maxAttachments)
        {
            throw new SocketIoParseException(
                $"Illegal binary attachment count: {header.Attachments} (limit {maxAttachments}).");
        }

        if (attachments.Count != header.Attachments)
        {
            throw new SocketIoParseException(
                $"Expected {header.Attachments} binary attachment(s), received {attachments.Count}.");
        }

        object? payload;
        try
        {
            var node = header.Payload;
            if (node is not JsonArray array
                || (header.Type == SocketIoPacketType.BinaryEvent && array.Count == 0))
            {
                throw new SocketIoParseException(
                    $"Invalid payload for Socket.IO packet type '{header.Type}'.");
            }

            payload = ProtocolValue.ReconstructAttachments(node, attachments);
        }
        catch (SocketIoParseException)
        {
            throw;
        }
        catch (Exception exception) when (exception is ArgumentException or NotSupportedException or JsonException)
        {
            throw new SocketIoParseException($"illegal attachments: {exception.Message}", exception);
        }

        var type = header.Type == SocketIoPacketType.BinaryEvent
            ? SocketIoPacketType.Event
            : SocketIoPacketType.Ack;
        return new SocketIoDecodedPacket(type, header.Namespace, header.Id, payload, header.Attachments);
    }

    private static object? DecodeTextPayload(SocketIoPacket packet)
    {
        if (!packet.HasData)
        {
            return null;
        }

        try
        {
            return ProtocolValue.FromJsonNode(packet.Payload);
        }
        catch (Exception exception) when (exception is ArgumentException or NotSupportedException or JsonException)
        {
            throw new SocketIoParseException("Invalid Socket.IO JSON payload.", exception);
        }
    }

    private static bool IsBinary(SocketIoPacketType type) =>
        type is SocketIoPacketType.BinaryEvent or SocketIoPacketType.BinaryAck;

    private static void ValidateMaxAttachments(int maxAttachments)
    {
        if (maxAttachments < 1)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxAttachments),
                maxAttachments,
                "maxAttachments must be a positive integer.");
        }
    }
}
