// Socket.IO v5 数据包 — 对 Engine.IO message 帧的解析结果与 wire 编码/解码
using System.Text.Json.Nodes;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Socket.IO protocol v5 packet decoded from or encoded to a text wire string.
/// </summary>
/// <remarks>
/// <para>
/// Wire format: <c>&lt;type&gt;[&lt;attachments&gt;-][&lt;namespace&gt;,][&lt;ack id&gt;]&lt;json&gt;</c>.
/// The attachment count is present only for <see cref="SocketIoPacketType.BinaryEvent"/> and
/// <see cref="SocketIoPacketType.BinaryAck"/> and appears immediately after the type digit, before
/// the namespace and acknowledgement id. The default namespace <c>/</c> is omitted when encoding;
/// namespaces are encoded as <c>&lt;namespace&gt;,</c>. <see cref="Data"/> is the canonical JSON
/// payload text, or an empty string when the packet has no payload.
/// </para>
/// <para>
/// Binary attachments are not resolved by this type. <see cref="Attachments"/> carries the declared
/// count from the header; placeholder reconstruction belongs to the binary layer.
/// </para>
/// </remarks>
/// <param name="Type">Packet type (wire digit 0-6).</param>
/// <param name="Namespace">Namespace name, <c>"/"</c> by default.</param>
/// <param name="Data">Canonical JSON payload text, or empty when no payload is present.</param>
/// <param name="Id">Optional acknowledgement id.</param>
/// <param name="Attachments">Declared binary attachment count (positive only for binary packet types).</param>
public record SocketIoPacket(
    SocketIoPacketType Type,
    string Namespace,
    string Data,
    int? Id,
    int Attachments
)
{
    /// <summary>Socket.IO protocol version implemented by this codec.</summary>
    public const int ProtocolVersion = 5;

    /// <summary>Whether a JSON payload is present.</summary>
    public bool HasData => !string.IsNullOrEmpty(Data);

    /// <summary>
    /// Parsed JSON payload tree, or <see langword="null"/> when no payload is present. A new tree is
    /// returned on each access.
    /// </summary>
    public JsonNode? Payload => HasData ? SocketIoParser.ParsePayloadNode(Data) : null;

    /// <summary>
    /// Decodes a Socket.IO v5 text wire string using the default attachment limit.
    /// </summary>
    /// <param name="raw">Socket.IO wire string (without the Engine.IO <c>4</c> message prefix).</param>
    /// <returns>Decoded packet with validated payload.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="SocketIoParseException">
    /// The packet header, namespace, ack id, attachment count, JSON payload or payload shape is
    /// malformed. The exception's close reason is <c>"parse error"</c>.
    /// </exception>
    public static SocketIoPacket Decode(string raw) => SocketIoParser.Decode(raw);

    /// <summary>
    /// Decodes a Socket.IO v5 text wire string with an explicit attachment limit.
    /// </summary>
    /// <param name="raw">Socket.IO wire string (without the Engine.IO <c>4</c> message prefix).</param>
    /// <param name="maxAttachments">Maximum accepted attachment count (positive).</param>
    /// <returns>Decoded packet with validated payload.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="raw"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="maxAttachments"/> is not positive.</exception>
    /// <exception cref="SocketIoParseException">The packet is malformed or its payload is invalid.</exception>
    public static SocketIoPacket Decode(string raw, int maxAttachments) =>
        SocketIoParser.Decode(raw, maxAttachments);

    /// <summary>
    /// Encodes this packet into a Socket.IO v5 text wire string, validating its namespace, payload
    /// shape and attachment count.
    /// </summary>
    /// <returns>Socket.IO wire string (without the Engine.IO <c>4</c> message prefix).</returns>
    /// <exception cref="SocketIoParseException">The packet is not valid for Socket.IO protocol v5.</exception>
    public string Encode() => SocketIoParser.Encode(this);
}
