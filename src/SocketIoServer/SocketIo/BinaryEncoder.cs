using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;

namespace SocketIo.Protocol.SocketIo;

/// <summary>
/// Result of encoding a Socket.IO EVENT or ACK, including the text header and ordered binary attachments.
/// </summary>
/// <param name="Header">Socket.IO wire string without the Engine.IO <c>4</c> message prefix.</param>
/// <param name="Attachments">Copied binary attachments in placeholder <c>num</c> order.</param>
/// <param name="Packet">Encoded packet metadata and canonical placeholder JSON payload.</param>
public sealed record SocketIoEncodedPacket(
    string Header,
    IReadOnlyList<byte[]> Attachments,
    SocketIoPacket Packet
)
{
    /// <summary>Whether the packet carries one or more binary attachments.</summary>
    public bool HasAttachments => Attachments.Count > 0;
}

/// <summary>
/// Socket.IO v5 binary attachment encoder matching <c>socket.io-parser@4.2.7</c>
/// <c>deconstructPacket</c>/<c>Encoder.encodeAsBinary</c>.
/// </summary>
public static class BinaryEncoder
{
    /// <summary>Maximum binary attachments accepted per packet (Node default 10).</summary>
    public const int MaxAttachments = SocketIoParser.MaxAttachments;

    /// <summary>
    /// Replaces every nested <see cref="byte"/>[] with a
    /// <c>{"_placeholder":true,"num":N}</c> object and collects copied attachments in depth-first order.
    /// </summary>
    /// <param name="value">CLR, JSON or MsgPack-style value tree.</param>
    /// <param name="attachments">Copied attachments indexed by placeholder <c>num</c>.</param>
    /// <returns>JSON tree containing placeholders, or <see langword="null"/> for null input.</returns>
    /// <exception cref="SocketIoParseException">The value has more than <see cref="MaxAttachments"/> attachments.</exception>
    public static JsonNode? Deconstruct(object? value, out IReadOnlyList<byte[]> attachments)
    {
        var node = ProtocolValue.ToJsonWithAttachments(value, out attachments);
        if (attachments.Count > MaxAttachments)
        {
            throw new SocketIoParseException(
                $"Too many binary attachments: {attachments.Count} exceeds limit {MaxAttachments}.");
        }

        return node;
    }

    /// <summary>
    /// Encodes a Socket.IO EVENT or BINARY_EVENT from an event name and arguments.
    /// </summary>
    /// <param name="eventName">Event name.</param>
    /// <param name="args">Event arguments in wire order.</param>
    /// <param name="namespace">Target namespace; <c>"/"</c> is omitted on the wire.</param>
    /// <param name="id">Optional acknowledgement id.</param>
    /// <returns>Encoded text header, ordered binary attachments and packet metadata.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="eventName"/> is <see langword="null"/>.</exception>
    /// <exception cref="SocketIoParseException">The event name, namespace, id, payload or attachment count is invalid.</exception>
    public static SocketIoEncodedPacket EncodeEvent(
        string eventName,
        object?[]? args = null,
        string @namespace = "/",
        int? id = null)
    {
        ArgumentNullException.ThrowIfNull(eventName);
        args ??= Array.Empty<object?>();

        var payload = new object?[args.Length + 1];
        payload[0] = eventName;
        if (args.Length > 0)
        {
            Array.Copy(args, 0, payload, 1, args.Length);
        }

        return EncodePayload(
            SocketIoPacketType.Event,
            SocketIoPacketType.BinaryEvent,
            @namespace,
            payload,
            id,
            eventName);
    }

    /// <summary>
    /// Encodes a Socket.IO ACK or BINARY_ACK from acknowledgement arguments.
    /// </summary>
    /// <param name="args">Acknowledgement arguments in wire order.</param>
    /// <param name="namespace">Target namespace; <c>"/"</c> is omitted on the wire.</param>
    /// <param name="id">Optional acknowledgement id.</param>
    /// <returns>Encoded text header, ordered binary attachments and packet metadata.</returns>
    /// <exception cref="SocketIoParseException">The namespace, id, payload or attachment count is invalid.</exception>
    public static SocketIoEncodedPacket EncodeAck(
        object?[]? args = null,
        string @namespace = "/",
        int? id = null) =>
        EncodePayload(
            SocketIoPacketType.Ack,
            SocketIoPacketType.BinaryAck,
            @namespace,
            args ?? Array.Empty<object?>(),
            id);

    private static SocketIoEncodedPacket EncodePayload(
        SocketIoPacketType textType,
        SocketIoPacketType binaryType,
        string @namespace,
        object?[] payload,
        int? id,
        string? eventName = null)
    {
        var json = ProtocolValue.SerializeWithAttachments(payload, out var attachments);
        if (attachments.Count > MaxAttachments)
        {
            throw new SocketIoParseException(
                $"Too many binary attachments: {attachments.Count} exceeds limit {MaxAttachments}.");
        }

        var type = attachments.Count > 0 ? binaryType : textType;
        if (eventName is not null)
        {
            SocketIoParser.ValidateEventNameForEncode(type, eventName);
        }

        var packet = new SocketIoPacket(type, @namespace, json, id, attachments.Count);
        var header = SocketIoParser.EncodeValidatedPayload(
            type,
            @namespace,
            json,
            id,
            attachments.Count);
        return new SocketIoEncodedPacket(header, attachments, packet);
    }
}
