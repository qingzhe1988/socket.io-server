// Socket.IO 数据包 — 对 Engine.IO message 帧的解析结果
namespace Queeny.Registry.Protocol.SocketIo;

/// <param name="Type">数据包类型</param>
/// <param name="Namespace">命名空间（默认 "/"）</param>
/// <param name="Data">事件数据（JSON 字符串）</param>
/// <param name="Id">ACK 标识（可选，用于请求-应答模式）</param>
/// <param name="Attachments">二进制附件数量</param>
public record SocketIoPacket(
    SocketIoPacketType Type,
    string Namespace,
    string Data,
    int? Id,
    int Attachments
)
{
    /// <summary>
    /// 从 Socket.IO wire 格式字符串解码。
    /// 格式: &lt;type&gt;[&lt;namespace&gt;,][&lt;ack_id&gt;[&lt;attachments&gt;-]]&lt;json&gt;
    /// </summary>
    public static SocketIoPacket Decode(string raw)
    {
        if (string.IsNullOrEmpty(raw))
            throw new FormatException("Empty Socket.IO packet");

        var typeDigit = raw[0];
        if (typeDigit < '0' || typeDigit > '6')
            throw new FormatException($"Invalid Socket.IO packet type: '{typeDigit}'");

        var type = (SocketIoPacketType)(typeDigit - '0');
        var rest = raw[1..];
        var ns = "/";
        int? id = null;
        int attachments = 0;

        if (rest.Length > 0 && rest[0] == '/')
        {
            var commaIdx = rest.IndexOf(',');
            if (commaIdx >= 0)
            {
                ns = rest[..commaIdx];
                rest = rest[(commaIdx + 1)..];
            }
            else
            {
                ns = rest;
                rest = string.Empty;
            }
        }

        if (rest.Length > 0 && char.IsDigit(rest[0]))
        {
            var endIdx = 0;
            while (endIdx < rest.Length && char.IsDigit(rest[endIdx]))
                endIdx++;

            id = int.Parse(rest[..endIdx]);
            rest = rest[endIdx..];

            if (rest.Length > 0 && char.IsDigit(rest[0]))
            {
                var dashIdx = rest.IndexOf('-');
                if (dashIdx > 0)
                {
                    attachments = int.Parse(rest[..dashIdx]);
                    rest = rest[(dashIdx + 1)..];
                }
            }
        }

        return new SocketIoPacket(type, ns, rest, id, attachments);
    }

    /// <summary>编码为 Socket.IO wire 格式字符串</summary>
    public string Encode()
    {
        var typeDigit = (byte)Type;
        var nsPart = Namespace != "/" ? $"{Namespace}," : string.Empty;
        var idPart = Id.HasValue ? $"{Id.Value}" : string.Empty;

        if (Attachments > 0 && Id.HasValue)
            idPart = $"{Id.Value}{Attachments}-";

        return $"{typeDigit}{nsPart}{idPart}{Data}";
    }
}
