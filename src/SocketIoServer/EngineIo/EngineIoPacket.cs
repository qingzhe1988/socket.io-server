// Engine.IO 数据包 — 协议层帧的原始数据
using System.Text;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Engine.IO 数据包。
/// 帧格式: 1 字节 ASCII 类型前缀 (0-6) + UTF-8 文本负载。
/// websocket 传输下，一条 WebSocket 文本消息 = 一帧（无多帧打包）。
/// </summary>
/// <param name="Type">数据包类型</param>
/// <param name="Data">负载数据（纯文本 UTF-8 字符串）</param>
public record EngineIoPacket(
    EngineIoPacketType Type,
    string Data
)
{
    /// <summary>最大帧负载字节数（100 MiB）</summary>
    public const int MaxPayloadBytes = 104857600;

    /// <summary>
    /// 将数据包编码为 wire 格式字符串: 1 字节类型前缀 + 负载文本。
    /// </summary>
    public string Encode()
    {
        return $"{(byte)Type}{Data}";
    }

    /// <summary>
    /// 从 wire 格式字符串解码。首个字符必须是 0-6 的数字。
    /// </summary>
    /// <param name="raw">原始文本帧</param>
    /// <returns>解码后的数据包</returns>
    /// <exception cref="FormatException">帧格式非法</exception>
    /// <exception cref="InvalidDataException">负载超过 MaxPayloadBytes</exception>
    public static EngineIoPacket Decode(string raw)
    {
        if (string.IsNullOrEmpty(raw))
            throw new FormatException("Empty Engine.IO frame");

        var typeDigit = raw[0];
        if (typeDigit < '0' || typeDigit > '6')
            throw new FormatException($"Invalid Engine.IO packet type: '{typeDigit}'");

        var type = (EngineIoPacketType)(typeDigit - '0');
        var data = raw.Length > 1 ? raw[1..] : string.Empty;

        // 按 UTF-8 字节数校验负载上限
        if (Encoding.UTF8.GetByteCount(raw) > MaxPayloadBytes)
            throw new InvalidDataException(
                $"Frame payload exceeds maxHttpBufferSize ({MaxPayloadBytes} bytes)");

        return new EngineIoPacket(type, data);
    }
}
