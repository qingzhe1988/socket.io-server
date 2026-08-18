// 未知 msgpack ext 类型的解码结果表示
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>未知 msgpack ext 类型（非 timestamp）的解码结果，等价 notepack 返回的 [type, buffer]。</summary>
/// <param name="Type">ext 类型码（有符号，-128..127）</param>
/// <param name="Data">ext 载荷原始字节</param>
public sealed record MsgPackExtension(sbyte Type, byte[] Data);
