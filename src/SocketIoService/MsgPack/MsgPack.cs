// msgpack 编解码入口 — 字节级兼容 notepack.io v3.0.1（Node 版 @socket.io/redis-adapter 跨节点协议）
namespace Queeny.Registry.Protocol.MsgPack;

/// <summary>
/// msgpack 编解码器（纯托管、零外部依赖）。
/// 用于跨节点协议：msg 频道 room 广播、type7 BROADCAST 请求、type9 BROADCAST_ACK 响应。
///
/// 编码规则对齐 notepack.io v3.0.1：
///   - 字符串：fixstr（≤31）/ str8 / str16 / str32（UTF-8 字节长）。
///   - 整数：始终最小编码（正 fixint / uint8-64，负 fixint / int8-64，大端）。
///   - 浮点：float/double 恒按 float64（0xcb）编码，绝不 float32。
///   - 数组：fixarray / array16 / array32；Map：fixmap / map16 / map32（键为字符串）。
///   - 二进制：byte[] → bin8 / bin16 / bin32。
///   - null → nil（0xc0）；bool → 0xc3 / 0xc2。
/// </summary>
public static class MsgPack
{
    /// <summary>将任意受支持的值编码为 msgpack 字节序列。</summary>
    public static byte[] Encode(object? value) => MsgPackEncoder.Encode(value);

    /// <summary>解码 msgpack 字节序列为 .NET 对象（详见 <see cref="MsgPackDecoder"/> 的类型映射）。</summary>
    public static object? Decode(ReadOnlySpan<byte> data) => MsgPackDecoder.Decode(data);

    /// <summary>解码 msgpack 字节数组为 .NET 对象。</summary>
    public static object? Decode(byte[] data) => MsgPackDecoder.Decode(data.AsSpan());
}
