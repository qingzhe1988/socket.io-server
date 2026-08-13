// msgpack 解码器 — 字节级对齐 notepack.io v3.0.1
using System.Text;

namespace Queeny.Registry.Protocol.MsgPack;

internal static class MsgPackDecoder
{
    public static object? Decode(ReadOnlySpan<byte> data)
    {
        if (data.Length == 0)
            throw new FormatException("空 msgpack 数据");

        var reader = new MsgPackReader(data);
        var value = reader.ReadValue();
        if (reader.Remaining != 0)
            throw new FormatException($"msgpack 数据尾部存在 {reader.Remaining} 字节未消费");
        return value;
    }
}

/// <summary>只读游标，逐字节读取并构建 .NET 对象。解码类型映射见 <see cref="MsgPack"/>。</summary>
internal ref struct MsgPackReader
{
    private readonly ReadOnlySpan<byte> _data;
    private int _offset;

    public MsgPackReader(ReadOnlySpan<byte> data)
    {
        _data = data;
        _offset = 0;
    }

    public int Remaining => _data.Length - _offset;

    public object? ReadValue()
    {
        byte b = ReadByte();

        if (b <= 0x7f)
            return (long)b;                        // positive fixint 0..127
        if (b >= 0xe0)
            return (long)unchecked((sbyte)b);      // negative fixint -32..-1
        if (b >= 0xc0)
            return ReadExtended(b);                // 0xc0..0xdf
        if (b >= 0xa0)
            return ReadString(b & 0x1f);           // fixstr 0xa0..0xbf
        if (b >= 0x90)
            return ReadArray(b & 0x0f);            // fixarray 0x90..0x9f
        return ReadMap(b & 0x0f);                  // fixmap 0x80..0x8f
    }

    private object? ReadExtended(byte b)
    {
        switch (b)
        {
            case 0xc0: return null;
            case 0xc2: return false;
            case 0xc3: return true;

            case 0xc4: return ReadBin(ReadByte());
            case 0xc5: return ReadBin(ReadUInt16());
            case 0xc6: return ReadBin(checked((int)ReadUInt32()));

            case 0xc7: return ReadExt(ReadByte());
            case 0xc8: return ReadExt(ReadUInt16());
            case 0xc9: return ReadExt(checked((int)ReadUInt32()));
            case 0xd4: return ReadExt(1);
            case 0xd5: return ReadExt(2);
            case 0xd6: return ReadExt(4);
            case 0xd7: return ReadExt(8);
            case 0xd8: return ReadExt(16);

            case 0xca: return ReadFloat32();
            case 0xcb: return ReadFloat64();

            case 0xcc: return (long)ReadByte();
            case 0xcd: return (long)ReadUInt16();
            case 0xce: return (long)ReadUInt32();
            case 0xcf: return ReadUInt64AsNumber();

            case 0xd0: return (long)unchecked((sbyte)ReadByte());
            case 0xd1: return (long)unchecked((short)ReadUInt16());
            case 0xd2: return (long)unchecked((int)ReadUInt32());
            case 0xd3: return unchecked((long)ReadUInt64());

            case 0xd9: return ReadString(ReadByte());
            case 0xda: return ReadString(ReadUInt16());
            case 0xdb: return ReadString(checked((int)ReadUInt32()));

            case 0xdc: return ReadArray(ReadUInt16());
            case 0xdd: return ReadArray(checked((int)ReadUInt32()));

            case 0xde: return ReadMap(ReadUInt16());
            case 0xdf: return ReadMap(checked((int)ReadUInt32()));

            default:
                throw new FormatException($"未知或保留的 msgpack 首字节 0x{b:x2}");
        }
    }

    private byte ReadByte()
    {
        if (_offset >= _data.Length)
            throw new FormatException("msgpack 数据意外结束");
        return _data[_offset++];
    }

    private ushort ReadUInt16()
    {
        var span = ReadSlice(2);
        return (ushort)((span[0] << 8) | span[1]);
    }

    private uint ReadUInt32()
    {
        var span = ReadSlice(4);
        return ((uint)span[0] << 24) | ((uint)span[1] << 16) | ((uint)span[2] << 8) | span[3];
    }

    private ulong ReadUInt64()
    {
        var span = ReadSlice(8);
        return ((ulong)span[0] << 56) | ((ulong)span[1] << 48) | ((ulong)span[2] << 40) | ((ulong)span[3] << 32)
             | ((ulong)span[4] << 24) | ((ulong)span[5] << 16) | ((ulong)span[6] << 8) | span[7];
    }

    private ReadOnlySpan<byte> ReadSlice(int length)
    {
        if (length < 0 || _offset + length > _data.Length)
            throw new FormatException("msgpack 数据意外结束");
        var slice = _data.Slice(_offset, length);
        _offset += length;
        return slice;
    }

    private string ReadString(int byteCount) => Encoding.UTF8.GetString(ReadSlice(byteCount));

    private byte[] ReadBin(int length) => ReadSlice(length).ToArray();

    private object?[] ReadArray(int count)
    {
        var items = new object?[count];
        for (int i = 0; i < count; i++)
            items[i] = ReadValue();
        return items;
    }

    private Dictionary<string, object?> ReadMap(int count)
    {
        var map = new Dictionary<string, object?>(count);
        for (int i = 0; i < count; i++)
        {
            var key = ReadValue();
            var value = ReadValue();
            map[key?.ToString() ?? string.Empty] = value;
        }
        return map;
    }

    private double ReadFloat32()
    {
        uint bits = ReadUInt32();
        return BitConverter.Int32BitsToSingle(unchecked((int)bits));
    }

    private double ReadFloat64()
    {
        ulong bits = ReadUInt64();
        return BitConverter.Int64BitsToDouble(unchecked((long)bits));
    }

    private object ReadUInt64AsNumber()
    {
        ulong value = ReadUInt64();
        return value <= long.MaxValue ? (object)(long)value : value;
    }

    private object? ReadExt(int dataLength)
    {
        sbyte type = unchecked((sbyte)ReadByte());
        var data = ReadSlice(dataLength).ToArray();
        return type == -1 ? ReadTimestamp(data) : new MsgPackExtension(type, data);
    }

    private DateTimeOffset ReadTimestamp(byte[] data)
    {
        switch (data.Length)
        {
            case 4:
            {
                uint seconds = (uint)((data[0] << 24) | (data[1] << 16) | (data[2] << 8) | data[3]);
                return FromTimestamp(seconds, 0);
            }
            case 8:
            {
                uint hi = (uint)((data[0] << 24) | (data[1] << 16) | (data[2] << 8) | data[3]);
                uint lo = (uint)((data[4] << 24) | (data[5] << 16) | (data[6] << 8) | data[7]);
                ulong seconds = ((ulong)(hi & 0x3) << 32) | lo;
                uint nanos = hi >> 2;
                return FromTimestamp(unchecked((long)seconds), nanos);
            }
            case 12:
            {
                uint nanos = (uint)((data[0] << 24) | (data[1] << 16) | (data[2] << 8) | data[3]);
                int hi = unchecked((int)((uint)((data[4] << 24) | (data[5] << 16) | (data[6] << 8) | data[7])));
                uint lo = (uint)((data[8] << 24) | (data[9] << 16) | (data[10] << 8) | data[11]);
                long seconds = ((long)hi << 32) | lo;
                return FromTimestamp(seconds, nanos);
            }
            default:
                throw new FormatException($"非法 timestamp 扩展长度: {data.Length}");
        }
    }

    private static DateTimeOffset FromTimestamp(long seconds, uint nanos) =>
        DateTimeOffset.FromUnixTimeSeconds(seconds).AddTicks(nanos / 100);
}
