// msgpack 编码器 — 字节级对齐 notepack.io v3.0.1
using System.Buffers;
using System.Collections;
using System.Text;

namespace Queeny.Registry.Protocol.MsgPack;

internal static class MsgPackEncoder
{
    public static byte[] Encode(object? value)
    {
        var writer = new ArrayBufferWriter<byte>(64);
        WriteValue(writer, value);
        return writer.WrittenSpan.ToArray();
    }

    private static void WriteValue(ArrayBufferWriter<byte> w, object? value)
    {
        switch (value)
        {
            case null:
                WriteByte(w, 0xc0);
                break;
            case bool b:
                WriteByte(w, b ? (byte)0xc3 : (byte)0xc2);
                break;
            case string s:
                WriteString(w, s);
                break;
            case byte[] bytes:
                WriteBin(w, bytes);
                break;
            case byte ub:
                WriteUnsigned(w, ub);
                break;
            case sbyte sb:
                WriteSigned(w, sb);
                break;
            case short sh:
                WriteSigned(w, sh);
                break;
            case ushort ush:
                WriteUnsigned(w, ush);
                break;
            case int i:
                WriteSigned(w, i);
                break;
            case uint ui:
                WriteUnsigned(w, ui);
                break;
            case long l:
                WriteSigned(w, l);
                break;
            case ulong ul:
                WriteUnsigned(w, ul);
                break;
            case float f:
                WriteFloat64(w, f);
                break;
            case double d:
                WriteFloat64(w, d);
                break;
            case DateTimeOffset dto:
                WriteTimestamp(w, dto);
                break;
            case DateTime dt:
                WriteTimestamp(w, ToUtcDateTimeOffset(dt));
                break;
            case IDictionary<string, object?> map:
                WriteMap(w, map);
                break;
            case IReadOnlyDictionary<string, object?> map:
                WriteMap(w, map);
                break;
            case IDictionary dictionary:
                WriteNonGenericMap(w, dictionary);
                break;
            case IEnumerable seq:
                WriteArray(w, seq);
                break;
            default:
                throw new NotSupportedException(
                    $"msgpack 编码不支持的类型: {value.GetType().FullName}（仅支持 null/bool/string/byte[]/整数/浮点/字典/集合）");
        }
    }

    private static void WriteSigned(ArrayBufferWriter<byte> w, long value)
    {
        if (value >= 0)
        {
            if (value <= 0x7f)
            {
                WriteByte(w, (byte)value);
            }
            else if (value <= byte.MaxValue)
            {
                WriteByte(w, 0xcc);
                WriteByte(w, (byte)value);
            }
            else if (value <= ushort.MaxValue)
            {
                WriteByte(w, 0xcd);
                WriteUInt16BE(w, (ushort)value);
            }
            else if (value <= uint.MaxValue)
            {
                WriteByte(w, 0xce);
                WriteUInt32BE(w, (uint)value);
            }
            else
            {
                WriteByte(w, 0xcf);
                WriteUInt64BE(w, (ulong)value);
            }
        }
        else
        {
            if (value >= -32)
            {
                WriteByte(w, unchecked((byte)value));
            }
            else if (value >= sbyte.MinValue)
            {
                WriteByte(w, 0xd0);
                WriteByte(w, unchecked((byte)(sbyte)value));
            }
            else if (value >= short.MinValue)
            {
                WriteByte(w, 0xd1);
                WriteUInt16BE(w, unchecked((ushort)(short)value));
            }
            else if (value >= int.MinValue)
            {
                WriteByte(w, 0xd2);
                WriteUInt32BE(w, unchecked((uint)(int)value));
            }
            else
            {
                WriteByte(w, 0xd3);
                WriteUInt64BE(w, unchecked((ulong)value));
            }
        }
    }

    private static void WriteUnsigned(ArrayBufferWriter<byte> w, ulong value)
    {
        if (value <= 0x7f)
        {
            WriteByte(w, (byte)value);
        }
        else if (value <= byte.MaxValue)
        {
            WriteByte(w, 0xcc);
            WriteByte(w, (byte)value);
        }
        else if (value <= ushort.MaxValue)
        {
            WriteByte(w, 0xcd);
            WriteUInt16BE(w, (ushort)value);
        }
        else if (value <= uint.MaxValue)
        {
            WriteByte(w, 0xce);
            WriteUInt32BE(w, (uint)value);
        }
        else
        {
            WriteByte(w, 0xcf);
            WriteUInt64BE(w, value);
        }
    }

    private static void WriteString(ArrayBufferWriter<byte> w, string s)
    {
        int byteCount = Encoding.UTF8.GetByteCount(s);
        if (byteCount <= 0x1f)
        {
            WriteByte(w, (byte)(0xa0 | byteCount));
        }
        else if (byteCount <= byte.MaxValue)
        {
            WriteByte(w, 0xd9);
            WriteByte(w, (byte)byteCount);
        }
        else if (byteCount <= ushort.MaxValue)
        {
            WriteByte(w, 0xda);
            WriteUInt16BE(w, (ushort)byteCount);
        }
        else
        {
            WriteByte(w, 0xdb);
            WriteUInt32BE(w, (uint)byteCount);
        }

        var span = w.GetSpan(byteCount);
        Encoding.UTF8.GetBytes(s, span);
        w.Advance(byteCount);
    }

    private static void WriteBin(ArrayBufferWriter<byte> w, byte[] bytes)
    {
        int length = bytes.Length;
        if (length <= byte.MaxValue)
        {
            WriteByte(w, 0xc4);
            WriteByte(w, (byte)length);
        }
        else if (length <= ushort.MaxValue)
        {
            WriteByte(w, 0xc5);
            WriteUInt16BE(w, (ushort)length);
        }
        else
        {
            WriteByte(w, 0xc6);
            WriteUInt32BE(w, (uint)length);
        }

        w.Write(bytes);
    }

    private static void WriteFloat64(ArrayBufferWriter<byte> w, double value)
    {
        WriteByte(w, 0xcb);
        WriteUInt64BE(w, unchecked((ulong)BitConverter.DoubleToInt64Bits(value)));
    }

    private static DateTimeOffset ToUtcDateTimeOffset(DateTime value)
    {
        var utc = value.Kind switch
        {
            DateTimeKind.Utc => value,
            DateTimeKind.Local => value.ToUniversalTime(),
            _ => DateTime.SpecifyKind(value, DateTimeKind.Utc),
        };
        return new DateTimeOffset(utc, TimeSpan.Zero);
    }

    private static void WriteTimestamp(ArrayBufferWriter<byte> w, DateTimeOffset value)
    {
        const long Timestamp32MaxSeconds = 0xFFFF_FFFFL;
        const long Timestamp64MaxSeconds = 0x3_FFFF_FFFFL;

        long ticksSinceEpoch = value.UtcDateTime.Ticks - DateTime.UnixEpoch.Ticks;
        long seconds = Math.DivRem(ticksSinceEpoch, TimeSpan.TicksPerSecond, out long remainderTicks);
        if (remainderTicks < 0)
        {
            seconds -= 1;
            remainderTicks += TimeSpan.TicksPerSecond;
        }

        uint nanos = checked((uint)(remainderTicks * 100));

        if (seconds >= 0 && seconds <= Timestamp64MaxSeconds)
        {
            if (nanos == 0 && seconds <= Timestamp32MaxSeconds)
            {
                WriteByte(w, 0xd6);
                WriteByte(w, 0xff);
                WriteUInt32BE(w, (uint)seconds);
                return;
            }

            uint high = (nanos << 2) | (uint)(seconds >> 32);
            WriteByte(w, 0xd7);
            WriteByte(w, 0xff);
            WriteUInt32BE(w, high);
            WriteUInt32BE(w, (uint)seconds);
            return;
        }

        WriteByte(w, 0xc7);
        WriteByte(w, 0x0c);
        WriteByte(w, 0xff);
        WriteUInt32BE(w, nanos);
        WriteUInt32BE(w, unchecked((uint)(seconds >> 32)));
        WriteUInt32BE(w, unchecked((uint)seconds));
    }

    private static void WriteArray(ArrayBufferWriter<byte> w, IEnumerable seq)
    {
        var items = new List<object?>();
        foreach (var item in seq)
            items.Add(item);

        int count = items.Count;
        if (count <= 0x0f)
        {
            WriteByte(w, (byte)(0x90 | count));
        }
        else if (count <= ushort.MaxValue)
        {
            WriteByte(w, 0xdc);
            WriteUInt16BE(w, (ushort)count);
        }
        else
        {
            WriteByte(w, 0xdd);
            WriteUInt32BE(w, (uint)count);
        }

        foreach (var item in items)
            WriteValue(w, item);
    }

    private static void WriteMap(ArrayBufferWriter<byte> w, IEnumerable<KeyValuePair<string, object?>> pairs)
    {
        var list = new List<KeyValuePair<string, object?>>(pairs);
        WriteMapHeader(w, list.Count);
        foreach (var kv in list)
        {
            WriteString(w, kv.Key);
            WriteValue(w, kv.Value);
        }
    }

    private static void WriteNonGenericMap(ArrayBufferWriter<byte> w, IDictionary dictionary)
    {
        var list = new List<KeyValuePair<string, object?>>(dictionary.Count);
        foreach (DictionaryEntry entry in dictionary)
        {
            if (entry.Key is not string key)
                throw new NotSupportedException(
                    $"msgpack 编码不支持非字符串 map 键: {entry.Key?.GetType().FullName ?? "null"}");
            list.Add(new KeyValuePair<string, object?>(key, entry.Value));
        }

        WriteMapHeader(w, list.Count);
        foreach (var kv in list)
        {
            WriteString(w, kv.Key);
            WriteValue(w, kv.Value);
        }
    }

    private static void WriteMapHeader(ArrayBufferWriter<byte> w, int count)
    {
        if (count <= 0x0f)
        {
            WriteByte(w, (byte)(0x80 | count));
        }
        else if (count <= ushort.MaxValue)
        {
            WriteByte(w, 0xde);
            WriteUInt16BE(w, (ushort)count);
        }
        else
        {
            WriteByte(w, 0xdf);
            WriteUInt32BE(w, (uint)count);
        }
    }

    private static void WriteByte(ArrayBufferWriter<byte> w, byte value)
    {
        var span = w.GetSpan(1);
        span[0] = value;
        w.Advance(1);
    }

    private static void WriteUInt16BE(ArrayBufferWriter<byte> w, ushort value)
    {
        var span = w.GetSpan(2);
        span[0] = (byte)(value >> 8);
        span[1] = (byte)value;
        w.Advance(2);
    }

    private static void WriteUInt32BE(ArrayBufferWriter<byte> w, uint value)
    {
        var span = w.GetSpan(4);
        span[0] = (byte)(value >> 24);
        span[1] = (byte)(value >> 16);
        span[2] = (byte)(value >> 8);
        span[3] = (byte)value;
        w.Advance(4);
    }

    private static void WriteUInt64BE(ArrayBufferWriter<byte> w, ulong value)
    {
        var span = w.GetSpan(8);
        span[0] = (byte)(value >> 56);
        span[1] = (byte)(value >> 48);
        span[2] = (byte)(value >> 40);
        span[3] = (byte)(value >> 32);
        span[4] = (byte)(value >> 24);
        span[5] = (byte)(value >> 16);
        span[6] = (byte)(value >> 8);
        span[7] = (byte)value;
        w.Advance(8);
    }
}
