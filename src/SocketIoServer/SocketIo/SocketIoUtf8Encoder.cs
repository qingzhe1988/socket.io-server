using System.Buffers;
using System.Globalization;
using System.Text;
using SocketIo.Protocol.Abstractions;

namespace SocketIo.Protocol.SocketIo;

internal static class SocketIoUtf8Encoder
{
    internal static bool TryEncodeAck(
        object?[]? args,
        string? @namespace,
        int? id,
        out byte[]? buffer,
        out int length) =>
        TryEncode(
            SocketIoPacketType.Ack,
            @namespace,
            id,
            args ?? Array.Empty<object?>(),
            eventName: null,
            out buffer,
            out length);

    internal static bool TryEncodeEvent(
        string? eventName,
        object?[]? args,
        string? @namespace,
        int? id,
        out byte[]? buffer,
        out int length) =>
        TryEncode(
            SocketIoPacketType.Event,
            @namespace,
            id,
            args ?? Array.Empty<object?>(),
            eventName,
            out buffer,
            out length);

    private static bool TryEncode(
        SocketIoPacketType type,
        string? @namespace,
        int? id,
        object?[] args,
        string? eventName,
        out byte[]? buffer,
        out int length)
    {
        buffer = null;
        length = 0;
        if (!SocketIoParser.IsValidNamespace(@namespace) || id is < 0 || !IsAsciiText(@namespace!))
        {
            return false;
        }

        if (type == SocketIoPacketType.Event)
        {
            if (eventName is null
                || SocketIoParser.IsReservedEventName(eventName)
                || !ProtocolValue.TryMeasureSimpleString(eventName, out _))
            {
                return false;
            }
        }
        else if (eventName is not null)
        {
            return false;
        }

        if (!ProtocolValue.TryMeasureSimpleJsonElements(args, out var argsLength))
        {
            return false;
        }

        var namespaceBytes = string.Equals(@namespace, "/", StringComparison.Ordinal)
            ? 0
            : @namespace!.Length + 1;
        var idDigits = id.HasValue ? CountDigits(id.Value) : 0;
        long total = 2L + namespaceBytes + idDigits + 2L + argsLength;
        if (eventName is not null)
        {
            total += eventName.Length + 2L;
            if (args.Length > 0)
            {
                total += 1;
            }
        }

        if (total > int.MaxValue)
        {
            return false;
        }

        var rented = ArrayPool<byte>.Shared.Rent((int)total);
        var span = rented.AsSpan();
        var offset = 0;
        span[offset++] = (byte)'4';
        span[offset++] = (byte)('0' + (int)type);
        if (namespaceBytes > 0)
        {
            var written = Encoding.ASCII.GetBytes(@namespace!.AsSpan(), span[offset..]);
            offset += written;
            span[offset++] = (byte)',';
        }

        if (id.HasValue)
        {
            id.Value.TryFormat(span[offset..], out var written, provider: CultureInfo.InvariantCulture);
            offset += written;
        }

        span[offset++] = (byte)'[';
        if (eventName is not null)
        {
            span[offset++] = (byte)'"';
            var written = Encoding.ASCII.GetBytes(eventName.AsSpan(), span[offset..]);
            offset += written;
            span[offset++] = (byte)'"';
            if (args.Length > 0)
            {
                span[offset++] = (byte)',';
            }
        }

        if (args.Length > 0)
        {
            ProtocolValue.WriteSimpleJsonElementsAscii(span, ref offset, args);
        }

        span[offset++] = (byte)']';
        if (offset != (int)total)
        {
            ArrayPool<byte>.Shared.Return(rented);
            return false;
        }

        buffer = rented;
        length = offset;
        return true;
    }

    private static bool IsAsciiText(string text)
    {
        foreach (var character in text)
        {
            if (character < ' ' || character > '~')
            {
                return false;
            }
        }

        return true;
    }

    private static int CountDigits(int value)
    {
        var digits = 1;
        while (value >= 10)
        {
            value /= 10;
            digits++;
        }

        return digits;
    }
}
