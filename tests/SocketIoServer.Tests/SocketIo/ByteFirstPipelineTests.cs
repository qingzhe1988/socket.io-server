using System.Buffers;
using System.Text;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.SocketIo;
using Xunit;

namespace SocketIo.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoCodec")]
public sealed class ByteFirstPipelineTests
{
    [Fact]
    public void Utf8Reconstructor_DecodesSimpleAndComplexPayloads_WithFallbackParity()
    {
        var simple = new BinaryReconstructor().AddUtf8(Encoding.UTF8.GetBytes("2[\"echo\",\"abc\"]"));
        Assert.NotNull(simple);
        Assert.Equal(SocketIoPacketType.Event, simple!.Type);
        Assert.Equal("/", simple.Namespace);
        Assert.Null(simple.Id);
        Assert.Equal(0, simple.Attachments);
        Assert.True(ProtocolValue.DeepEquals(new object?[] { "echo", "abc" }, simple.Payload));

        var ack = new BinaryReconstructor().AddUtf8(Encoding.UTF8.GetBytes("307[\"ok\",1]"));
        Assert.NotNull(ack);
        Assert.Equal(SocketIoPacketType.Ack, ack!.Type);
        Assert.Equal(7, ack.Id);
        Assert.True(ProtocolValue.DeepEquals(new object?[] { "ok", 1L }, ack.Payload));

        var complexBytes = Encoding.UTF8.GetBytes("2/custom,7[\"evt\",\"héllo\",{\"a\":[1,2]}]");
        var complex = new BinaryReconstructor().AddUtf8(complexBytes);
        var stringExpected = new BinaryReconstructor().AddText(Encoding.UTF8.GetString(complexBytes));
        Assert.NotNull(complex);
        Assert.NotNull(stringExpected);
        Assert.Equal(SocketIoPacketType.Event, complex!.Type);
        Assert.Equal("/custom", complex.Namespace);
        Assert.Equal(7, complex.Id);
        Assert.True(ProtocolValue.DeepEquals(stringExpected!.Payload, complex.Payload));

        var binaryHeader = Encoding.UTF8.GetBytes("51-[\"evt\",{\"_placeholder\":true,\"num\":0}]");
        var binary = new BinaryReconstructor();
        Assert.Null(binary.AddUtf8(binaryHeader));
        var reconstructed = binary.AddBinary(new byte[] { 1, 2, 3 });
        Assert.NotNull(reconstructed);
        Assert.True(
            ProtocolValue.DeepEquals(
                new object?[] { "evt", new byte[] { 1, 2, 3 } },
                reconstructed!.Payload));
    }

    [Fact]
    public void Utf8Encoder_MatchesBinaryEncoderForSimpleFrames_AndFallsBackForComplexValues()
    {
        var ackArgs = new object?[] { "abc", true, null };
        Assert.True(SocketIoUtf8Encoder.TryEncodeAck(ackArgs, "/custom", 42, out var ackBuffer, out var ackLength));
        try
        {
            var expected = "4" + BinaryEncoder.EncodeAck(ackArgs, "/custom", 42).Header;
            Assert.Equal(expected, Encoding.UTF8.GetString(ackBuffer!, 0, ackLength));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(ackBuffer!);
        }

        var eventArgs = new object?[] { "x", false };
        Assert.True(
            SocketIoUtf8Encoder.TryEncodeEvent(
                "evt",
                eventArgs,
                "/sdtus",
                9,
                out var eventBuffer,
                out var eventLength));
        try
        {
            var expected = "4" + BinaryEncoder.EncodeEvent("evt", eventArgs, "/sdtus", 9).Header;
            Assert.Equal(expected, Encoding.UTF8.GetString(eventBuffer!, 0, eventLength));
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(eventBuffer!);
        }

        Assert.False(
            SocketIoUtf8Encoder.TryEncodeEvent(
                "connect",
                Array.Empty<object?>(),
                "/",
                null,
                out var reservedBuffer,
                out _));
        Assert.Null(reservedBuffer);

        Assert.False(
            SocketIoUtf8Encoder.TryEncodeAck(
                new object?[] { new byte[] { 1 } },
                "/",
                0,
                out var binaryBuffer,
                out _));
        Assert.Null(binaryBuffer);

        Assert.False(
            SocketIoUtf8Encoder.TryEncodeAck(
                new object?[] { "x" },
                "/héllo",
                0,
                out var unicodeNamespaceBuffer,
                out _));
        Assert.Null(unicodeNamespaceBuffer);
    }
}
