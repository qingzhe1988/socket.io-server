using System.Buffers.Binary;
using System.Net;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Queeny.Registry.Protocol.AspNetCore;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;
using CoreSocketIoServer = Queeny.Registry.Protocol.SocketIo.SocketIoServer;

namespace Queeny.Registry.Protocol.Tests.AspNetCore;

[Trait("Category", "AspNetCoreHost")]
public sealed class WebSocketPayloadLimitTests
{
    private const int SmallLimit = 128;

    [Fact]
    public async Task WebSocket_ExactTextAndBinaryPayload_AtConfiguredLimit_Accepted()
    {
        var server = CreateEchoServer(SmallLimit);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token);

            const string prefix = "421[\"ping\",\"";
            const string suffix = "\"]";
            var argument = new string('t', SmallLimit - prefix.Length - suffix.Length);
            var exactText = prefix + argument + suffix;
            Assert.Equal(SmallLimit, Encoding.UTF8.GetByteCount(exactText));

            await SocketIoTestClient.SendTextAsync(webSocket, exactText, cts.Token);
            var textAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:" + argument, textAck, StringComparison.Ordinal);

            // A fragmented text message whose multi-byte UTF-8 code point is split across frames
            // must still be reassembled and decoded by the real-host adapter.
            var fragmentedBytes = Encoding.UTF8.GetBytes("421[\"ping\",\"caf\u00e9\"]");
            var split = Array.IndexOf(fragmentedBytes, (byte)0xC3);
            Assert.True(split > 0);
            await webSocket
                .SendAsync(fragmentedBytes.AsMemory(0, split + 1), WebSocketMessageType.Text, endOfMessage: false, cts.Token);
            await webSocket
                .SendAsync(fragmentedBytes.AsMemory(split + 1), WebSocketMessageType.Text, endOfMessage: true, cts.Token);
            var fragmentedAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:caf\u00e9", fragmentedAck, StringComparison.Ordinal);

            // Exact binary frame length at the configured bound is accepted; the connection stays usable.
            const string binaryHeader = "451-[\"bin\",{\"_placeholder\":true,\"num\":0}]";
            Assert.True(Encoding.UTF8.GetByteCount(binaryHeader) <= SmallLimit);
            await SocketIoTestClient.SendTextAsync(webSocket, binaryHeader, cts.Token);
            var exactBinary = new byte[SmallLimit];
            for (var i = 0; i < exactBinary.Length; i++)
            {
                exactBinary[i] = (byte)i;
            }

            await webSocket
                .SendAsync(exactBinary, WebSocketMessageType.Binary, endOfMessage: true, cts.Token);

            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"after-binary\"]", cts.Token);
            var afterBinaryAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal) && text.Contains("after-binary", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:after-binary", afterBinaryAck, StringComparison.Ordinal);
            Assert.Equal(1, server.Engine.ClientsCount);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WebSocket_OverLimitIncompleteFrame_ClosesEarlyWith1009AndEmptyReason(bool binary)
    {
        var server = CreateEchoServer(SmallLimit);
        var closed = new TaskCompletionSource<(string Reason, string? Description)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        server.Engine.ConnectionClosed += (_, reason, description) => closed.TrySetResult((reason, description));
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            await using var raw = await RawWebSocketClient.ConnectAsync(
                host.Port,
                "/socket.io/?EIO=4&transport=websocket",
                cts.Token);
            var open = await raw.ReadTextFrameAsync(cts.Token);
            Assert.StartsWith("0", open, StringComparison.Ordinal);

            // Declare a huge frame but send only limit + 1 wire bytes. The adapter must reject at the
            // boundary without waiting for EndOfMessage or buffering the declared payload.
            var payload = new byte[SmallLimit + 1];
            payload[0] = (byte)'4';
            using var readCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
            readCts.CancelAfter(TimeSpan.FromSeconds(5));
            var closeTask = raw.ReadCloseFrameAsync(readCts.Token);
            await raw
                .WriteFrameAsync(
                    opcode: binary ? 2 : 1,
                    payload,
                    fin: true,
                    declaredLength: 64L * 1024 * 1024,
                    cts.Token);

            var (status, reason) = await closeTask;

            Assert.Equal(1009, status);
            Assert.Equal(string.Empty, reason);
            var (closeReason, _) = await closed.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.Equal("transport error", closeReason);
            Assert.Equal(0, server.Engine.ClientsCount);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task WebSocket_CompleteOneOverLimit_ClosesWith1009AndEmptyReason(bool binary)
    {
        var server = CreateEchoServer(SmallLimit);
        var closed = new TaskCompletionSource<(string Reason, string? Description)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        server.Engine.ConnectionClosed += (_, reason, description) => closed.TrySetResult((reason, description));
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token);

            if (binary)
            {
                const string binaryHeader = "451-[\"bin\",{\"_placeholder\":true,\"num\":0}]";
                Assert.True(Encoding.UTF8.GetByteCount(binaryHeader) <= SmallLimit);
                await SocketIoTestClient.SendTextAsync(webSocket, binaryHeader, cts.Token);
                await webSocket.SendAsync(
                    new byte[SmallLimit + 1],
                    WebSocketMessageType.Binary,
                    endOfMessage: true,
                    cts.Token);
            }
            else
            {
                const string prefix = "421[\"ping\",\"";
                const string suffix = "\"]";
                var argument = new string('o', SmallLimit - prefix.Length - suffix.Length + 1);
                var oneOver = prefix + argument + suffix;
                Assert.Equal(SmallLimit + 1, Encoding.UTF8.GetByteCount(oneOver));
                await SocketIoTestClient.SendTextAsync(webSocket, oneOver, cts.Token);
            }

            var buffer = new byte[1024];
            WebSocketReceiveResult? closeResult = null;
            while (closeResult is null)
            {
                var result = await webSocket.ReceiveAsync(buffer, cts.Token);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    closeResult = result;
                }
            }

            Assert.Equal(WebSocketCloseStatus.MessageTooBig, closeResult.CloseStatus);
            Assert.Equal(string.Empty, closeResult.CloseStatusDescription ?? string.Empty);
            var (closeReason, _) = await closed.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.Equal("transport error", closeReason);
            Assert.Equal(0, server.Engine.ClientsCount);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task WebSocket_InvalidUtf8Text_ClosesWith1007AndEmptyReason()
    {
        var server = CreateEchoServer(SmallLimit);
        var closed = new TaskCompletionSource<(string Reason, string? Description)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        server.Engine.ConnectionClosed += (_, reason, description) => closed.TrySetResult((reason, description));
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            await using var raw = await RawWebSocketClient.ConnectAsync(
                host.Port,
                "/socket.io/?EIO=4&transport=websocket",
                cts.Token);
            var open = await raw.ReadTextFrameAsync(cts.Token);
            Assert.StartsWith("0", open, StringComparison.Ordinal);

            // Engine.IO message prefix followed by a truncated/invalid UTF-8 sequence.
            var invalidUtf8 = new byte[] { (byte)'4', 0xC3, 0x28 };
            using var readCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
            readCts.CancelAfter(TimeSpan.FromSeconds(5));
            var closeTask = raw.ReadCloseFrameAsync(readCts.Token);
            await raw.WriteFrameAsync(1, invalidUtf8, fin: true, declaredLength: invalidUtf8.Length, cts.Token);

            var (status, reason) = await closeTask;

            Assert.Equal(1007, status);
            Assert.Equal(string.Empty, reason);
            using var eofCts = CancellationTokenSource.CreateLinkedTokenSource(cts.Token);
            eofCts.CancelAfter(TimeSpan.FromSeconds(5));
            Assert.True(await raw.WaitForEndOfStreamAsync(eofCts.Token));
            var (closeReason, _) = await closed.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.Equal("transport error", closeReason);
            Assert.Equal(0, server.Engine.ClientsCount);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task WebSocket_NullMaxHttpBufferSize_AllowsUnboundedFrames()
    {
        var server = CreateEchoServer(maxHttpBufferSize: null);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token);

            const string binaryHeader = "451-[\"bin\",{\"_placeholder\":true,\"num\":0}]";
            await SocketIoTestClient.SendTextAsync(webSocket, binaryHeader, cts.Token);
            var largeBinary = new byte[1_000_001];
            largeBinary[0] = 0x2A;
            await webSocket
                .SendAsync(largeBinary, WebSocketMessageType.Binary, endOfMessage: true, cts.Token);

            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"unbounded\"]", cts.Token);
            var ack = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal) && text.Contains("unbounded", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:unbounded", ack, StringComparison.Ordinal);
            Assert.Equal(1, server.Engine.ClientsCount);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static CoreSocketIoServer CreateEchoServer(long? maxHttpBufferSize)
    {
        var options = new SocketIoServerOptions
        {
            Path = "/socket.io/",
            MaxHttpBufferSize = maxHttpBufferSize,
        };
        var server = new CoreSocketIoServer(options);
        server.OnConnection(socket =>
        {
            socket.On("ping", context =>
            {
                if (context.Ack is null)
                {
                    return Task.CompletedTask;
                }

                var arg = string.Empty;
                if (context.Args.Length > 0 && context.Args[0] is string text)
                {
                    arg = text;
                }

                return context.Ack(new object?[] { $"pong:{arg}" });
            });
            return Task.CompletedTask;
        });
        return server;
    }

    private sealed class RawWebSocketClient : IAsyncDisposable
    {
        private readonly TcpClient _tcp;
        private readonly NetworkStream _stream;
        private readonly byte[] _readBuffer = new byte[4096];
        private int _readOffset;
        private int _readCount;

        private RawWebSocketClient(TcpClient tcp)
        {
            _tcp = tcp;
            _stream = tcp.GetStream();
        }

        public static async Task<RawWebSocketClient> ConnectAsync(
            int port,
            string pathAndQuery,
            CancellationToken cancellationToken)
        {
            var tcp = new TcpClient();
            try
            {
                await tcp.ConnectAsync(IPAddress.Loopback, port, cancellationToken);
                var client = new RawWebSocketClient(tcp);
                await client.PerformHandshakeAsync(port, pathAndQuery, cancellationToken);
                return client;
            }
            catch
            {
                tcp.Dispose();
                throw;
            }
        }

        public async Task<string> ReadTextFrameAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                var frame = await ReadFrameAsync(cancellationToken);
                if (frame.OpCode == 0x1)
                {
                    return Encoding.UTF8.GetString(frame.Payload);
                }

                if (frame.OpCode == 0x8)
                {
                    throw new Xunit.Sdk.XunitException(
                        $"Unexpected close frame before text: {DescribeClose(frame.Payload)}");
                }
            }
        }

        public async Task<(int Status, string Reason)> ReadCloseFrameAsync(CancellationToken cancellationToken)
        {
            while (true)
            {
                var frame = await ReadFrameAsync(cancellationToken);
                if (frame.OpCode != 0x8)
                {
                    continue;
                }

                var payload = frame.Payload;
                if (payload.Length < 2)
                {
                    return (0, string.Empty);
                }

                var status = (payload[0] << 8) | payload[1];
                var reason = payload.Length > 2 ? Encoding.UTF8.GetString(payload, 2, payload.Length - 2) : string.Empty;
                return (status, reason);
            }
        }

        public async Task WriteFrameAsync(
            int opcode,
            byte[] payload,
            bool fin,
            long declaredLength,
            CancellationToken cancellationToken)
        {
            ArgumentNullException.ThrowIfNull(payload);
            if (declaredLength < payload.Length)
            {
                throw new ArgumentOutOfRangeException(nameof(declaredLength));
            }

            using var frame = new MemoryStream();
            frame.WriteByte((byte)((fin ? 0x80 : 0) | (opcode & 0x0F)));
            const byte maskBit = 0x80;
            if (declaredLength <= 125)
            {
                frame.WriteByte((byte)(maskBit | (int)declaredLength));
            }
            else if (declaredLength <= ushort.MaxValue)
            {
                frame.WriteByte((byte)(maskBit | 126));
                frame.WriteByte((byte)(declaredLength >> 8));
                frame.WriteByte((byte)declaredLength);
            }
            else
            {
                frame.WriteByte((byte)(maskBit | 127));
                var lengthBytes = new byte[8];
                BinaryPrimitives.WriteInt64BigEndian(lengthBytes, declaredLength);
                frame.Write(lengthBytes, 0, lengthBytes.Length);
            }

            var mask = new byte[4];
            RandomNumberGenerator.Fill(mask);
            frame.Write(mask, 0, mask.Length);
            for (var i = 0; i < payload.Length; i++)
            {
                frame.WriteByte((byte)(payload[i] ^ mask[i % 4]));
            }

            var bytes = frame.ToArray();
            await _stream.WriteAsync(bytes, cancellationToken);
            await _stream.FlushAsync(cancellationToken);
        }

        public async Task<bool> WaitForEndOfStreamAsync(CancellationToken cancellationToken)
        {
            try
            {
                while (true)
                {
                    _readOffset = _readCount;
                    var read = await _stream.ReadAsync(_readBuffer.AsMemory(), cancellationToken);
                    if (read == 0)
                    {
                        return true;
                    }
                }
            }
            catch (IOException)
            {
                return false;
            }
        }

        public ValueTask DisposeAsync()
        {
            _stream.Dispose();
            _tcp.Dispose();
            return ValueTask.CompletedTask;
        }

        private async Task PerformHandshakeAsync(
            int port,
            string pathAndQuery,
            CancellationToken cancellationToken)
        {
            var key = Convert.ToBase64String(RandomNumberGenerator.GetBytes(16));
            var request =
                $"GET {pathAndQuery} HTTP/1.1\r\n" +
                $"Host: 127.0.0.1:{port}\r\n" +
                "Upgrade: websocket\r\n" +
                "Connection: Upgrade\r\n" +
                $"Sec-WebSocket-Key: {key}\r\n" +
                "Sec-WebSocket-Version: 13\r\n" +
                "\r\n";
            await _stream.WriteAsync(Encoding.ASCII.GetBytes(request), cancellationToken);
            await _stream.FlushAsync(cancellationToken);

            using var header = new MemoryStream();
            var single = new byte[1];
            while (true)
            {
                var read = await _stream.ReadAsync(single.AsMemory(), cancellationToken);
                if (read == 0)
                {
                    throw new EndOfStreamException("WebSocket upgrade ended before response headers.");
                }

                header.WriteByte(single[0]);
                var length = (int)header.Length;
                if (length >= 4)
                {
                    var buffer = header.GetBuffer();
                    if (buffer[length - 4] == '\r'
                        && buffer[length - 3] == '\n'
                        && buffer[length - 2] == '\r'
                        && buffer[length - 1] == '\n')
                    {
                        break;
                    }
                }
            }

            var response = Encoding.ASCII.GetString(header.GetBuffer(), 0, (int)header.Length);
            if (!response.StartsWith("HTTP/1.1 101", StringComparison.Ordinal))
            {
                throw new Xunit.Sdk.XunitException("WebSocket upgrade failed: " + response);
            }
        }

        private async Task<RawFrame> ReadFrameAsync(CancellationToken cancellationToken)
        {
            var head = new byte[2];
            await ReadExactAsync(head, cancellationToken);
            var opCode = head[0] & 0x0F;
            var isMasked = (head[1] & 0x80) != 0;
            long length = head[1] & 0x7F;
            if (length == 126)
            {
                var lengthBytes = new byte[2];
                await ReadExactAsync(lengthBytes, cancellationToken);
                length = (lengthBytes[0] << 8) | lengthBytes[1];
            }
            else if (length == 127)
            {
                var lengthBytes = new byte[8];
                await ReadExactAsync(lengthBytes, cancellationToken);
                length = BinaryPrimitives.ReadInt64BigEndian(lengthBytes);
            }

            if (length > int.MaxValue)
            {
                throw new Xunit.Sdk.XunitException("Server frame exceeds supported test payload size.");
            }

            byte[]? mask = null;
            if (isMasked)
            {
                mask = new byte[4];
                await ReadExactAsync(mask, cancellationToken);
            }

            var payload = new byte[(int)length];
            await ReadExactAsync(payload, cancellationToken);
            if (mask is not null)
            {
                for (var i = 0; i < payload.Length; i++)
                {
                    payload[i] ^= mask[i % 4];
                }
            }

            return new RawFrame(opCode, payload);
        }

        private async Task ReadExactAsync(byte[] destination, CancellationToken cancellationToken)
        {
            var filled = 0;
            while (filled < destination.Length)
            {
                if (_readOffset == _readCount)
                {
                    _readOffset = 0;
                    _readCount = await _stream.ReadAsync(_readBuffer.AsMemory(), cancellationToken);
                    if (_readCount == 0)
                    {
                        throw new EndOfStreamException("WebSocket stream ended before the expected frame bytes.");
                    }
                }

                var copy = Math.Min(destination.Length - filled, _readCount - _readOffset);
                Buffer.BlockCopy(_readBuffer, _readOffset, destination, filled, copy);
                _readOffset += copy;
                filled += copy;
            }
        }

        private static string DescribeClose(byte[] payload)
        {
            if (payload.Length < 2)
            {
                return "<no status>";
            }

            var status = (payload[0] << 8) | payload[1];
            var reason = payload.Length > 2 ? Encoding.UTF8.GetString(payload, 2, payload.Length - 2) : string.Empty;
            return $"{status} '{reason}'";
        }

        private readonly record struct RawFrame(int OpCode, byte[] Payload);
    }
}
