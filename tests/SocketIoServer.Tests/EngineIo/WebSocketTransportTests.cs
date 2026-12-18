using System.Text;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoWebSocket")]
public sealed class WebSocketTransportTests
{
    private static string EventsFixture(string name) =>
        HandshakeTestFixture.EngineIo.GetProperty("maxPayloadBoundaries").GetProperty(name).GetRawText();

    [Fact]
    public async Task TextFrames_ParseAsEngineIoPackets_AndSendAsTextFrames()
    {
        var fake = new FakeMessageWebSocket();
        var transport = new WebSocketTransport(fake);
        fake.Enqueue(EngineIoWebSocketMessage.FromText("4hello"));
        fake.Enqueue(EngineIoWebSocketMessage.FromText("2"));
        fake.Enqueue(EngineIoWebSocketMessage.FromText("3"));

        var hello = await transport.ReceivePacketAsync();
        var ping = await transport.ReceivePacketAsync();
        var pong = await transport.ReceivePacketAsync();

        Assert.Equal("websocket", transport.Name);
        Assert.True(transport.IsOpen);
        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Message, "hello"), hello);
        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Ping, string.Empty), ping);
        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Pong, string.Empty), pong);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "2[\"evt\",1]"));
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, string.Empty));

        Assert.Equal(new[] { "42[\"evt\",1]", "2" }, fake.TextSent);
        Assert.Empty(fake.BinarySent);
    }

    [Fact]
    public async Task BinaryFrames_AreRawMessageData_NotTypePrefixedText()
    {
        var fake = new FakeMessageWebSocket();
        var transport = new WebSocketTransport(fake);
        var raw = Encoding.UTF8.GetBytes("4not-text");
        fake.Enqueue(EngineIoWebSocketMessage.FromBinary(raw));

        var packet = await transport.ReceivePacketAsync();

        Assert.NotNull(packet);
        Assert.Equal(EngineIoPacketType.Message, packet!.Type);
        Assert.True(packet.IsBinary);
        Assert.Equal(raw, packet.BinaryData);
        Assert.Equal(string.Empty, packet.Data);

        var outbound = new byte[] { 0, 1, 2, 255 };
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, outbound));

        Assert.Empty(fake.TextSent);
        var sent = Assert.Single(fake.BinarySent);
        Assert.Equal(outbound, sent);
        Assert.False(sent.AsSpan().SequenceEqual(Encoding.UTF8.GetBytes("b" + Convert.ToBase64String(outbound))));
    }

    [Fact]
    public async Task OutboundTextAndBinaryFrames_PreserveCallOrder_WhenSendsOverlap()
    {
        var fake = new FakeMessageWebSocket { GateFirstSend = true };
        var transport = new WebSocketTransport(fake);
        var first = transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "first"));
        await fake.FirstSendStarted.Task;

        var second = transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, new byte[] { 1, 2 }));
        var third = transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "third"));

        Assert.Single(fake.Outbound);
        Assert.Equal(("text", "4first"), fake.Outbound[0]);
        Assert.False(second.IsCompleted);
        Assert.False(third.IsCompleted);

        fake.FirstSendRelease.TrySetResult();
        await Task.WhenAll(first, second, third);

        Assert.Equal(
            new[]
            {
                ("text", "4first"),
                ("binary", "0102"),
                ("text", "4third"),
            },
            fake.Outbound);
    }

    [Fact]
    public async Task FragmentedMessages_AreReassembled_ForTextBinaryAndUtf8()
    {
        var fake = new FakeFrameWebSocket();
        var transport = new WebSocketTransport(fake);

        fake.EnqueueFrame(EngineIoWebSocketFrame.Text(Encoding.UTF8.GetBytes("4he"), isFinal: false));
        fake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(Encoding.UTF8.GetBytes("llo"), isFinal: true));
        var text = await transport.ReceivePacketAsync();

        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Message, "hello"), text);

        fake.EnqueueFrame(EngineIoWebSocketFrame.Binary(new byte[] { 1, 2 }, isFinal: false));
        fake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(new byte[] { 3 }, isFinal: false));
        fake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(new byte[] { 4 }, isFinal: true));
        var binary = await transport.ReceivePacketAsync();

        Assert.NotNull(binary);
        Assert.True(binary!.IsBinary);
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, binary.BinaryData);

        var utf8 = Encoding.UTF8.GetBytes("4é");
        Assert.True(utf8.Length == 3);
        fake.EnqueueFrame(EngineIoWebSocketFrame.Text(utf8.AsMemory(0, 2), isFinal: false));
        fake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(utf8.AsMemory(2), isFinal: true));
        var unicodePacket = await transport.ReceivePacketAsync();

        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Message, "é"), unicodePacket);
        Assert.Empty(fake.CloseCalls);
    }

    [Fact]
    public async Task FragmentedMessage_OverLimit_Closes1009_AtCumulativeBoundary()
    {
        var fake = new FakeFrameWebSocket();
        var options = new SocketIoServerOptions { MaxHttpBufferSize = 16 };
        var transport = new WebSocketTransport(fake, options);

        var exact = Encoding.UTF8.GetBytes("4" + new string('a', 15));
        fake.EnqueueFrame(EngineIoWebSocketFrame.Text(exact.AsMemory(0, 7), isFinal: false));
        fake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(exact.AsMemory(7), isFinal: true));
        var accepted = await transport.ReceivePacketAsync();

        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Message, new string('a', 15)), accepted);
        Assert.Empty(fake.CloseCalls);

        var overFake = new FakeFrameWebSocket();
        var overTransport = new WebSocketTransport(overFake, options);
        var over = Encoding.UTF8.GetBytes("4" + new string('b', 16));
        overFake.EnqueueFrame(EngineIoWebSocketFrame.Text(over.AsMemory(0, 7), isFinal: false));
        overFake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(over.AsMemory(7), isFinal: true));

        var exception = await Assert.ThrowsAsync<EngineIoWebSocketPayloadTooLargeException>(
            () => overTransport.ReceivePacketAsync());

        Assert.Equal(17, exception.PayloadLength);
        Assert.Equal(16, exception.MaxPayload);
        Assert.Equal(new (int, string?)[] { (1009, string.Empty) }, overFake.CloseCalls);
        Assert.False(overTransport.IsOpen);
    }

    [Fact]
    public async Task MaxPayloadBoundary_MatchesNodeFixture_ForTextAndBinaryFrames()
    {
        var fixture = EventsFixture("live");
        using var document = System.Text.Json.JsonDocument.Parse(fixture);
        var live = document.RootElement;
        var max = live.GetProperty("maxHttpBufferSize").GetInt64();
        var expectedTextClose = live.GetProperty("wsText").GetProperty("oneOver");
        var expectedBinaryClose = live.GetProperty("wsBinary").GetProperty("oneOver");
        Assert.Equal(262144, max);
        Assert.Equal(1009, expectedTextClose.GetProperty("closeCode").GetInt32());
        Assert.Equal(string.Empty, expectedTextClose.GetProperty("closeReason").GetString());
        Assert.Equal(1009, expectedBinaryClose.GetProperty("closeCode").GetInt32());
        Assert.Equal(string.Empty, expectedBinaryClose.GetProperty("closeReason").GetString());

        // Exact text frame length accepted (the encoded wire length includes the type digit).
        var exactTextFake = new FakeMessageWebSocket();
        var exactTextTransport = new WebSocketTransport(
            exactTextFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        var rawExactText = "4" + new string('a', (int)max - 1);
        exactTextFake.Enqueue(EngineIoWebSocketMessage.FromText(rawExactText));
        var textPacket = await exactTextTransport.ReceivePacketAsync();
        Assert.Equal(EngineIoPacketType.Message, textPacket!.Type);
        Assert.Equal((int)max - 1, textPacket.Data.Length);
        Assert.Empty(exactTextFake.CloseCalls);

        // One byte over closes with 1009 and an empty reason.
        var overTextFake = new FakeMessageWebSocket();
        var overTextTransport = new WebSocketTransport(
            overTextFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        overTextFake.Enqueue(EngineIoWebSocketMessage.FromText("4" + new string('a', (int)max)));
        var textException = await Assert.ThrowsAsync<EngineIoWebSocketPayloadTooLargeException>(
            () => overTextTransport.ReceivePacketAsync());
        Assert.Equal(max + 1, textException.PayloadLength);
        Assert.Equal(new (int, string?)[] { (1009, string.Empty) }, overTextFake.CloseCalls);

        // Exact binary frame length accepted; one byte over closes with 1009 and an empty reason.
        var exactBinaryFake = new FakeMessageWebSocket();
        var exactBinaryTransport = new WebSocketTransport(
            exactBinaryFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        var exactBytes = new byte[(int)max];
        exactBytes[0] = 0x34;
        exactBinaryFake.Enqueue(EngineIoWebSocketMessage.FromBinary(exactBytes));
        var binaryPacket = await exactBinaryTransport.ReceivePacketAsync();
        Assert.NotNull(binaryPacket);
        Assert.True(binaryPacket!.IsBinary);
        Assert.Equal(exactBytes.Length, binaryPacket.BinaryData!.Length);
        Assert.Empty(exactBinaryFake.CloseCalls);

        var overBinaryFake = new FakeMessageWebSocket();
        var overBinaryTransport = new WebSocketTransport(
            overBinaryFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        overBinaryFake.Enqueue(EngineIoWebSocketMessage.FromBinary(new byte[(int)max + 1]));
        var binaryException = await Assert.ThrowsAsync<EngineIoWebSocketPayloadTooLargeException>(
            () => overBinaryTransport.ReceivePacketAsync());
        Assert.Equal(max + 1, binaryException.PayloadLength);
        Assert.Equal(new (int, string?)[] { (1009, string.Empty) }, overBinaryFake.CloseCalls);
    }

    [Fact]
    public async Task MaxPayload_Infinity_AllowsUnboundedFrames()
    {
        var fake = new FakeMessageWebSocket();
        var options = new SocketIoServerOptions { MaxHttpBufferSize = null };
        var transport = new WebSocketTransport(fake, options);
        var size = 1_000_001;

        fake.Enqueue(EngineIoWebSocketMessage.FromText("4" + new string('a', size - 1)));
        var text = await transport.ReceivePacketAsync();
        Assert.Equal(size - 1, text!.Data.Length);

        fake.Enqueue(EngineIoWebSocketMessage.FromBinary(new byte[size]));
        var binary = await transport.ReceivePacketAsync();
        Assert.Equal(size, binary!.BinaryData!.Length);
        Assert.Empty(fake.CloseCalls);
    }

    [Fact]
    public async Task MalformedFragmentation_AndInvalidUtf8_CloseWithProtocolCodes()
    {
        var orphanFake = new FakeFrameWebSocket();
        var orphanTransport = new WebSocketTransport(orphanFake);
        orphanFake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(new byte[] { 1 }, isFinal: true));
        await Assert.ThrowsAsync<InvalidDataException>(() => orphanTransport.ReceiveAsync());
        Assert.Equal(new (int, string?)[] { (1002, string.Empty) }, orphanFake.CloseCalls);

        var newDataFake = new FakeFrameWebSocket();
        var newDataTransport = new WebSocketTransport(newDataFake);
        newDataFake.EnqueueFrame(EngineIoWebSocketFrame.Text(new byte[] { 0x34, 0x61 }, isFinal: false));
        newDataFake.EnqueueFrame(EngineIoWebSocketFrame.Binary(new byte[] { 2 }, isFinal: true));
        await Assert.ThrowsAsync<InvalidDataException>(() => newDataTransport.ReceiveAsync());
        Assert.Equal(new (int, string?)[] { (1002, string.Empty) }, newDataFake.CloseCalls);

        var invalidUtf8Fake = new FakeFrameWebSocket();
        var invalidUtf8Transport = new WebSocketTransport(invalidUtf8Fake);
        invalidUtf8Fake.EnqueueFrame(EngineIoWebSocketFrame.Text(new byte[] { 0x34, 0xC3 }, isFinal: false));
        invalidUtf8Fake.EnqueueFrame(EngineIoWebSocketFrame.Continuation(new byte[] { 0x28 }, isFinal: true));
        await Assert.ThrowsAsync<InvalidDataException>(() => invalidUtf8Transport.ReceiveAsync());
        Assert.Equal(new (int, string?)[] { (1007, string.Empty) }, invalidUtf8Fake.CloseCalls);
    }

    [Fact]
    public async Task ServerClose_SendsCloseHandshakeOnce_AndSendAfterCloseIsNoOp()
    {
        var fake = new FakeMessageWebSocket();
        var transport = new WebSocketTransport(fake);

        await transport.CloseAsync();
        await transport.CloseAsync();
        await transport.CloseAsync(1009, "already closed");

        Assert.Equal(new (int, string?)[] { (1000, "Closing") }, fake.CloseCalls);
        Assert.False(transport.IsOpen);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "after-close"));
        await transport.SendBinaryAsync(new byte[] { 1 });
        await transport.SendTextAsync("4text-after-close");

        Assert.Empty(fake.Outbound);
    }

    [Fact]
    public async Task RemoteClose_MapsToTransportClose_AndRecordsCloseStatusReason()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var fake = new FakeMessageWebSocket();
        var transport = new WebSocketTransport(fake, options);
        fake.Enqueue(EngineIoWebSocketMessage.Close(1001, "peer gone"));

        var message = await transport.ReceiveAsync();

        Assert.NotNull(message);
        Assert.Equal(EngineIoWebSocketMessageType.Close, message!.Type);
        Assert.Equal(1001, transport.RemoteCloseStatus);
        Assert.Equal("peer gone", transport.RemoteCloseReason);
        Assert.False(transport.IsOpen);
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "ignored"));
        Assert.Empty(fake.Outbound);
        Assert.Empty(fake.CloseCalls);

        var connectionFake = new FakeMessageWebSocket();
        var connectionTransport = new WebSocketTransport(connectionFake, options);
        var connection = new EngineIoConnection(
            "sid-remote-close",
            (IEngineIoConnectionTransport)connectionTransport,
            options,
            "10.1.2.3");
        var closed = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closed.Add((reason, description));
        await connection.OpenAsync();
        connectionFake.Enqueue(EngineIoWebSocketMessage.Close(1001, "peer gone"));

        await connection.ReceiveLoopAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal(new[] { ("transport close", (string?)null) }, closed);
        Assert.Equal(1001, connectionTransport.RemoteCloseStatus);
        Assert.Equal("peer gone", connectionTransport.RemoteCloseReason);
        Assert.Empty(connectionFake.CloseCalls);

        var abruptFake = new FakeMessageWebSocket();
        var abruptTransport = new WebSocketTransport(abruptFake, options);
        var abruptConnection = new EngineIoConnection(
            "sid-abrupt",
            (IEngineIoConnectionTransport)abruptTransport,
            options);
        var abruptClosed = new List<(string Reason, string? Description)>();
        abruptConnection.Closed += (reason, description) => abruptClosed.Add((reason, description));
        await abruptConnection.OpenAsync();
        abruptFake.Enqueue(null);

        await abruptConnection.ReceiveLoopAsync();

        Assert.Equal(new[] { ("transport close", (string?)null) }, abruptClosed);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Close_UnblocksPendingReceive()
    {
        var fake = new FakeMessageWebSocket { BlockWhenEmpty = true };
        var transport = new WebSocketTransport(fake);
        var pending = transport.ReceiveAsync();
        Assert.False(pending.IsCompleted);

        await transport.CloseAsync();
        var message = await pending;

        Assert.Null(message);
        Assert.Single(fake.CloseCalls);
        Assert.Equal((1000, "Closing"), fake.CloseCalls[0]);
    }

    [Fact]
    public async Task PerMessageDeflateTrue_IsAcceptedAsNoOp_AndFramesRoundTrip()
    {
        var fake = new FakeMessageWebSocket();
        var options = new SocketIoServerOptions { PerMessageDeflate = true };
        var transport = new WebSocketTransport(fake, options);
        Assert.True(transport.Options.PerMessageDeflate);

        fake.Enqueue(EngineIoWebSocketMessage.FromText("4plain"));
        var packet = await transport.ReceivePacketAsync();
        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Message, "plain"), packet);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "plain"));
        Assert.Equal(new[] { "4plain" }, fake.TextSent);
        Assert.Empty(fake.BinarySent);
        Assert.Empty(fake.CloseCalls);
    }

    [Fact]
    public async Task Connection_PacketEventOrder_AndBinaryReconstructorIntegration()
    {
        var time = new ManualTimeProvider();
        var fake = new FakeMessageWebSocket();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-order", (IEngineIoWebSocket)fake, options, "192.0.2.1");
        var events = new List<string>();
        connection.Packet += packet => events.Add(
            $"packet:{packet.Type}:{(packet.IsBinary ? Convert.ToHexString(packet.BinaryData!) : packet.Data)}");
        connection.OnMessageReceived += packet =>
        {
            events.Add($"message:{(packet.IsBinary ? Convert.ToHexString(packet.BinaryData!) : packet.Data)}");
            return Task.CompletedTask;
        };
        connection.Heartbeat += () => events.Add("heartbeat");
        connection.Closed += (reason, _) => events.Add($"closed:{reason}");

        await connection.OpenAsync();
        fake.Enqueue(EngineIoWebSocketMessage.FromText("4hello"));
        fake.Enqueue(EngineIoWebSocketMessage.FromBinary(new byte[] { 1, 2, 3 }));
        fake.Enqueue(EngineIoWebSocketMessage.FromText("3"));

        await connection.ReceiveLoopAsync();

        Assert.Equal(
            new[]
            {
                "packet:Message:hello",
                "message:hello",
                "packet:Message:010203",
                "message:010203",
                "packet:Pong:",
                "heartbeat",
                "closed:transport close",
            },
            events);
        Assert.Equal(0, time.ActiveTimerCount);

        var reconstructorFake = new FakeMessageWebSocket();
        var reconstructorConnection = new EngineIoConnection(
            "sid-reconstructor",
            (IEngineIoWebSocket)reconstructorFake,
            options);
        var reconstructor = new BinaryReconstructor();
        SocketIoDecodedPacket? decoded = null;
        reconstructorConnection.OnMessageReceived += packet =>
        {
            if (packet.Type == EngineIoPacketType.Message)
            {
                decoded = reconstructor.Add(packet) ?? decoded;
            }

            return Task.CompletedTask;
        };
        await reconstructorConnection.OpenAsync();
        reconstructorFake.Enqueue(EngineIoWebSocketMessage.FromText(
            "4" + "51-[\"evt\",{\"_placeholder\":true,\"num\":0}]"));
        reconstructorFake.Enqueue(EngineIoWebSocketMessage.FromBinary(new byte[] { 9, 8, 7 }));

        await reconstructorConnection.ReceiveLoopAsync();

        Assert.NotNull(decoded);
        Assert.Equal(SocketIoPacketType.Event, decoded!.Type);
        Assert.Equal("/", decoded.Namespace);
        Assert.Equal(1, decoded.Attachments);
        var payload = Assert.IsType<object?[]>(decoded.Payload);
        Assert.Equal("evt", payload[0]);
        Assert.Equal(new byte[] { 9, 8, 7 }, Assert.IsType<byte[]>(payload[1]));
    }

    [Fact]
    public async Task OversizeAndMalformedFrames_ThroughConnection_CloseExpectedAndUnblock()
    {
        var time = new ManualTimeProvider();

        var oversizeFake = new FakeMessageWebSocket();
        var oversizeOptions = new SocketIoServerOptions
        {
            TimeProvider = time,
            MaxHttpBufferSize = 16,
        };
        var oversizeConnection = new EngineIoConnection(
            "sid-oversize",
            (IEngineIoWebSocket)oversizeFake,
            oversizeOptions);
        var oversizeClosed = new List<(string Reason, string? Description)>();
        oversizeConnection.Closed += (reason, description) => oversizeClosed.Add((reason, description));
        await oversizeConnection.OpenAsync();
        oversizeFake.Enqueue(EngineIoWebSocketMessage.FromText("4" + new string('a', 16)));

        await oversizeConnection.ReceiveLoopAsync();

        Assert.Equal(EngineIoConnectionState.Closed, oversizeConnection.State);
        Assert.Equal(new[] { ("transport error", (string?)null) }, oversizeClosed);
        Assert.Equal(new (int, string?)[] { (1009, string.Empty) }, oversizeFake.CloseCalls);
        Assert.Equal(0, time.ActiveTimerCount);

        var malformedFake = new FakeMessageWebSocket();
        var malformedOptions = new SocketIoServerOptions { TimeProvider = time };
        var malformedConnection = new EngineIoConnection(
            "sid-malformed",
            (IEngineIoWebSocket)malformedFake,
            malformedOptions);
        var malformedClosed = new List<(string Reason, string? Description)>();
        malformedConnection.Closed += (reason, description) => malformedClosed.Add((reason, description));
        await malformedConnection.OpenAsync();
        malformedFake.Enqueue(EngineIoWebSocketMessage.FromText("X"));

        await malformedConnection.ReceiveLoopAsync();

        Assert.Equal(EngineIoConnectionState.Closed, malformedConnection.State);
        Assert.Equal(new[] { ("parse error", (string?)null) }, malformedClosed);
        Assert.Equal(new (int, string?)[] { (1000, "Closing") }, malformedFake.CloseCalls);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    private abstract class FakeWebSocketBase : IEngineIoWebSocket
    {
        private readonly object _gate = new();
        private int _sendCount;

        public bool IsOpen { get; set; } = true;

        public bool GateFirstSend { get; set; }

        public bool BlockWhenEmpty { get; set; }

        public TaskCompletionSource FirstSendStarted { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public TaskCompletionSource FirstSendRelease { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<string> TextSent { get; } = new();

        public List<byte[]> BinarySent { get; } = new();

        public List<(string Kind, string Value)> Outbound { get; } = new();

        public List<(int StatusCode, string? Reason)> CloseCalls { get; } = new();

        public abstract Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default);

        public async Task SendTextAsync(string text, CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                TextSent.Add(text);
                Outbound.Add(("text", text));
            }

            await GateAsync().ConfigureAwait(false);
        }

        public async Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            var bytes = data.ToArray();
            lock (_gate)
            {
                BinarySent.Add(bytes);
                Outbound.Add(("binary", Convert.ToHexString(bytes)));
            }

            await GateAsync().ConfigureAwait(false);
        }

        public virtual Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                CloseCalls.Add((statusCode, reason));
                IsOpen = false;
            }

            return Task.CompletedTask;
        }

        private async Task GateAsync()
        {
            if (!GateFirstSend)
            {
                return;
            }

            if (Interlocked.Increment(ref _sendCount) == 1)
            {
                FirstSendStarted.TrySetResult();
                await FirstSendRelease.Task.ConfigureAwait(false);
            }
        }
    }

    private sealed class FakeMessageWebSocket : FakeWebSocketBase
    {
        private readonly object _gate = new();
        private readonly Queue<EngineIoWebSocketMessage?> _inbound = new();
        private TaskCompletionSource<EngineIoWebSocketMessage?>? _pending;
        private bool _closed;

        public void Enqueue(EngineIoWebSocketMessage? message)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter = null;
            lock (_gate)
            {
                if (_pending is not null)
                {
                    waiter = _pending;
                    _pending = null;
                }
                else
                {
                    _inbound.Enqueue(message);
                }
            }

            waiter?.TrySetResult(message);
        }

        public override Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter = null;
            lock (_gate)
            {
                if (_inbound.Count > 0)
                {
                    return Task.FromResult(_inbound.Dequeue());
                }

                if (_closed || !IsOpen || !BlockWhenEmpty)
                {
                    return Task.FromResult<EngineIoWebSocketMessage?>(null);
                }

                waiter = new TaskCompletionSource<EngineIoWebSocketMessage?>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                _pending = waiter;
            }

            cancellationToken.Register(() =>
            {
                lock (_gate)
                {
                    if (ReferenceEquals(_pending, waiter))
                    {
                        _pending = null;
                    }
                }

                waiter.TrySetCanceled(cancellationToken);
            });
            return waiter.Task;
        }

        public override async Task CloseAsync(
            int statusCode,
            string? reason = null,
            CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter;
            lock (_gate)
            {
                _closed = true;
                waiter = _pending;
                _pending = null;
            }

            await base.CloseAsync(statusCode, reason, cancellationToken).ConfigureAwait(false);
            waiter?.TrySetResult(null);
        }
    }

    private sealed class FakeFrameWebSocket : FakeWebSocketBase, IEngineIoWebSocketFrameSource
    {
        private readonly Queue<EngineIoWebSocketFrame?> _frames = new();

        public void EnqueueFrame(EngineIoWebSocketFrame? frame) => _frames.Enqueue(frame);

        public Task<EngineIoWebSocketFrame?> ReceiveFrameAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_frames.Count > 0 ? _frames.Dequeue() : null);
        }

        public override Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default) =>
            Task.FromResult<EngineIoWebSocketMessage?>(null);
    }
}
