using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoClient")]
public sealed class SocketIoClientTests
{
    [Fact]
    public async Task Connect_RootNamespace_SendsAckWithSocketId_NoPidOrOffset_AndCancelsTimer()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        var handshake = new SocketIoHandshake
        {
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["authorization"] = "Bearer header-token",
            },
            Query = new Dictionary<string, string>(StringComparer.Ordinal) { ["q"] = "1" },
            Url = "/socket.io/?q=1&EIO=4&transport=websocket",
            Secure = true,
            Xdomain = true,
        };

        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry, handshake);
        Assert.Equal(2, fixture.Time.ActiveTimerCount);
        Assert.Equal(fixture.Connection.Sid, client.Id);

        await fixture.Connection.ReceivePacketAsync(
            Message("0{\"token\":\"abc\",\"nested\":{\"n\":1}}"));

        var messagePackets = fixture.Transport.Sent
            .Where(packet => packet.Type == EngineIoPacketType.Message)
            .ToArray();
        var ack = Assert.Single(messagePackets);
        Assert.StartsWith("40", ack.Encode());
        var sid = AssertSingleSocketId(ack);
        Assert.Equal($"40{{\"sid\":\"{sid}\"}}", ack.Encode());
        Assert.Matches("^[A-Za-z0-9_-]{20}$", sid);
        Assert.NotEqual(fixture.Connection.Sid, sid);
        using (var document = JsonDocument.Parse(ack.Data[1..]))
        {
            Assert.Equal(new[] { "sid" }, document.RootElement.EnumerateObject().Select(p => p.Name).ToArray());
        }

        var context = Assert.Single(handler.ConnectContexts);
        Assert.Same(client, context.Client);
        Assert.Equal("/", context.Namespace);
        Assert.Equal(sid, context.SocketId);
        Assert.Equal("abc", context.Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal(1L, context.Handshake.Auth["nested"]!["n"]!.GetValue<long>());
        Assert.Equal("Bearer header-token", context.Handshake.Headers["authorization"]);
        Assert.Equal("1", context.Handshake.Query["q"]);
        Assert.Equal("127.0.0.1", context.Handshake.Address);
        Assert.Equal(fixture.Time.Start.ToUnixTimeMilliseconds(), context.Handshake.Issued);
        Assert.Equal("/socket.io/?q=1&EIO=4&transport=websocket", context.Handshake.Url);
        Assert.True(context.Handshake.Secure);
        Assert.True(context.Handshake.Xdomain);

        var socket = Assert.Single(handler.ConnectedSockets);
        Assert.Same(socket, client.GetSocket("/"));
        Assert.Equal(sid, client.GetSocketId("/"));
        Assert.Same(socket, client.Sockets[sid]);
        Assert.Same(context.Handshake, client.GetHandshake("/"));
        Assert.Equal(1, fixture.Time.ActiveTimerCount); // only Engine.IO ping timer remains

        fixture.Time.AdvanceMilliseconds(1000);
        Assert.False(client.IsClosed);
        Assert.Equal(EngineIoConnectionState.Open, fixture.Connection.State);
        Assert.Empty(handler.Disconnects);
    }

    [Fact]
    public async Task Connect_SdtusNamespace_RegisteredThroughRegistry_UsesNamespaceAckAndAuth()
    {
        var fixture = await Fixture.CreateAsync();
        var handler = new TestNamespaceHandler("sdtus");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);

        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{\"device\":\"d1\",\"port\":9000}"));

        var ack = Assert.Single(
            fixture.Transport.Sent,
            packet => packet.Type == EngineIoPacketType.Message);
        var sid = AssertSingleSocketId(ack);
        Assert.Equal($"40/sdtus,{{\"sid\":\"{sid}\"}}", ack.Encode());

        var context = Assert.Single(handler.ConnectContexts);
        Assert.Equal("/sdtus", context.Namespace);
        Assert.Equal(sid, context.SocketId);
        Assert.Equal("d1", context.Handshake.Auth["device"]!.GetValue<string>());
        Assert.Equal(9000L, context.Handshake.Auth["port"]!.GetValue<long>());
        Assert.Same(Assert.Single(handler.ConnectedSockets), client.GetSocket("/sdtus"));
        Assert.Null(client.GetSocket("/"));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Connect_UnknownNamespace_SendsInvalidNamespaceConnectError_AndKeepsConnectionOpen()
    {
        var fixture = await Fixture.CreateAsync();
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(new TestNamespaceHandler("/"));

        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        await fixture.Connection.ReceivePacketAsync(Message("0/missing,{\"x\":1}"));

        var error = Assert.Single(
            fixture.Transport.Sent,
            packet => packet.Type == EngineIoPacketType.Message);
        Assert.Equal("44/missing,{\"message\":\"Invalid namespace\"}", error.Encode());
        Assert.False(client.IsClosed);
        Assert.Null(client.GetSocket("/missing"));
        Assert.Empty(client.Sockets);
        Assert.Equal(2, fixture.Time.ActiveTimerCount); // connect timeout still pending

        // Node leaves the connect timeout running when no namespace joined; cleanup closes the client.
        fixture.Time.AdvanceMilliseconds(70);
        Assert.True(client.IsClosed);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Connect_MiddlewareRejection_SendsConnectErrorWithMessageAndData_AndLeavesTimeoutPending()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var handler = new TestNamespaceHandler("/")
        {
            ConnectAsyncHandler = (_, _) => Task.FromResult(SocketIoClientConnectResult.Reject(
                "denied",
                new JsonObject { ["code"] = 7 })),
        };
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        await fixture.Connection.ReceivePacketAsync(Message("0{\"token\":\"bad\"}"));

        var error = Assert.Single(
            fixture.Transport.Sent,
            packet => packet.Type == EngineIoPacketType.Message);
        Assert.Equal(
            "44{\"message\":\"denied\",\"data\":{\"code\":7}}",
            error.Encode());
        Assert.False(client.IsClosed);
        Assert.Empty(client.Sockets);
        Assert.Equal(2, fixture.Time.ActiveTimerCount);
        Assert.Empty(handler.ConnectedSockets);

        fixture.Time.AdvanceMilliseconds(70);
        Assert.True(client.IsClosed);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
    }

    [Fact]
    public async Task Connect_MultipleNamespaces_OneTransport_IsolatesAuthAndSockets()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var rootHandler = new TestNamespaceHandler("/");
        var sdtusHandler = new TestNamespaceHandler("/sdtus");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(rootHandler);
        registry.Register(sdtusHandler);

        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        await fixture.Connection.ReceivePacketAsync(Message("0{\"token\":\"root-token\"}"));
        fixture.Time.AdvanceMilliseconds(10);
        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{\"token\":\"sdtus-token\",\"n\":2}"));

        var acks = fixture.Transport.Sent
            .Where(packet => packet.Type == EngineIoPacketType.Message)
            .ToArray();
        Assert.Equal(2, acks.Length);
        var rootSid = AssertSingleSocketId(acks[0]);
        var sdtusSid = AssertSingleSocketId(acks[1]);
        Assert.Equal($"40{{\"sid\":\"{rootSid}\"}}", acks[0].Encode());
        Assert.Equal($"40/sdtus,{{\"sid\":\"{sdtusSid}\"}}", acks[1].Encode());
        Assert.NotEqual(rootSid, sdtusSid);

        Assert.Equal("root-token", Assert.Single(rootHandler.ConnectContexts).Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal("sdtus-token", Assert.Single(sdtusHandler.ConnectContexts).Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal(fixture.Time.Start.ToUnixTimeMilliseconds(), rootHandler.ConnectContexts[0].Handshake.Issued);
        Assert.Equal(
            fixture.Time.Start.AddMilliseconds(10).ToUnixTimeMilliseconds(),
            sdtusHandler.ConnectContexts[0].Handshake.Issued);

        Assert.Equal(2, client.Sockets.Count);
        Assert.Equal(rootSid, client.GetSocketId("/"));
        Assert.Equal(sdtusSid, client.GetSocketId("/sdtus"));
        Assert.NotSame(client.GetSocket("/"), client.GetSocket("/sdtus"));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(100);
        Assert.False(client.IsClosed);
        Assert.Equal(EngineIoConnectionState.Open, fixture.Connection.State);
    }

    [Fact]
    public async Task Packets_MultiplexAcrossNamespaceSockets_AndClientDisconnectRemovesOnlyThatNamespace()
    {
        var fixture = await Fixture.CreateAsync();
        var rootHandler = new TestNamespaceHandler("/");
        var sdtusHandler = new TestNamespaceHandler("/sdtus");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(rootHandler);
        registry.Register(sdtusHandler);

        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{}"));

        var rootSocket = client.GetSocket("/")!;
        var sdtusSocket = client.GetSocket("/sdtus")!;

        await fixture.Connection.ReceivePacketAsync(Message("2[\"ping\",1]"));
        await fixture.Connection.ReceivePacketAsync(Message("2/sdtus,[\"ping\",2]"));

        var rootPacket = Assert.Single(rootHandler.Packets);
        Assert.Same(rootSocket, rootPacket.Socket);
        Assert.Equal(SocketIoPacketType.Event, rootPacket.Packet.Type);
        Assert.Equal("/", rootPacket.Packet.Namespace);
        var rootPayload = Assert.IsAssignableFrom<object?[]>(rootPacket.Packet.Payload);
        Assert.Equal("ping", rootPayload[0]);
        Assert.Equal(1L, Convert.ToInt64(rootPayload[1]));

        var sdtusPacket = Assert.Single(sdtusHandler.Packets);
        Assert.Same(sdtusSocket, sdtusPacket.Socket);
        Assert.Equal("/sdtus", sdtusPacket.Packet.Namespace);
        var sdtusPayload = Assert.IsAssignableFrom<object?[]>(sdtusPacket.Packet.Payload);
        Assert.Equal(2L, Convert.ToInt64(sdtusPayload[1]));

        await fixture.Connection.ReceivePacketAsync(Message("1/sdtus,"));

        var disconnect = Assert.Single(sdtusHandler.Disconnects);
        Assert.Same(sdtusSocket, disconnect.Socket);
        Assert.Equal("client namespace disconnect", disconnect.Reason);
        Assert.Null(disconnect.Description);
        Assert.Null(client.GetSocket("/sdtus"));
        Assert.Same(rootSocket, client.GetSocket("/"));
        Assert.False(client.IsClosed);
        Assert.Empty(rootHandler.Disconnects);
    }

    [Fact]
    public async Task ConnectTimeout_NoConnect_ClosesAtExactBoundary_AndCleansTimers()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(new TestNamespaceHandler("/"));
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(69);
        Assert.False(client.IsClosed);
        Assert.Equal(EngineIoConnectionState.Open, fixture.Connection.State);
        Assert.Equal(0, fixture.Transport.CloseCount);

        fixture.Time.AdvanceMilliseconds(1);
        Assert.True(client.IsClosed);
        Assert.Equal("forced server close", client.CloseReason);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal("forced close", fixture.Connection.CloseReason);
        Assert.Equal(1, fixture.Transport.CloseCount);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Empty(client.Sockets);
    }

    [Fact]
    public async Task ConnectTimeout_CancelledOnSuccessfulConnect_BeforeDeadline()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        fixture.Time.AdvanceMilliseconds(69);
        Assert.False(client.IsClosed);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        Assert.NotNull(client.GetSocket("/"));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(1); // exactly connectTimeout
        Assert.False(client.IsClosed);
        Assert.Equal(EngineIoConnectionState.Open, fixture.Connection.State);
        fixture.Time.AdvanceMilliseconds(1);
        Assert.False(client.IsClosed);
        Assert.NotNull(client.GetSocket("/"));
        Assert.Empty(handler.Disconnects);
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task ConnectTimeout_SlowMiddlewareBeyondTimeout_Closes_AndLateCompletionDoesNotConnectOrAck()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var completion = new TaskCompletionSource<SocketIoClientConnectResult>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var socket = new SocketIoSocket();
        var handler = new TestNamespaceHandler("/")
        {
            ConnectAsyncHandler = (_, _) => completion.Task,
        };
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        var receiveTask = fixture.Connection.ReceivePacketAsync(Message("0{\"slow\":true}"));
        Assert.False(receiveTask.IsCompleted);
        Assert.Single(handler.ConnectContexts);

        fixture.Time.AdvanceMilliseconds(69);
        Assert.False(client.IsClosed);

        fixture.Time.AdvanceMilliseconds(1);
        Assert.True(client.IsClosed);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
        Assert.DoesNotContain(fixture.Transport.Sent, p => p.Type == EngineIoPacketType.Message);

        // Connect timeout must release the waiting receive task without releasing the handler gate.
        await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        completion.SetResult(SocketIoClientConnectResult.Accept(socket));
        var abandoned = await handler.Abandoned.Task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.DoesNotContain(fixture.Transport.Sent, p => p.Type == EngineIoPacketType.Message);
        Assert.Empty(client.Sockets);
        Assert.Empty(handler.ConnectedSockets);
        Assert.Same(socket, abandoned);
        Assert.Same(socket, Assert.Single(handler.AbandonedSockets));
        Assert.Empty(handler.Disconnects);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task ConnectTimeout_SlowMiddlewareWithinTimeout_ConnectsAndStaysConnected()
    {
        var fixture = await Fixture.CreateAsync(connectTimeout: 70);
        var completion = new TaskCompletionSource<SocketIoClientConnectResult>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var handler = new TestNamespaceHandler("/")
        {
            ConnectAsyncHandler = (_, _) => completion.Task,
        };
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        var receiveTask = fixture.Connection.ReceivePacketAsync(Message("0{\"slow\":true}"));
        fixture.Time.AdvanceMilliseconds(25);
        Assert.False(client.IsClosed);

        var socket = new SocketIoSocket();
        completion.SetResult(SocketIoClientConnectResult.Accept(socket));
        await receiveTask;

        var ack = Assert.Single(
            fixture.Transport.Sent,
            packet => packet.Type == EngineIoPacketType.Message);
        var sid = AssertSingleSocketId(ack);
        Assert.Equal($"40{{\"sid\":\"{sid}\"}}", ack.Encode());
        Assert.Same(socket, client.GetSocket("/"));
        Assert.Same(socket, Assert.Single(handler.ConnectedSockets));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(120);
        Assert.False(client.IsClosed);
        Assert.Equal(EngineIoConnectionState.Open, fixture.Connection.State);
        Assert.NotNull(client.GetSocket("/"));
    }

    [Fact]
    public async Task TransportClose_DisconnectsAllNamespaceSockets_WithTransportCloseReason()
    {
        var fixture = await Fixture.CreateAsync();
        var rootHandler = new TestNamespaceHandler("/");
        var sdtusHandler = new TestNamespaceHandler("/sdtus");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(rootHandler);
        registry.Register(sdtusHandler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{}"));
        var rootSocket = client.GetSocket("/")!;
        var sdtusSocket = client.GetSocket("/sdtus")!;

        await fixture.Connection.HandleTransportCloseAsync();
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        var rootDisconnect = Assert.Single(rootHandler.Disconnects);
        Assert.Same(rootSocket, rootDisconnect.Socket);
        Assert.Equal("transport close", rootDisconnect.Reason);
        Assert.Null(rootDisconnect.Description);
        var sdtusDisconnect = Assert.Single(sdtusHandler.Disconnects);
        Assert.Same(sdtusSocket, sdtusDisconnect.Socket);
        Assert.Equal("transport close", sdtusDisconnect.Reason);
        Assert.True(client.IsClosed);
        Assert.Equal("transport close", client.CloseReason);
        Assert.Empty(client.Sockets);
        Assert.Empty(client.Connections);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task TransportError_DisconnectsAllSockets_WithTransportErrorReasonAndDescription()
    {
        var fixture = await Fixture.CreateAsync();
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));

        await fixture.Connection.HandleTransportErrorAsync("socket hang up");
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        var disconnect = Assert.Single(handler.Disconnects);
        Assert.Equal("transport error", disconnect.Reason);
        Assert.Equal("socket hang up", disconnect.Description);
        Assert.True(client.IsClosed);
        Assert.Equal("transport error", client.CloseReason);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task ForcedServerClose_DisconnectsSockets_WithForcedServerCloseReason()
    {
        var fixture = await Fixture.CreateAsync();
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));

        await client.CloseAsync();
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        var disconnect = Assert.Single(handler.Disconnects);
        Assert.Equal("forced server close", disconnect.Reason);
        Assert.True(client.IsClosed);
        Assert.Equal("forced server close", client.CloseReason);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal("forced close", fixture.Connection.CloseReason);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task MalformedSocketIoPacket_ClosesWithParseError_WithoutCrashing_AndCleansState()
    {
        var fixture = await Fixture.CreateAsync();
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        var socket = client.GetSocket("/")!;

        await fixture.Connection.ReceivePacketAsync(Message("not-a-valid-socketio-packet"));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        var disconnect = Assert.Single(handler.Disconnects);
        Assert.Same(socket, disconnect.Socket);
        Assert.Equal("parse error", disconnect.Reason);
        Assert.True(client.IsClosed);
        Assert.Equal("parse error", client.CloseReason);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal("parse error", fixture.Connection.CloseReason);
        Assert.Empty(client.Sockets);
        Assert.Empty(client.Connections);
        Assert.Equal(1, fixture.Transport.CloseCount);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task MalformedPacketAfterPartialBinaryHeader_ClosesWithParseError_AndResetsReconstructor()
    {
        var fixture = await Fixture.CreateAsync();
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));

        await fixture.Connection.ReceivePacketAsync(
            Message("51-[\"evt\",{\"_placeholder\":true,\"num\":0}]"));
        Assert.Empty(handler.Packets);
        await fixture.Connection.ReceivePacketAsync(Message("2[\"plaintext\"]"));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(client.IsClosed);
        Assert.Equal("parse error", client.CloseReason);
        Assert.Equal("parse error", fixture.Connection.CloseReason);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
        Assert.Empty(handler.Packets);
    }

    [Fact]
    public async Task BinaryInboundAndOutbound_WireReconstructorAndEncoderOverEngineIoFrames()
    {
        var fixture = await Fixture.CreateAsync();
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        fixture.Transport.Sent.Clear();

        // Inbound text header + raw Engine.IO binary message frame.
        await fixture.Connection.ReceivePacketAsync(
            Message("51-[\"evt\",{\"_placeholder\":true,\"num\":0}]"));
        Assert.Empty(handler.Packets);
        await fixture.Connection.ReceivePacketAsync(
            new EngineIoPacket(EngineIoPacketType.Message, new byte[] { 1, 2, 3 }));

        var inbound = Assert.Single(handler.Packets);
        Assert.Equal(SocketIoPacketType.Event, inbound.Packet.Type);
        Assert.Equal(1, inbound.Packet.Attachments);
        var payload = Assert.IsAssignableFrom<object?[]>(inbound.Packet.Payload);
        Assert.Equal("evt", payload[0]);
        Assert.Equal(new byte[] { 1, 2, 3 }, Assert.IsType<byte[]>(payload[1]));

        // Outbound binary EVENT and ACK header/attachments order.
        await client.SendEventAsync("evt", new object?[] { new byte[] { 4, 5 } }, id: 7);
        await client.SendAckAsync(new object?[] { new byte[] { 6 } }, id: 3);

        Assert.Equal(4, fixture.Transport.Sent.Count);
        var eventHeader = fixture.Transport.Sent[0];
        Assert.Equal(EngineIoPacketType.Message, eventHeader.Type);
        Assert.False(eventHeader.IsBinary);
        Assert.Equal(
            "451-7[\"evt\",{\"_placeholder\":true,\"num\":0}]",
            eventHeader.Encode());
        var eventAttachment = fixture.Transport.Sent[1];
        Assert.Equal(EngineIoPacketType.Message, eventAttachment.Type);
        Assert.True(eventAttachment.IsBinary);
        Assert.Equal(new byte[] { 4, 5 }, eventAttachment.BinaryData);

        var ackHeader = fixture.Transport.Sent[2];
        Assert.Equal(
            "461-3[{\"_placeholder\":true,\"num\":0}]",
            ackHeader.Encode());
        var ackAttachment = fixture.Transport.Sent[3];
        Assert.True(ackAttachment.IsBinary);
        Assert.Equal(new byte[] { 6 }, ackAttachment.BinaryData);

        // Reconstruction state is clean for subsequent text packets.
        await fixture.Connection.ReceivePacketAsync(Message("2[\"after\"]"));
        Assert.Equal(2, handler.Packets.Count);
    }

    [Fact]
    public async Task PacketWithoutConnectedNamespace_ClosesClientAsInvalidState()
    {
        var fixture = await Fixture.CreateAsync();
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(new TestNamespaceHandler("/"));
        await using var client = new SocketIoClient(fixture.Connection, fixture.Options, registry);

        await fixture.Connection.ReceivePacketAsync(Message("2[\"orphan\"]"));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(client.IsClosed);
        Assert.Equal("forced server close", client.CloseReason);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal("forced close", fixture.Connection.CloseReason);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task EngineIoServer_ConnectionOpenedBindsBridge_ConnectAckAndCloseCleansUp()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time, ConnectTimeout = 70 };
        var server = new EngineIoServer(options);
        var handler = new TestNamespaceHandler("/");
        var registry = new SocketIoClientNamespaceRegistry();
        registry.Register(handler);
        var clients = new List<SocketIoClient>();
        server.ConnectionOpened += connection =>
            clients.Add(new SocketIoClient(connection, options, registry));

        var openResponse = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        Assert.Equal(200, openResponse.StatusCode);
        var openBody = Encoding.UTF8.GetString(openResponse.Body);
        var engineSid = ParseOpenSid(openBody);
        var client = Assert.Single(clients);
        Assert.Equal(engineSid, client.Id);
        Assert.Equal(2, time.ActiveTimerCount);

        var post = await server.ProcessHttpRequestAsync(
            PollingRequest("POST", engineSid, "40{\"token\":\"poll\"}"));
        Assert.Equal(200, post.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));

        var pollResponse = await server.ProcessHttpRequestAsync(PollingRequest("GET", engineSid));
        Assert.Equal(200, pollResponse.StatusCode);
        var ackBody = Encoding.UTF8.GetString(pollResponse.Body);
        Assert.StartsWith("40", ackBody);
        using (var document = JsonDocument.Parse(ackBody[2..]))
        {
            var sid = document.RootElement.GetProperty("sid").GetString();
            Assert.Equal(client.GetSocketId("/"), sid);
            Assert.False(string.IsNullOrEmpty(sid));
        }

        Assert.Equal("poll", Assert.Single(handler.ConnectContexts).Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal(1, time.ActiveTimerCount);

        await server.CloseAsync();
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(client.IsClosed);
        Assert.Equal("forced close", client.CloseReason);
        Assert.Equal("forced close", Assert.Single(handler.Disconnects).Reason);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    private static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    private static string AssertSingleSocketId(EngineIoPacket ack)
    {
        var jsonStart = ack.Data.IndexOf('{');
        Assert.True(jsonStart >= 0, $"CONNECT ack has no JSON payload: '{ack.Data}'.");
        using var document = JsonDocument.Parse(ack.Data[jsonStart..]);
        var sid = document.RootElement.GetProperty("sid").GetString();
        Assert.False(string.IsNullOrEmpty(sid));
        return sid!;
    }

    private static EngineIoHttpRequest PollingRequest(string method, string? sid = null, string? body = null)
    {
        var query = sid is null
            ? "?EIO=4&transport=polling"
            : $"?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}";
        Stream stream;
        long? contentLength;
        if (body is not null)
        {
            var bytes = Encoding.UTF8.GetBytes(body);
            stream = new MemoryStream(bytes);
            contentLength = bytes.Length;
        }
        else
        {
            stream = Stream.Null;
            contentLength = 0;
        }

        return new EngineIoHttpRequest
        {
            Method = method,
            Path = "/socket.io/",
            QueryString = query,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = stream,
            ContentLength = contentLength,
            RemoteAddress = "127.0.0.1",
        };
    }

    private static string ParseOpenSid(string openBody)
    {
        Assert.StartsWith("0", openBody);
        using var document = JsonDocument.Parse(openBody[1..]);
        var sid = document.RootElement.GetProperty("sid").GetString();
        Assert.False(string.IsNullOrEmpty(sid));
        return sid!;
    }

    private sealed class Fixture
    {
        private Fixture(
            ManualTimeProvider time,
            RecordingConnectionTransport transport,
            EngineIoConnection connection,
            SocketIoServerOptions options)
        {
            Time = time;
            Transport = transport;
            Connection = connection;
            Options = options;
        }

        public ManualTimeProvider Time { get; }

        public RecordingConnectionTransport Transport { get; }

        public EngineIoConnection Connection { get; }

        public SocketIoServerOptions Options { get; }

        public static async Task<Fixture> CreateAsync(
            int connectTimeout = 70,
            string engineSid = "engine-sid-000000001",
            bool open = true)
        {
            var time = new ManualTimeProvider();
            var transport = new RecordingConnectionTransport("websocket");
            var options = new SocketIoServerOptions
            {
                TimeProvider = time,
                ConnectTimeout = connectTimeout,
            };
            var connection = new EngineIoConnection(engineSid, transport, options, "127.0.0.1");
            transport.Connection = connection;
            if (open)
            {
                await connection.OpenAsync();
            }

            return new Fixture(time, transport, connection, options);
        }
    }

    private sealed class TestNamespaceHandler : ISocketIoClientNamespaceHandler
    {
        private readonly object _gate = new();

        public TestNamespaceHandler(string name)
        {
            Name = name;
        }

        public string Name { get; }

        public Func<SocketIoClientConnectContext, CancellationToken, Task<SocketIoClientConnectResult>>?
            ConnectAsyncHandler { get; set; }

        public List<SocketIoClientConnectContext> ConnectContexts { get; } = new();

        public List<SocketIoSocket> ConnectedSockets { get; } = new();

        public List<SocketIoSocket> AbandonedSockets { get; } = new();

        public TaskCompletionSource<SocketIoSocket> Abandoned { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public List<(SocketIoSocket Socket, string Reason, string? Description)> Disconnects { get; } = new();

        public List<(SocketIoSocket Socket, SocketIoDecodedPacket Packet)> Packets { get; } = new();

        public Task<SocketIoClientConnectResult> ConnectAsync(
            SocketIoClientConnectContext context,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                ConnectContexts.Add(context);
            }

            if (ConnectAsyncHandler is not null)
            {
                return ConnectAsyncHandler(context, cancellationToken);
            }

            return Task.FromResult(SocketIoClientConnectResult.Accept(new SocketIoSocket()));
        }

        public Task OnSocketConnectedAsync(
            SocketIoClient client,
            SocketIoSocket socket,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                ConnectedSockets.Add(socket);
            }

            return Task.CompletedTask;
        }

        public Task HandlePacketAsync(
            SocketIoClient client,
            SocketIoSocket socket,
            SocketIoDecodedPacket packet,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                Packets.Add((socket, packet));
            }

            return Task.CompletedTask;
        }

        public Task DisconnectAsync(
            SocketIoClient client,
            SocketIoSocket socket,
            string reason,
            string? description,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                Disconnects.Add((socket, reason, description));
            }

            return Task.CompletedTask;
        }

        public Task AbandonConnectAsync(
            SocketIoClient client,
            SocketIoSocket socket,
            CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                AbandonedSockets.Add(socket);
            }

            Abandoned.TrySetResult(socket);
            return Task.CompletedTask;
        }
    }
}
