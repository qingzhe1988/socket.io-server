using System.Collections;
using System.Reflection;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoEvents")]
public sealed class SocketIoEventTests
{
    [Fact]
    public async Task Dispatch_JsonEvent_MultiArgs_DeliversContextAndAck()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        SocketIoEventContext? received = null;
        socket.On("sum", context =>
        {
            received = context;
            return Task.CompletedTask;
        });

        await fixture.Connection.ReceivePacketAsync(
            Message("26[\"sum\",1,\"two\",{\"ok\":true},[3,4]]"));

        Assert.NotNull(received);
        Assert.Equal("sum", received!.EventName);
        Assert.Equal(4, received.Args.Length);
        Assert.Equal(1L, received.Args[0]);
        Assert.Equal("two", received.Args[1]);
        var obj = Assert.IsType<Dictionary<string, object?>>(received.Args[2]);
        Assert.Equal(true, obj["ok"]);
        var list = Assert.IsType<object?[]>(received.Args[3]);
        Assert.Equal(new object?[] { 3L, 4L }, list);
        Assert.NotNull(received.Ack);

        await received.Ack!(new object?[] { "A1", "A2" });
        var ackFrame = Assert.Single(MessagePackets(fixture));
        Assert.Equal("36[\"A1\",\"A2\"]", ackFrame.Data);
    }

    [Fact]
    public async Task Dispatch_BinaryEvent_ReceivesByteArrays_AndAckEncodesBinaryFrames()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        SocketIoEventContext? received = null;
        socket.On("bin", context =>
        {
            received = context;
            return context.Ack!(new object?[] { new byte[] { 7, 8 }, "ok" });
        });

        await fixture.Connection.ReceivePacketAsync(
            Message("51-9[\"bin\",{\"_placeholder\":true,\"num\":0},\"tail\"]"));
        Assert.Null(received);
        await fixture.Connection.ReceivePacketAsync(
            new EngineIoPacket(EngineIoPacketType.Message, new byte[] { 1, 2, 3 }));

        Assert.NotNull(received);
        Assert.Equal("bin", received!.EventName);
        Assert.Equal(new byte[] { 1, 2, 3 }, Assert.IsType<byte[]>(received.Args[0]));
        Assert.Equal("tail", received.Args[1]);

        var frames = MessagePackets(fixture);
        Assert.Equal(2, frames.Length);
        Assert.False(frames[0].IsBinary);
        Assert.Equal("61-9[{\"_placeholder\":true,\"num\":0},\"ok\"]", frames[0].Data);
        Assert.True(frames[1].IsBinary);
        Assert.Equal(new byte[] { 7, 8 }, frames[1].BinaryData);
    }

    [Fact]
    public async Task AckResponder_EmptyAck_SendsValidAckOnce_AndIgnoresDuplicateCalls()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var ackCalls = 0;
        socket.On("ev", async context =>
        {
            ackCalls++;
            await context.Ack!(Array.Empty<object?>());
            await context.Ack!(new object?[] { "second" });
        });

        await fixture.Connection.ReceivePacketAsync(Message("212[\"ev\"]"));

        Assert.Equal(1, ackCalls);
        var ackFrame = Assert.Single(MessagePackets(fixture));
        Assert.Equal("312[]", ackFrame.Data);
        var decoded = SocketIoParser.Decode(ackFrame.Data);
        Assert.Equal(SocketIoPacketType.Ack, decoded.Type);
        Assert.Equal(12, decoded.Id);
        Assert.Equal("[]", decoded.Data);
    }

    [Fact]
    public async Task Dispatch_UnknownEvent_AndHandlerWithoutAck_AreIgnoredWithoutAutoAck()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var noAckCalls = 0;
        socket.On("no-ack", _ =>
        {
            noAckCalls++;
            return Task.CompletedTask;
        });

        await fixture.Connection.ReceivePacketAsync(Message("25[\"unknown\",1]"));
        await fixture.Connection.ReceivePacketAsync(Message("27[\"no-ack\"]"));

        Assert.Equal(1, noAckCalls);
        Assert.Empty(MessagePackets(fixture));
        Assert.False(fixture.Connection.IsClosed);
        Assert.False(fixture.Client!.IsClosed);
    }

    [Fact]
    public async Task Dispatch_HandlerExceptions_DoNotCrashOrAutoAck_AndConnectionRemainsUsable()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var secondListenerCalls = 0;
        var afterCalls = 0;

        socket.On("sync-throw", _ => throw new InvalidOperationException("sync boom"));
        socket.On("sync-throw", _ =>
        {
            secondListenerCalls++;
            return Task.CompletedTask;
        });
        socket.On("async-throw", async _ =>
        {
            await Task.Yield();
            throw new InvalidOperationException("async boom");
        });
        socket.On("after", _ =>
        {
            afterCalls++;
            return Task.CompletedTask;
        });

        await fixture.Connection.ReceivePacketAsync(Message("21[\"sync-throw\"]"));
        await fixture.Connection.ReceivePacketAsync(Message("22[\"async-throw\"]"));
        await fixture.Connection.ReceivePacketAsync(Message("2[\"after\"]"));

        Assert.Equal(1, secondListenerCalls);
        Assert.Equal(1, afterCalls);
        Assert.Empty(MessagePackets(fixture));
        Assert.False(fixture.Connection.IsClosed);
        Assert.False(fixture.Client!.IsClosed);

        await socket.EmitAsync("still-alive", Array.Empty<object?>());
        Assert.Equal("2[\"still-alive\"]", Assert.Single(MessagePackets(fixture)).Data);
    }

    [Fact]
    public async Task Dispatch_OnAny_ReceivesEventNamePayloadAndAck_SharesOneShotResponder()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        SocketIoEventContext? named = null;
        SocketIoEventContext? any = null;
        var anyCalls = 0;

        socket.On("ev", context =>
        {
            named = context;
            return Task.CompletedTask;
        });
        socket.OnAny(context =>
        {
            anyCalls++;
            any = context;
            return Task.CompletedTask;
        });

        await fixture.Connection.ReceivePacketAsync(Message("24[\"ev\",1,\"two\"]"));

        Assert.NotNull(named);
        Assert.NotNull(any);
        Assert.Equal("ev", named!.EventName);
        Assert.Equal(new object?[] { 1L, "two" }, named.Args);
        Assert.NotNull(named.Ack);
        Assert.Equal("ev", any!.EventName);
        Assert.Equal(new object?[] { 1L, "two" }, any.Args);
        Assert.NotNull(any.Ack);
        Assert.Same(named.Ack, any.Ack);

        await named.Ack!(new object?[] { "from-named" });
        await any.Ack!(new object?[] { "from-any" });
        Assert.Equal("34[\"from-named\"]", Assert.Single(MessagePackets(fixture)).Data);

        fixture.Transport.Sent.Clear();
        await fixture.Connection.ReceivePacketAsync(Message("2[\"plain\",9]"));
        Assert.Equal("plain", any!.EventName);
        Assert.Equal(new object?[] { 9L }, any.Args);
        Assert.Null(any.Ack);
        Assert.Equal(2, anyCalls);

        await fixture.Connection.ReceivePacketAsync(Message("2[\"mystery\",\"x\"]"));
        Assert.Equal("mystery", any!.EventName);
        Assert.Equal(new object?[] { "x" }, any.Args);
        Assert.Equal(3, anyCalls);
        Assert.Empty(MessagePackets(fixture));
    }

    [Fact]
    public async Task Outbound_EmitAsync_JsonAndBinaryFrames_AreOrderedAndEncoded()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        await socket.EmitAsync(
            "json-event",
            new object?[] { 1, "two", new JsonObject { ["a"] = true } });
        Assert.Equal(
            "2[\"json-event\",1,\"two\",{\"a\":true}]",
            Assert.Single(MessagePackets(fixture)).Data);

        fixture.Transport.Sent.Clear();
        await socket.EmitAsync(
            "bin-event",
            new object?[] { new byte[] { 1, 2 }, "x", new byte[] { 3 } });

        var frames = MessagePackets(fixture);
        Assert.Equal(3, frames.Length);
        Assert.Equal(
            "52-[\"bin-event\",{\"_placeholder\":true,\"num\":0},\"x\",{\"_placeholder\":true,\"num\":1}]",
            frames[0].Data);
        Assert.True(frames[1].IsBinary);
        Assert.Equal(new byte[] { 1, 2 }, frames[1].BinaryData);
        Assert.True(frames[2].IsBinary);
        Assert.Equal(new byte[] { 3 }, frames[2].BinaryData);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_Success_MultiArgs_ResolvesAndCleansTimer()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        Assert.Equal(1, fixture.Time.ActiveTimerCount); // Engine.IO ping only

        var task = socket.EmitWithAckAsync("ask", new object?[] { "question" }, 150);
        Assert.False(task.IsCompleted);
        Assert.Equal(1, PendingAckCount(socket));
        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        var request = Assert.Single(MessagePackets(fixture));
        var decoded = SocketIoParser.Decode(request.Data);
        Assert.Equal(SocketIoPacketType.Event, decoded.Type);
        Assert.Equal("ask", decoded.Payload!.AsArray()[0]!.GetValue<string>());
        Assert.NotNull(decoded.Id);

        await fixture.Connection.ReceivePacketAsync(
            Message($"3{decoded.Id}[\"A1\",\"A2\"]"));

        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.IsSuccess);
        Assert.False(result.TimedOut);
        Assert.Null(result.Error);
        Assert.Equal(new object?[] { "A1", "A2" }, result.Args);
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);

        // Late/duplicate ACK after resolution is ignored.
        await fixture.Connection.ReceivePacketAsync(Message($"3{decoded.Id}[\"late\"]"));
        Assert.Equal(0, PendingAckCount(socket));
        Assert.False(fixture.Client!.IsClosed);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_EmptyAck_IsSuccessfulWithEmptyArgs()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        var task = socket.EmitWithAckAsync("empty", Array.Empty<object?>(), 150);
        var request = Assert.Single(MessagePackets(fixture));
        var id = SocketIoParser.Decode(request.Data).Id!.Value;
        await fixture.Connection.ReceivePacketAsync(Message($"3{id}[]"));

        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.IsSuccess);
        Assert.False(result.TimedOut);
        Assert.Null(result.Error);
        Assert.Empty(result.Args);
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_BinaryAck_ReconstructsAttachments()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        var task = socket.EmitWithAckAsync("ask-binary", Array.Empty<object?>(), 150);
        var request = Assert.Single(MessagePackets(fixture));
        var id = SocketIoParser.Decode(request.Data).Id!.Value;

        await fixture.Connection.ReceivePacketAsync(
            Message($"61-{id}[{{\"_placeholder\":true,\"num\":0}},\"ok\"]"));
        await fixture.Connection.ReceivePacketAsync(
            new EngineIoPacket(EngineIoPacketType.Message, new byte[] { 9, 8 }));

        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.IsSuccess);
        Assert.Equal(new byte[] { 9, 8 }, Assert.IsType<byte[]>(result.Args[0]));
        Assert.Equal("ok", result.Args[1]);
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_Timeout_UsesFakeClock_CleansPendingEntry()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        var task = socket.EmitWithAckAsync("silent", Array.Empty<object?>(), 70);
        var request = Assert.Single(MessagePackets(fixture));
        var id = SocketIoParser.Decode(request.Data).Id!.Value;
        Assert.Equal(1, PendingAckCount(socket));
        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(69);
        Assert.False(task.IsCompleted);
        Assert.Equal(1, PendingAckCount(socket));
        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(1);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.TimedOut);
        Assert.False(result.IsSuccess);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Empty(result.Args);
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);

        // Late ACK after timeout is ignored and does not alter state or send frames.
        fixture.Transport.Sent.Clear();
        await fixture.Connection.ReceivePacketAsync(Message($"3{id}[\"late\"]"));
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Empty(MessagePackets(fixture));
        Assert.False(fixture.Client!.IsClosed);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_MultiplePending_MatchesIds_AndIgnoresDuplicateAck()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        var first = socket.EmitWithAckAsync("one", Array.Empty<object?>(), 150);
        var second = socket.EmitWithAckAsync("two", Array.Empty<object?>(), 150);
        var requests = MessagePackets(fixture);
        Assert.Equal(2, requests.Length);
        var firstId = SocketIoParser.Decode(requests[0].Data).Id!.Value;
        var secondId = SocketIoParser.Decode(requests[1].Data).Id!.Value;
        Assert.NotEqual(firstId, secondId);
        Assert.Equal(2, PendingAckCount(socket));
        Assert.Equal(3, fixture.Time.ActiveTimerCount);

        await fixture.Connection.ReceivePacketAsync(Message($"3{secondId}[\"two\"]"));
        var secondResult = await second.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new object?[] { "two" }, secondResult.Args);
        Assert.False(first.IsCompleted);
        Assert.Equal(1, PendingAckCount(socket));
        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        // Duplicate ACK for the already resolved id is ignored.
        await fixture.Connection.ReceivePacketAsync(Message($"3{secondId}[\"duplicate\"]"));
        Assert.False(first.IsCompleted);
        Assert.Equal(1, PendingAckCount(socket));

        await fixture.Connection.ReceivePacketAsync(Message($"3{firstId}[\"one\"]"));
        var firstResult = await first.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new object?[] { "one" }, firstResult.Args);
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_NestedAckPayload_PreservesConsumerShapes()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        var task = socket.EmitWithAckAsync("ask", Array.Empty<object?>(), 150);
        var request = Assert.Single(MessagePackets(fixture));
        var id = SocketIoParser.Decode(request.Data).Id!.Value;

        await fixture.Connection.ReceivePacketAsync(
            Message($"3{id}[{{\"errno\":0,\"message\":\"ok\"}},false,null]"));

        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.IsSuccess);
        Assert.Equal(3, result.Args.Count);
        var response = Assert.IsType<Dictionary<string, object?>>(result.Args[0]);
        Assert.Equal(0L, response["errno"]);
        Assert.Equal("ok", response["message"]);
        Assert.Equal(false, result.Args[1]);
        Assert.Null(result.Args[2]);
    }

    [Fact]
    public async Task Outbound_EmitWithAckAsync_Disconnect_CleansPendingAndAckAfterDisconnectSendsNothing()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        SocketIoEventContext? inbound = null;
        socket.On("hold", context =>
        {
            inbound = context;
            return Task.CompletedTask;
        });
        await fixture.Connection.ReceivePacketAsync(Message("25[\"hold\",\"x\"]"));
        Assert.NotNull(inbound);
        fixture.Transport.Sent.Clear();

        var pending = socket.EmitWithAckAsync("silent", Array.Empty<object?>(), 150);
        Assert.Equal(1, PendingAckCount(socket));
        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        await socket.DisconnectAsync(false);
        var result = await pending.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(result.IsSuccess);
        Assert.NotNull(result.Error);
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
        Assert.False(socket.Connected);

        fixture.Transport.Sent.Clear();
        await inbound!.Ack!(new object?[] { "late" });
        await socket.EmitAsync("after-disconnect", Array.Empty<object?>());
        await socket.EmitWithAckAsync("after-disconnect-ack", Array.Empty<object?>(), 50);
        Assert.Empty(MessagePackets(fixture));
        Assert.Equal(0, PendingAckCount(socket));
        Assert.Equal(1, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Namespace_SocketDispatchAndOutboundAck_UseNamespaceOnWire()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var sdtus = fixture.Server.Of("/sdtus");
        var socket = await fixture.ConnectSocketAsync("/sdtus");
        Assert.Same(sdtus, fixture.Server.Of("/sdtus"));
        SocketIoEventContext? received = null;
        socket.On("ping", context =>
        {
            received = context;
            return context.Ack!(new object?[] { "pong" });
        });

        await fixture.Connection.ReceivePacketAsync(
            Message("2/sdtus,7[\"ping\",1]"));
        Assert.Equal("ping", received!.EventName);
        Assert.Equal("3/sdtus,7[\"pong\"]", Assert.Single(MessagePackets(fixture)).Data);

        fixture.Transport.Sent.Clear();
        await socket.EmitAsync("out", new object?[] { 2 });
        Assert.Equal("2/sdtus,[\"out\",2]", Assert.Single(MessagePackets(fixture)).Data);

        fixture.Transport.Sent.Clear();
        var task = socket.EmitWithAckAsync("ask-ns", Array.Empty<object?>(), 150);
        var request = Assert.Single(MessagePackets(fixture));
        var decoded = SocketIoParser.Decode(request.Data);
        Assert.Equal("/sdtus", decoded.Namespace);
        Assert.Equal(0, decoded.Id!.Value);
        await fixture.Connection.ReceivePacketAsync(
            Message($"3/sdtus,{decoded.Id}[\"ok\"]"));
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new object?[] { "ok" }, result.Args);
    }

    [Fact]
    public async Task Emit_ReservedEventNames_ThrowExactMessage_WithoutSendingFrames()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        foreach (var eventName in new[]
                 {
                     "connect", "connect_error", "disconnect", "disconnecting",
                     "newListener", "removeListener",
                 })
        {
            var emitError = await Assert.ThrowsAsync<ArgumentException>(
                () => socket.EmitAsync(eventName, Array.Empty<object?>()));
            Assert.Equal($"\"{eventName}\" is a reserved event name", emitError.Message);

            var ackError = await Assert.ThrowsAsync<ArgumentException>(
                () => socket.EmitWithAckAsync(eventName, Array.Empty<object?>(), 100));
            Assert.Equal($"\"{eventName}\" is a reserved event name", ackError.Message);
        }

        Assert.Empty(MessagePackets(fixture));
    }

    [Fact]
    public async Task Dispatch_ReservedEventPacket_IsRejectedAsParseError_WithoutHandlerInvocation()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var called = false;
        socket.On("connect", _ =>
        {
            called = true;
            return Task.CompletedTask;
        });

        await fixture.Connection.ReceivePacketAsync(Message("2[\"connect\",1]"));
        await fixture.Client!.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(called);
        Assert.True(fixture.Client.IsClosed);
        Assert.Equal("parse error", fixture.Client.CloseReason);
        Assert.Empty(MessagePackets(fixture));
    }

    [Fact]
    public async Task LegacySession_AckPacket_ResolvesAllArgsAndEmptyAck()
    {
        var session = new SocketIoConnectionSession(null!);
        var registryField = typeof(SocketIoConnectionSession).GetField(
            "_outboundAckRegistry",
            BindingFlags.Instance | BindingFlags.NonPublic);
        var registry = Assert.IsType<AckRegistry>(registryField!.GetValue(session));

        object[]? receivedArgs = null;
        registry.Register(3, args =>
        {
            receivedArgs = args;
            return Task.CompletedTask;
        });
        await session.HandlePacketAsync(SocketIoParser.Decode("33[\"A1\",\"A2\"]"));
        Assert.Equal(0, session.PendingAckCount);
        Assert.Equal(new object[] { "A1", "A2" }, receivedArgs);

        object[]? emptyArgs = null;
        registry.Register(4, args =>
        {
            emptyArgs = args;
            return Task.CompletedTask;
        });
        await session.HandlePacketAsync(SocketIoParser.Decode("34[]"));
        Assert.Equal(0, session.PendingAckCount);
        Assert.NotNull(emptyArgs);
        Assert.Empty(emptyArgs!);
    }

    [Fact]
    public async Task LegacySession_EventAckResponder_EmptyAckOnce_AndUsesPacketNamespace()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var session = new SocketIoConnectionSession(fixture.Connection);
        var handlerCalls = 0;
        session.On("ev", async (args, ack) =>
        {
            handlerCalls++;
            await ack!(Array.Empty<object>());
            await ack!(new object[] { "duplicate" });
        });

        await session.HandlePacketAsync(SocketIoParser.Decode("2/custom,9[\"ev\"]"));

        Assert.Equal(1, handlerCalls);
        var frame = Assert.Single(MessagePackets(fixture));
        Assert.Equal("3/custom,9[]", frame.Data);
    }

    private static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    private static EngineIoPacket[] MessagePackets(TestFixture fixture) =>
        fixture.Transport.Sent
            .Where(packet => packet.Type == EngineIoPacketType.Message)
            .ToArray();

    private static int PendingAckCount(SocketIoSocket socket)
    {
        var field = typeof(SocketIoSocket).GetField(
            "_pendingAcks",
            BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        var value = field!.GetValue(socket);
        Assert.NotNull(value);
        return ((IDictionary)value!).Count;
    }

    private sealed class TestFixture : IAsyncDisposable
    {
        private TestFixture(
            ManualTimeProvider time,
            RecordingConnectionTransport transport,
            EngineIoConnection connection,
            SocketIoServerOptions options,
            SocketIoServer server)
        {
            Time = time;
            Transport = transport;
            Connection = connection;
            Options = options;
            Server = server;
        }

        public ManualTimeProvider Time { get; }

        public RecordingConnectionTransport Transport { get; }

        public EngineIoConnection Connection { get; }

        public SocketIoServerOptions Options { get; }

        public SocketIoServer Server { get; }

        public SocketIoClient? Client { get; private set; }

        public static async Task<TestFixture> CreateAsync(int connectTimeout = 70)
        {
            var time = new ManualTimeProvider();
            var transport = new RecordingConnectionTransport("websocket");
            var options = new SocketIoServerOptions
            {
                TimeProvider = time,
                ConnectTimeout = connectTimeout,
            };
            var server = new SocketIoServer(options);
            var connection = new EngineIoConnection(
                "engine-sid-events-001",
                transport,
                options,
                "127.0.0.1");
            transport.Connection = connection;
            await connection.OpenAsync();
            return new TestFixture(time, transport, connection, options, server);
        }

        public async Task<SocketIoSocket> ConnectSocketAsync(string @namespace = "/")
        {
            Client = new SocketIoClient(Connection, Options, Server);
            var connectPacket = string.Equals(@namespace, "/", StringComparison.Ordinal)
                ? "0{}"
                : $"0{@namespace},{{}}";
            await Connection.ReceivePacketAsync(Message(connectPacket));
            var socket = Client.GetSocket(@namespace);
            Assert.NotNull(socket);
            Transport.Sent.Clear();
            return socket!;
        }

        public async ValueTask DisposeAsync()
        {
            if (Client is not null)
            {
                await Client.DisposeAsync();
            }

            await Connection.DisposeAsync();
        }
    }
}
