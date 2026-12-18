using System.Text;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EdgeCases;

/// <summary>
/// Socket.IO protocol/event/lifecycle edge cases (IS-2 / GAP-3) and malformed Engine.IO
/// parse-error mapping (IS-1 / GAP-2). Coverage mapping:
/// malformed packets, binary attachment order/limits, reserved/unknown events, handler exceptions,
/// listeners/onAny ack argument, middleware next(null)/error/async rejection.
/// </summary>
[Trait("Category", "EdgeCases")]
[Trait("IS", "IS-2")]
[Trait("GAP", "GAP-3")]
public sealed class ProtocolEdgeTests
{
    [Fact]
    public async Task EdgeCases_MalformedSocketIoPacket_ClosesWithParseErrorAndReasons_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var reasons = new List<string>();
        fixture.Server.Sockets.OnConnection(socket =>
        {
            socket.On("disconnect", context =>
            {
                reasons.Add((string)context.Args[0]!);
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{}"));
        Assert.Single(fixture.Server.Sockets.Sockets);

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"unterminated\""));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal("parse error", Assert.Single(reasons));
        Assert.True(client.IsClosed);
        Assert.Equal("parse error", client.CloseReason);
        Assert.Equal(EngineIoConnectionState.Closed, fixture.Connection.State);
        Assert.Equal("parse error", fixture.Connection.CloseReason);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Empty(fixture.Server.Sockets.Adapter.Rooms);
        Assert.Empty(fixture.Server.Sockets.Adapter.Sids);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task EdgeCases_MalformedEngineIoPacket_WebSocketAndPolling_CloseWithParseError_IS1_GAP2()
    {
        var wsTime = new ManualTimeProvider();
        var wsOptions = new SocketIoServerOptions { TimeProvider = wsTime };
        var fake = new EdgeFakeWebSocket();
        var wsConnection = new EngineIoConnection("edge-malformed-ws", fake, wsOptions, "127.0.0.1");
        var wsClosed = new List<(string Reason, string? Description)>();
        wsConnection.Closed += (reason, description) => wsClosed.Add((reason, description));
        await wsConnection.OpenAsync();
        fake.Enqueue(EngineIoWebSocketMessage.FromText("X"));

        await wsConnection.ReceiveLoopAsync();

        Assert.Equal(EngineIoConnectionState.Closed, wsConnection.State);
        Assert.Equal(new[] { ("parse error", (string?)null) }, wsClosed);
        Assert.Equal(new (int, string?)[] { (1000, "Closing") }, fake.CloseCalls);
        Assert.Equal(0, wsTime.ActiveTimerCount);
        await wsConnection.DisposeAsync();

        var pollingTime = new ManualTimeProvider();
        var pollingOptions = new SocketIoServerOptions { TimeProvider = pollingTime };
        var polling = new PollingTransport(pollingOptions);
        const string sid = "edge-malformed-polling";
        var pollingConnection = new EngineIoConnection(sid, polling, pollingOptions);
        polling.Connection = pollingConnection;
        var pollingClosed = new List<(string Reason, string? Description)>();
        pollingConnection.Closed += (reason, description) => pollingClosed.Add((reason, description));
        try
        {
            await pollingConnection.OpenAsync();
            var response = await polling.HandleRequestAsync(
                EdgeTestHelpers.PollingPost(sid, body: "9not-a-packet"));

            Assert.NotNull(response);
            Assert.Equal(400, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Equal(new[] { ("parse error", (string?)null) }, pollingClosed);
            Assert.True(polling.IsClosed);
            Assert.Equal("parse error", pollingConnection.CloseReason);
            Assert.Equal(0, pollingTime.ActiveTimerCount);
        }
        finally
        {
            await pollingConnection.DisposeAsync();
        }
    }

    [Fact]
    public void EdgeCases_BinaryAttachments_WithAndWithoutAckId_OrderPreservedMultiple_IS2_GAP3()
    {
        var a = new byte[] { 1, 2 };
        var b = new byte[] { 3 };
        var c = new byte[] { 4, 5, 6 };
        object?[] args =
        {
            a,
            new Dictionary<string, object?> { ["x"] = b },
            c,
        };
        var expectedPayload = new object?[]
        {
            "evt",
            a,
            new Dictionary<string, object?> { ["x"] = b },
            c,
        };

        var withoutId = BinaryEncoder.EncodeEvent("evt", args);
        Assert.Equal(
            "53-[\"evt\",{\"_placeholder\":true,\"num\":0},{\"x\":{\"_placeholder\":true,\"num\":1}},{\"_placeholder\":true,\"num\":2}]",
            withoutId.Header);
        Assert.Null(withoutId.Packet.Id);
        Assert.Equal(3, withoutId.Attachments.Count);
        Assert.Equal(a, withoutId.Attachments[0]);
        Assert.Equal(b, withoutId.Attachments[1]);
        Assert.Equal(c, withoutId.Attachments[2]);

        var reconstructedWithoutId = BinaryReconstructor.Reconstruct(
            withoutId.Header,
            withoutId.Attachments);
        Assert.Equal(SocketIoPacketType.Event, reconstructedWithoutId.Type);
        Assert.Null(reconstructedWithoutId.Id);
        Assert.Equal(3, reconstructedWithoutId.Attachments);
        Assert.True(ProtocolValue.DeepEquals(expectedPayload, reconstructedWithoutId.Payload));

        var withId = BinaryEncoder.EncodeEvent("evt", args, "/custom", 42);
        Assert.Equal(
            "53-/custom,42[\"evt\",{\"_placeholder\":true,\"num\":0},{\"x\":{\"_placeholder\":true,\"num\":1}},{\"_placeholder\":true,\"num\":2}]",
            withId.Header);
        Assert.Equal(42, withId.Packet.Id);
        Assert.Equal("/custom", withId.Packet.Namespace);

        var parsedHeader = SocketIoParser.Decode(withId.Header);
        Assert.Equal(SocketIoPacketType.BinaryEvent, parsedHeader.Type);
        Assert.Equal(3, parsedHeader.Attachments);
        Assert.Equal("/custom", parsedHeader.Namespace);
        Assert.Equal(42, parsedHeader.Id);

        var reconstructedWithId = BinaryReconstructor.Reconstruct(
            withId.Header,
            withId.Attachments);
        Assert.Equal(SocketIoPacketType.Event, reconstructedWithId.Type);
        Assert.Equal(42, reconstructedWithId.Id);
        Assert.Equal("/custom", reconstructedWithId.Namespace);
        Assert.True(ProtocolValue.DeepEquals(expectedPayload, reconstructedWithId.Payload));
    }

    [Fact]
    public void EdgeCases_BinaryAttachments_DefaultLimitTenAcceptedElevenRejected_IS2_GAP3()
    {
        var ten = Enumerable.Range(0, 10)
            .Select(index => (object?)new byte[] { (byte)index })
            .ToArray();
        var encodedTen = BinaryEncoder.EncodeEvent("many", ten);
        Assert.StartsWith("510-", encodedTen.Header, StringComparison.Ordinal);
        Assert.Equal(10, encodedTen.Attachments.Count);
        Assert.Equal(10, SocketIoParser.Decode(encodedTen.Header).Attachments);

        var reconstructor = new BinaryReconstructor();
        Assert.Null(reconstructor.AddText(encodedTen.Header));
        for (var index = 0; index < 9; index++)
        {
            Assert.Null(reconstructor.AddBinary(encodedTen.Attachments[index]));
        }

        var reconstructed = reconstructor.AddBinary(encodedTen.Attachments[9]);
        Assert.NotNull(reconstructed);
        Assert.Equal(10, reconstructed!.Attachments);
        Assert.False(reconstructor.IsReconstructing);

        var eleven = Enumerable.Range(0, 11)
            .Select(index => (object?)new byte[] { (byte)index })
            .ToArray();
        var encodeError = Assert.Throws<SocketIoParseException>(
            () => BinaryEncoder.EncodeEvent("many", eleven));
        Assert.Contains("Too many binary attachments", encodeError.Message, StringComparison.Ordinal);

        var decodeError = Assert.Throws<SocketIoParseException>(
            () => SocketIoParser.Decode("511-[\"many\",{\"_placeholder\":true,\"num\":10}]"));
        Assert.Contains("Too many binary attachments", decodeError.Message, StringComparison.Ordinal);

        var customLimit = new BinaryReconstructor(2);
        var customError = Assert.Throws<SocketIoParseException>(
            () => customLimit.AddText(
                "53-[\"evt\",{\"_placeholder\":true,\"num\":0},{\"_placeholder\":true,\"num\":1},{\"_placeholder\":true,\"num\":2}]"));
        Assert.Contains("Too many binary attachments", customError.Message, StringComparison.Ordinal);
        Assert.Throws<ArgumentOutOfRangeException>(() => new BinaryReconstructor(0));
    }

    [Fact]
    public async Task EdgeCases_ReservedEventRejection_OutboundAndInbound_IS2_GAP3()
    {
        await using (var fixture = await EdgeFixture.CreateAsync())
        {
            var socket = await fixture.ConnectSocketAsync();
            foreach (var eventName in new[]
                     {
                         "connect", "connect_error", "disconnect", "disconnecting",
                         "newListener", "removeListener",
                     })
            {
                var socketError = await Assert.ThrowsAsync<ArgumentException>(
                    () => socket.EmitAsync(eventName, Array.Empty<object?>()));
                Assert.Equal($"\"{eventName}\" is a reserved event name", socketError.Message);

                var ackError = await Assert.ThrowsAsync<ArgumentException>(
                    () => socket.EmitWithAckAsync(eventName, Array.Empty<object?>(), 100));
                Assert.Equal($"\"{eventName}\" is a reserved event name", ackError.Message);

                var broadcastError = await Assert.ThrowsAsync<ArgumentException>(
                    () => fixture.Server.To("room").EmitAsync(eventName, Array.Empty<object?>()));
                Assert.Equal($"\"{eventName}\" is a reserved event name", broadcastError.Message);
            }

            Assert.Empty(fixture.MessagePackets());
            Assert.False(fixture.Client!.IsClosed);
        }

        await using (var fixture = await EdgeFixture.CreateAsync())
        {
            var listenerCalled = false;
            fixture.Server.Sockets.OnConnection(socket =>
            {
                socket.On("connect", _ =>
                {
                    listenerCalled = true;
                    return Task.CompletedTask;
                });
                return Task.CompletedTask;
            });
            var client = await fixture.ConnectClientAsync();
            await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{}"));
            Assert.Single(fixture.Server.Sockets.Sockets);

            await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"connect\",1]"));
            await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.False(listenerCalled);
            Assert.Equal("parse error", client.CloseReason);
            Assert.Equal("parse error", fixture.Connection.CloseReason);
            Assert.Empty(fixture.Server.Sockets.Sockets);
            Assert.Equal(0, fixture.Time.ActiveTimerCount);
        }
    }

    [Fact]
    public async Task EdgeCases_UnknownEvents_IgnoredWithoutAckOrClose_AndOnAnyObserves_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"unknown\",1]"));
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("25[\"unknown-ack\"]"));

        Assert.Empty(fixture.MessagePackets());
        Assert.False(fixture.Client!.IsClosed);
        Assert.False(fixture.Connection.IsClosed);
        Assert.Equal(1, fixture.Time.ActiveTimerCount);

        SocketIoEventContext? anyContext = null;
        socket.OnAny(context =>
        {
            anyContext = context;
            return Task.CompletedTask;
        });
        await fixture.Connection.ReceivePacketAsync(
            EdgeFixture.Message("27[\"mystery\",{\"k\":1}]"));

        Assert.NotNull(anyContext);
        Assert.Equal("mystery", anyContext!.EventName);
        var payload = Assert.IsType<Dictionary<string, object?>>(Assert.Single(anyContext.Args));
        Assert.Equal(1L, payload["k"]);
        Assert.NotNull(anyContext.Ack);
        await anyContext.Ack!(new object?[] { "seen" });

        var ack = Assert.Single(fixture.MessagePackets());
        Assert.Equal("37[\"seen\"]", ack.Data);
        Assert.False(fixture.Client!.IsClosed);
    }

    [Fact]
    public async Task EdgeCases_HandlerExceptions_SyncAsyncAndAny_IsolatedWithoutAutoAck_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var secondListenerCalls = 0;
        var afterCalls = 0;

        socket.On("boom-sync", _ => throw new InvalidOperationException("sync boom"));
        socket.On("boom-sync", _ =>
        {
            secondListenerCalls++;
            return Task.CompletedTask;
        });
        socket.On("boom-async", async _ =>
        {
            await Task.Yield();
            throw new InvalidOperationException("async boom");
        });
        socket.OnAny(async _ =>
        {
            await Task.Yield();
            throw new InvalidOperationException("any boom");
        });
        socket.On("after", _ =>
        {
            afterCalls++;
            return Task.CompletedTask;
        });

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("21[\"boom-sync\"]"));
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("22[\"boom-async\"]"));
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"after\"]"));

        Assert.Equal(1, secondListenerCalls);
        Assert.Equal(1, afterCalls);
        Assert.Empty(fixture.MessagePackets());
        Assert.False(fixture.Client!.IsClosed);
        Assert.False(fixture.Connection.IsClosed);

        await socket.EmitAsync("still-alive", Array.Empty<object?>());
        Assert.Equal("2[\"still-alive\"]", Assert.Single(fixture.MessagePackets()).Data);
    }

    [Fact]
    public async Task EdgeCases_ListenersRemoveAllAndOnAnyAckArgument_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        SocketIoEventHandler first = _ => Task.CompletedTask;
        SocketIoEventHandler second = _ => Task.CompletedTask;

        socket.On("ev", first);
        socket.On("ev", second);
        Assert.Equal(2, socket.ListenerCount("ev"));
        Assert.Equal(new[] { first, second }, socket.Listeners("ev"));

        socket.Off("ev", first);
        Assert.Equal(1, socket.ListenerCount("ev"));
        Assert.Equal(new[] { second }, socket.Listeners("ev"));
        socket.RemoveAllListeners("ev");
        Assert.Equal(0, socket.ListenerCount("ev"));
        Assert.Empty(socket.Listeners("ev"));

        var onceCalls = 0;
        socket.Once("once", _ =>
        {
            onceCalls++;
            return Task.CompletedTask;
        });
        Assert.Equal(1, socket.ListenerCount("once"));
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"once\"]"));
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"once\"]"));
        Assert.Equal(1, onceCalls);
        Assert.Equal(0, socket.ListenerCount("once"));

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

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("24[\"ev\",1,\"two\"]"));

        Assert.NotNull(named);
        Assert.NotNull(any);
        Assert.Equal("ev", named!.EventName);
        Assert.Equal(new object?[] { 1L, "two" }, named.Args);
        Assert.NotNull(named.Ack);
        Assert.Equal("ev", any!.EventName);
        Assert.Equal(new object?[] { 1L, "two" }, any.Args);
        Assert.NotNull(any.Ack);
        Assert.Same(named.Ack, any.Ack);

        await named.Ack!(new object?[] { "ok" });
        await any.Ack!(new object?[] { "duplicate" });
        Assert.Equal("34[\"ok\"]", Assert.Single(fixture.MessagePackets()).Data);

        // Node parity: removeAllListeners() leaves the separate onAny list intact.
        socket.RemoveAllListeners();
        Assert.Equal(0, socket.ListenerCount("ev"));
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"late\",9]"));
        Assert.Equal("late", any!.EventName);
        Assert.Equal(new object?[] { 9L }, any.Args);
        Assert.Null(any.Ack);
        Assert.Equal(2, anyCalls);
    }

    [Fact]
    public async Task EdgeCases_Middleware_NullNextAndErrorsAndAsyncRejection_ConnectErrorWire_IS2_GAP3()
    {
        async Task RunCaseAsync(
            SocketIoMiddleware middleware,
            string? expectedWire,
            bool expectConnected)
        {
            await using var fixture = await EdgeFixture.CreateAsync();
            var secondMiddlewareCalled = false;
            var connectionCalled = false;
            fixture.Server.Use(middleware);
            fixture.Server.Use((socket, next) =>
            {
                secondMiddlewareCalled = true;
                return next();
            });
            fixture.Server.Sockets.OnConnection(socket =>
            {
                connectionCalled = true;
                return Task.CompletedTask;
            });

            var client = await fixture.ConnectClientAsync();
            await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{\"token\":\"x\"}"));

            Assert.Equal(expectConnected, connectionCalled);
            Assert.Equal(expectConnected, secondMiddlewareCalled);
            Assert.Equal(expectConnected ? 1 : 0, fixture.Server.Sockets.Sockets.Count);
            Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);

            if (expectConnected)
            {
                var ack = Assert.Single(
                    fixture.MessagePackets(),
                    packet => packet.Encode().StartsWith("40", StringComparison.Ordinal));
                Assert.StartsWith($"40{{\"sid\":\"{Assert.Single(fixture.Server.Sockets.Sockets).Key}\"}}", ack.Encode(), StringComparison.Ordinal);
                Assert.False(client.IsClosed);
            }
            else
            {
                Assert.Equal(expectedWire, Assert.Single(fixture.MessagePackets()).Encode());
                Assert.False(client.IsClosed);
            }
        }

        await RunCaseAsync((socket, next) => next(), null, expectConnected: true);
        await RunCaseAsync((socket, next) => next(null), null, expectConnected: true);
        await RunCaseAsync(
            (socket, next) => next(new SocketIoMiddlewareException(
                "denied",
                new JsonObject { ["code"] = 7 })),
            "44{\"message\":\"denied\",\"data\":{\"code\":7}}",
            expectConnected: false);
        await RunCaseAsync(
            async (socket, next) =>
            {
                await Task.Yield();
                throw new InvalidOperationException("async boom");
            },
            "44{\"message\":\"async boom\"}",
            expectConnected: false);
        await RunCaseAsync(
            async (socket, next) =>
            {
                await Task.Yield();
                await next(new SocketIoMiddlewareException("plain"));
            },
            "44{\"message\":\"plain\"}",
            expectConnected: false);
        await RunCaseAsync(
            (socket, next) => Task.FromException(new InvalidOperationException("faulted task")),
            "44{\"message\":\"faulted task\"}",
            expectConnected: false);
    }
}
