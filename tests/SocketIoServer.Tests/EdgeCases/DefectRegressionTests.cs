using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EdgeCases;

/// <summary>
/// Explicit regressions for the current-snapshot defect list (IS-7; GAP-2/GAP-3):
/// binary header order/reconstruction, empty ack, heartbeat any-packet refresh, close frame,
/// disconnect reasons, and max-byte boundary (covered by Regression_MaxByteBoundary_* tests in
/// PayloadAndConnEdgeTests).
/// </summary>
[Trait("Category", "EdgeCases")]
public sealed class DefectRegressionTests
{
    [Fact]
    [Trait("IS", "IS-2")]
    [Trait("GAP", "GAP-3")]
    public async Task Regression_BinaryOrderAndReconstruction_OutboundFramesAndAckIds_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var a = new byte[] { 1, 2 };
        var b = new byte[] { 3 };
        var c = new byte[] { 4, 5, 6 };
        var expected = new object?[]
        {
            "bin",
            a,
            new Dictionary<string, object?> { ["x"] = b },
            c,
        };

        await socket.EmitAsync(
            "bin",
            new object?[]
            {
                a,
                new Dictionary<string, object?> { ["x"] = b },
                c,
            });

        var frames = fixture.MessagePackets();
        Assert.Equal(4, frames.Length);
        Assert.False(frames[0].IsBinary);
        Assert.Equal(
            "53-[\"bin\",{\"_placeholder\":true,\"num\":0},{\"x\":{\"_placeholder\":true,\"num\":1}},{\"_placeholder\":true,\"num\":2}]",
            frames[0].Data);
        Assert.True(frames[1].IsBinary);
        Assert.Equal(a, frames[1].BinaryData);
        Assert.True(frames[2].IsBinary);
        Assert.Equal(b, frames[2].BinaryData);
        Assert.True(frames[3].IsBinary);
        Assert.Equal(c, frames[3].BinaryData);

        var reconstructor = new BinaryReconstructor();
        SocketIoDecodedPacket? decoded = null;
        foreach (var frame in frames)
        {
            decoded = reconstructor.Add(frame);
        }

        Assert.NotNull(decoded);
        Assert.Equal(SocketIoPacketType.Event, decoded!.Type);
        Assert.Null(decoded.Id);
        Assert.Equal(3, decoded.Attachments);
        Assert.True(ProtocolValue.DeepEquals(expected, decoded.Payload));

        // With an ack id the header order is type + attachment count + '-' + ack id + JSON.
        fixture.Transport.Sent.Clear();
        var ackTask = socket.EmitWithAckAsync("bin-ack", new object?[] { a, b }, 1_000);
        var ackFrames = fixture.MessagePackets();
        Assert.Equal(3, ackFrames.Length);
        Assert.False(ackFrames[0].IsBinary);
        var header = SocketIoParser.Decode(ackFrames[0].Data);
        Assert.Equal(SocketIoPacketType.BinaryEvent, header.Type);
        Assert.Equal(2, header.Attachments);
        Assert.NotNull(header.Id);
        Assert.StartsWith(
            $"52-{header.Id!.Value}[\"bin-ack\"",
            ackFrames[0].Data,
            StringComparison.Ordinal);
        Assert.True(ackFrames[1].IsBinary);
        Assert.Equal(a, ackFrames[1].BinaryData);
        Assert.True(ackFrames[2].IsBinary);
        Assert.Equal(b, ackFrames[2].BinaryData);

        var ackReconstructor = new BinaryReconstructor();
        SocketIoDecodedPacket? ackDecoded = null;
        foreach (var frame in ackFrames)
        {
            ackDecoded = ackReconstructor.Add(frame);
        }

        Assert.NotNull(ackDecoded);
        Assert.Equal(header.Id, ackDecoded!.Id);
        Assert.Equal(2, ackDecoded.Attachments);
        Assert.True(ProtocolValue.DeepEquals(
            new object?[] { "bin-ack", a, b },
            ackDecoded.Payload));

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message($"3{header.Id}[]"));
        var ackResult = await ackTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(ackResult.IsSuccess);
        Assert.Empty(ackResult.Args);
    }

    [Fact]
    [Trait("IS", "IS-2")]
    [Trait("GAP", "GAP-3")]
    public async Task Regression_EmptyAck_3IdEmptyArray_ResolvesPendingOutboundAck_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var baselineTimers = fixture.Time.ActiveTimerCount;

        var ackTask = socket.EmitWithAckAsync("empty-ack", new object?[] { "x" }, 1_000);
        var ackId = EdgeTestHelpers.DecodeAckId(Assert.Single(fixture.MessagePackets()));
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(socket));
        Assert.Equal(baselineTimers + 1, fixture.Time.ActiveTimerCount);

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message($"3{ackId}[]"));

        var result = await ackTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.IsSuccess);
        Assert.False(result.TimedOut);
        Assert.Null(result.Error);
        Assert.Empty(result.Args);
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(socket));
        Assert.Equal(baselineTimers, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    [Trait("IS", "IS-1")]
    [Trait("GAP", "GAP-2")]
    public async Task Regression_Heartbeat_AnyPacketRefreshOnceAndTimeoutBoundary_IS1_GAP2()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            PingInterval = 25_000,
            PingTimeout = 20_000,
        };
        var connection = new EngineIoConnection("edge-heartbeat-refresh", transport, options, "127.0.0.1");
        transport.Connection = connection;
        var closed = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closed.Add((reason, description));

        await connection.OpenAsync();
        time.AdvanceMilliseconds(25_000);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);

        time.AdvanceMilliseconds(5_000);
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "refresh-1"));
        Assert.True(connection.HasRefreshedPingTimeout);
        var refreshedDue = time.NextDue;
        Assert.NotNull(refreshedDue);
        Assert.Equal(50_000, (refreshedDue!.Value - time.Start).TotalMilliseconds);

        // A second non-pong packet in the same cycle must not extend the deadline again.
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "refresh-2"));
        Assert.Equal(refreshedDue, time.NextDue);

        time.AdvanceMilliseconds(19_999);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Empty(closed);

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal(new[] { ("ping timeout", (string?)null) }, closed);
        Assert.Equal(0, time.ActiveTimerCount);
        await connection.DisposeAsync();
    }

    [Fact]
    [Trait("IS", "IS-1")]
    [Trait("GAP", "GAP-2")]
    public async Task Regression_CloseFrame_ServerCloseSendsFrameBeforeTransportClose_IS1_GAP2()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("edge-close-frame", transport, options, "127.0.0.1");
        transport.Connection = connection;

        await connection.OpenAsync();
        transport.Sent.Clear();
        transport.Events.Clear();

        await connection.CloseAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal("forced close", connection.CloseReason);
        var closePacket = Assert.Single(transport.Sent);
        Assert.Equal(EngineIoPacketType.Close, closePacket.Type);
        Assert.Equal("1", closePacket.Encode());
        Assert.Equal(
            new[] { "send:Close@Closing", "close@Closing" },
            transport.Events);
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(0, time.ActiveTimerCount);

        transport.Sent.Clear();
        await connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "late"));
        Assert.Empty(transport.Sent);
        await connection.DisposeAsync();
    }

    [Fact]
    [Trait("IS", "IS-2")]
    [Trait("GAP", "GAP-3")]
    public async Task Regression_DisconnectReasons_AllNodeReasonsAndRoomTiming_IS2_GAP3()
    {
        async Task RunAsync(
            string expectedReason,
            Func<EdgeFixture, SocketIoSocket, Task> trigger,
            bool expectConnectionClosed,
            string? expectedConnectionReason = null,
            string? expectedDescription = null)
        {
            await using var fixture = await EdgeFixture.CreateAsync();
            var disconnecting = new List<(string Reason, string? Description, string[] Rooms)>();
            var disconnected = new List<(string Reason, string? Description, string[] Rooms)>();
            SocketIoSocket? connectedSocket = null;
            fixture.Server.Sockets.OnConnection(socket =>
            {
                connectedSocket = socket;
                socket.On("disconnecting", context =>
                {
                    disconnecting.Add((
                        (string)context.Args[0]!,
                        context.Args.Length > 1 ? context.Args[1] as string : null,
                        socket.Rooms.ToArray()));
                    return Task.CompletedTask;
                });
                socket.On("disconnect", context =>
                {
                    disconnected.Add((
                        (string)context.Args[0]!,
                        context.Args.Length > 1 ? context.Args[1] as string : null,
                        socket.Rooms.ToArray()));
                    return Task.CompletedTask;
                });
                return Task.CompletedTask;
            });

            var client = await fixture.ConnectClientAsync();
            await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{}"));
            var socket = connectedSocket!;
            await socket.JoinAsync(new[] { "room-a", "room-b" });
            fixture.Transport.Sent.Clear();

            await trigger(fixture, socket);
            if (client.IsClosed)
            {
                await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
            }

            var disconnectingEvent = Assert.Single(disconnecting);
            Assert.Equal(expectedReason, disconnectingEvent.Reason);
            Assert.Equal(expectedDescription, disconnectingEvent.Description);
            EdgeTestHelpers.AssertSetEquals(
                new[] { socket.Id, "room-a", "room-b" },
                disconnectingEvent.Rooms);

            var disconnectEvent = Assert.Single(disconnected);
            Assert.Equal(expectedReason, disconnectEvent.Reason);
            Assert.Equal(expectedDescription, disconnectEvent.Description);
            Assert.Empty(disconnectEvent.Rooms);

            Assert.False(socket.Connected);
            Assert.Empty(fixture.Server.Sockets.Sockets);
            Assert.Empty(fixture.Server.Sockets.Adapter.Rooms);
            Assert.Empty(fixture.Server.Sockets.Adapter.Sids);

            if (expectConnectionClosed)
            {
                Assert.Equal(EngineIoConnectionState.Closed, fixture.Connection.State);
                Assert.Equal(expectedConnectionReason, fixture.Connection.CloseReason);
            }
            else
            {
                Assert.Equal(EngineIoConnectionState.Open, fixture.Connection.State);
            }
        }

        await RunAsync(
            "client namespace disconnect",
            (fixture, socket) => fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("1")),
            expectConnectionClosed: false);
        await RunAsync(
            "server namespace disconnect",
            (fixture, socket) => socket.DisconnectAsync(false),
            expectConnectionClosed: false);
        await RunAsync(
            "forced server close",
            (fixture, socket) => fixture.Client!.CloseAsync(),
            expectConnectionClosed: true,
            expectedConnectionReason: "forced close");
        await RunAsync(
            "server shutting down",
            (fixture, socket) => fixture.Server.CloseAsync(),
            expectConnectionClosed: false);
        await RunAsync(
            "transport close",
            (fixture, socket) => fixture.Connection.HandleTransportCloseAsync(),
            expectConnectionClosed: true,
            expectedConnectionReason: "transport close");
        await RunAsync(
            "transport error",
            (fixture, socket) => fixture.Connection.HandleTransportErrorAsync("socket hang up"),
            expectConnectionClosed: true,
            expectedConnectionReason: "transport error",
            expectedDescription: "socket hang up");
        await RunAsync(
            "parse error",
            (fixture, socket) => fixture.Connection.ReceivePacketAsync(
                EdgeFixture.Message("not-a-valid-socketio-packet")),
            expectConnectionClosed: true,
            expectedConnectionReason: "parse error");
        await RunAsync(
            "ping timeout",
            (fixture, socket) =>
            {
                fixture.Time.AdvanceMilliseconds(25_000);
                fixture.Time.AdvanceMilliseconds(20_000);
                return Task.CompletedTask;
            },
            expectConnectionClosed: true,
            expectedConnectionReason: "ping timeout");
    }
}
