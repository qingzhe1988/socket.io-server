using System.Text;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.MsgPack;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.Redis;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Queeny.Registry.Protocol.Tests.Redis;
using Xunit;
using ManualTimeProvider = Queeny.Registry.Protocol.Tests.EngineIo.ManualTimeProvider;

namespace Queeny.Registry.Protocol.Tests.EdgeCases;

/// <summary>
/// Fake-clock timer boundaries (IS-1/IS-2/IS-3/IS-4; GAP-2/GAP-3/GAP-4). Every timer is asserted at
/// deadline - 1ms (not fired) and deadline (fired) using <see cref="ManualTimeProvider"/>; no real
/// delays or wall-clock timers are used.
/// </summary>
[Trait("Category", "EdgeCases")]
public sealed class LifecycleTimerEdgeTests
{
    [Fact]
    public async Task EdgeCases_ConnectTimeout_BoundaryPlusMinusOne_CleansTimerAndRejectsLateConnect_IS2_GAP3()
    {
        await using (var fixture = await EdgeFixture.CreateAsync(connectTimeout: 70))
        {
            var client = await fixture.ConnectClientAsync();
            Assert.Equal(2, fixture.Time.ActiveTimerCount); // Engine.IO ping + Socket.IO connect timeout

            fixture.Time.AdvanceMilliseconds(69);
            Assert.False(client.IsClosed);
            Assert.False(fixture.Connection.IsClosed);
            Assert.Equal(2, fixture.Time.ActiveTimerCount);

            fixture.Time.AdvanceMilliseconds(1);
            Assert.True(client.IsClosed);
            Assert.Equal("forced server close", client.CloseReason);
            Assert.Equal(EngineIoConnectionState.Closed, fixture.Connection.State);
            Assert.Equal("forced close", fixture.Connection.CloseReason);
            Assert.Equal(0, fixture.Time.ActiveTimerCount);
        }

        await using (var fixture = await EdgeFixture.CreateAsync(connectTimeout: 70))
        {
            var client = await fixture.ConnectClientAsync();
            fixture.Time.AdvanceMilliseconds(69);
            await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{}"));

            Assert.NotNull(client.GetSocket("/"));
            Assert.Equal(1, fixture.Time.ActiveTimerCount); // connect timer cancelled

            fixture.Time.AdvanceMilliseconds(1);
            fixture.Time.AdvanceMilliseconds(1_000);
            Assert.False(client.IsClosed);
            Assert.True(client.GetSocket("/")!.Connected);
            Assert.Equal(1, fixture.Time.ActiveTimerCount);
        }

        await using (var fixture = await EdgeFixture.CreateAsync(connectTimeout: 70))
        {
            var client = await fixture.ConnectClientAsync();
            fixture.Time.AdvanceMilliseconds(70);
            Assert.True(client.IsClosed);
            Assert.Equal(0, fixture.Time.ActiveTimerCount);

            await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{}"));
            Assert.Empty(fixture.Server.Sockets.Sockets);
            Assert.Null(client.GetSocket("/"));
        }
    }

    [Fact]
    public async Task EdgeCases_MiddlewareSlowBeyondConnectTimeout_BoundaryPlusMinusOne_LateCompletionAbandoned_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync(connectTimeout: 70);
        var gate = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var connectionCalled = false;
        fixture.Server.Use(async (socket, next) =>
        {
            await gate.Task;
            await next();
        });
        fixture.Server.Sockets.OnConnection(socket =>
        {
            connectionCalled = true;
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        var receiveTask = fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("0{\"slow\":true}"));
        Assert.Equal(1, fixture.Server.Sockets.PreConnectSocketCount);

        fixture.Time.AdvanceMilliseconds(69);
        Assert.False(receiveTask.IsCompleted);
        Assert.False(client.IsClosed);
        Assert.Equal(1, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Equal(2, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(1);
        Assert.True(client.IsClosed);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);

        gate.TrySetResult();
        await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(connectionCalled);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.DoesNotContain(
            fixture.MessagePackets(),
            packet => packet.Data.StartsWith('0'));
    }

    [Fact]
    public async Task EdgeCases_Heartbeat_PingIntervalAndTimeout_BoundaryPlusMinusOne_IS1_GAP2()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            PingInterval = 1_000,
            PingTimeout = 500,
        };
        var connection = new EngineIoConnection("edge-heartbeat-bounds", transport, options, "127.0.0.1");
        transport.Connection = connection;
        var closed = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closed.Add((reason, description));

        await connection.OpenAsync();
        Assert.Equal(new[] { EngineIoPacketType.Open }, transport.SentTypes);

        time.AdvanceMilliseconds(999);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(new[] { EngineIoPacketType.Open }, transport.SentTypes);
        Assert.Empty(closed);

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
        Assert.Equal(1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(499);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Empty(closed);

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal(new[] { ("ping timeout", (string?)null) }, closed);
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(0, time.ActiveTimerCount);
        await connection.DisposeAsync();
    }

    [Fact]
    public async Task EdgeCases_UpgradeTimeout_BoundaryPlusMinusOne_ClosesCandidateKeepsPolling_IS1_GAP2()
    {
        var time = new ManualTimeProvider();
        const int upgradeTimeout = 80;
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            UpgradeTimeout = upgradeTimeout,
            PingInterval = 60_000,
            PingTimeout = 60_000,
        };
        var polling = new PollingTransport(options);
        const string sid = "edge-upgrade-timeout";
        var connection = new EngineIoConnection(sid, polling, options, "127.0.0.1");
        polling.Connection = connection;
        await connection.OpenAsync();
        var openResponse = await polling.HandleRequestAsync(EdgeTestHelpers.PollingGet(sid));
        Assert.NotNull(openResponse);
        Assert.Equal(200, openResponse!.StatusCode);

        var machine = new EngineIoUpgradeStateMachine(connection);
        try
        {
            var fake = new EdgeFakeWebSocket();
            var candidate = new WebSocketTransport(fake, options);
            Assert.Equal(
                EngineIoUpgradeRejection.None,
                await machine.BeginUpgradeAsync(sid, "websocket", candidate));
            await machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
            Assert.Equal("3probe", Assert.Single(fake.TextSent));

            time.AdvanceMilliseconds(upgradeTimeout - 1);
            Assert.Equal(EngineIoUpgradeStatus.Upgrading, machine.Status);
            Assert.Equal(EngineIoConnectionState.Open, connection.State);
            Assert.Equal("polling", connection.TransportName);
            Assert.Empty(fake.CloseCalls);
            Assert.False(polling.IsClosed);

            time.AdvanceMilliseconds(1);
            Assert.Equal(EngineIoUpgradeStatus.Failed, machine.Status);
            Assert.False(machine.HasUpgraded);
            Assert.Equal(new (int, string?)[] { (1005, null) }, fake.CloseCalls);
            Assert.Equal(EngineIoConnectionState.Open, connection.State);
            Assert.Equal("polling", connection.TransportName);
            Assert.False(polling.IsClosed);
            Assert.Equal(1, time.ActiveTimerCount); // only the heartbeat timer remains

            await connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "still"));
            var poll = await polling.HandleRequestAsync(EdgeTestHelpers.PollingGet(sid));
            Assert.NotNull(poll);
            Assert.Equal(200, poll!.StatusCode);
            Assert.Equal("4still", Encoding.UTF8.GetString(poll.Body));
        }
        finally
        {
            await machine.DisposeAsync();
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task EdgeCases_AckTimeout_BoundaryPlusMinusOne_CleansPendingAndTimer_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync();
        var socket = await fixture.ConnectSocketAsync();
        var baselineTimers = fixture.Time.ActiveTimerCount;

        var emitTask = socket.EmitWithAckAsync("slow", Array.Empty<object?>(), 100);
        var ackId = EdgeTestHelpers.DecodeAckId(Assert.Single(fixture.MessagePackets()));
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(socket));
        Assert.Equal(baselineTimers + 1, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(99);
        Assert.False(emitTask.IsCompleted);
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(socket));
        Assert.Equal(baselineTimers + 1, fixture.Time.ActiveTimerCount);

        fixture.Time.AdvanceMilliseconds(1);
        var result = await emitTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(result.TimedOut);
        Assert.False(result.IsSuccess);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Empty(result.Args);
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(socket));
        Assert.Equal(baselineTimers, fixture.Time.ActiveTimerCount);

        fixture.Transport.Sent.Clear();
        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message($"3{ackId}[\"late\"]"));
        Assert.Empty(fixture.MessagePackets());
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(socket));
    }

    [Fact]
    public async Task EdgeCases_BroadcastAck_PartialTimeout_BoundaryPlusMinusOneAndTimeoutCleanup_IS3_GAP4()
    {
        await using var cluster = EdgeCluster.Create();
        var first = await cluster.ConnectAsync();
        var second = await cluster.ConnectAsync();
        await first.Socket.JoinAsync("room");
        await second.Socket.JoinAsync("room");
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var broadcastTask = cluster.Server.Sockets
            .To("room")
            .Timeout(100)
            .EmitWithAckAsync("broadcast-partial", Array.Empty<object?>());

        Assert.False(broadcastTask.IsCompleted);
        Assert.Equal(baselineTimers + 1, cluster.Time.ActiveTimerCount);
        var id = EdgeTestHelpers.DecodeAckId(Assert.Single(first.MessagePackets()));
        Assert.Equal(id, EdgeTestHelpers.DecodeAckId(Assert.Single(second.MessagePackets())));
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(first.Socket));
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(second.Socket));
        first.Transport.Sent.Clear();
        second.Transport.Sent.Clear();

        await first.Connection.ReceivePacketAsync(EdgeLinkedMessage($"3{id}[\"yes\"]"));
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(first.Socket));
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(second.Socket));

        cluster.Time.AdvanceMilliseconds(99);
        Assert.False(broadcastTask.IsCompleted);
        Assert.Equal(baselineTimers + 1, cluster.Time.ActiveTimerCount);

        cluster.Time.AdvanceMilliseconds(1);
        var result = await broadcastTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(result.TimedOut);
        Assert.False(result.IsSuccess);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Equal(1, result.ResponseCount);
        Assert.Equal(new object?[] { "yes" }, result.Responses[0]);
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(first.Socket));
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(second.Socket));
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);

        await second.Connection.ReceivePacketAsync(EdgeLinkedMessage($"3{id}[\"late\"]"));
        Assert.Empty(second.MessagePackets());
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(second.Socket));
    }

    [Fact]
    public async Task EdgeCases_BroadcastAck_ZeroRecipientsAndDisconnectCleanup_IS3_GAP4()
    {
        await using var cluster = EdgeCluster.Create();
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var zeroResult = await cluster.Server.Sockets
            .To("nobody")
            .Timeout(150)
            .EmitWithAckAsync("zero-event", Array.Empty<object?>())
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(zeroResult.IsSuccess);
        Assert.False(zeroResult.TimedOut);
        Assert.Null(zeroResult.Error);
        Assert.Empty(zeroResult.Responses);
        Assert.Equal(0, zeroResult.ResponseCount);
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);

        var first = await cluster.ConnectAsync();
        var second = await cluster.ConnectAsync();
        await first.Socket.JoinAsync("room");
        await second.Socket.JoinAsync("room");
        baselineTimers = cluster.Time.ActiveTimerCount;

        var broadcastTask = cluster.Server.Sockets
            .To("room")
            .Timeout(100)
            .EmitWithAckAsync("broadcast-disconnect", Array.Empty<object?>());
        var id = EdgeTestHelpers.DecodeAckId(Assert.Single(first.MessagePackets()));
        Assert.Equal(id, EdgeTestHelpers.DecodeAckId(Assert.Single(second.MessagePackets())));
        first.Transport.Sent.Clear();
        second.Transport.Sent.Clear();

        await first.Connection.ReceivePacketAsync(EdgeLinkedMessage($"3{id}[\"first\"]"));
        Assert.Equal(1, EdgeTestHelpers.PendingAckCount(second.Socket));
        await second.Socket.DisconnectAsync(false);
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(second.Socket));
        Assert.False(second.Socket.Connected);

        cluster.Time.AdvanceMilliseconds(99);
        Assert.False(broadcastTask.IsCompleted);
        cluster.Time.AdvanceMilliseconds(1);
        var result = await broadcastTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(result.TimedOut);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Equal(1, result.ResponseCount);
        Assert.Equal(new object?[] { "first" }, result.Responses[0]);
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(first.Socket));
        Assert.Equal(0, EdgeTestHelpers.PendingAckCount(second.Socket));
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task EdgeCases_Polling408_HttpRequestBodyTimeout_BoundaryPlusMinusOne_IS1_GAP2()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            HttpRequestBodyTimeout = 1_000,
        };
        var transport = new PollingTransport(options);
        const string sid = "edge-polling-408";
        var connection = new EngineIoConnection(sid, transport, options);
        transport.Connection = connection;
        var closed = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closed.Add((reason, description));
        var blocking = new EdgeBlockingBodyStream();
        try
        {
            var postTask = transport.HandleRequestAsync(
                EdgeTestHelpers.PollingPost(sid, stream: blocking, contentLength: null));
            await blocking.Blocked.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(postTask.IsCompleted);
            Assert.Equal(1, time.ActiveTimerCount);
            Assert.Equal(time.Start.AddMilliseconds(1_000), time.NextDue);

            time.AdvanceMilliseconds(999);
            Assert.False(postTask.IsCompleted);
            Assert.False(transport.IsClosed);
            Assert.Equal(1, time.ActiveTimerCount);

            time.AdvanceMilliseconds(1);
            var response = await postTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.NotNull(response);
            Assert.Equal(408, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Null(response.ContentType);
            Assert.True(blocking.WasCancelled);
            Assert.Equal(new (string Reason, string? Description)[] { ("transport error", "http request timeout") }, closed);
            Assert.True(transport.IsClosed);
            Assert.Equal(0, time.ActiveTimerCount);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task EdgeCases_RedisRequestsTimeout_BoundaryPlusMinusOne_CleansPendingAndIgnoresLateResponse_IS4_GAP4()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub();
        var namespaceView = new RedisRequestTestNamespace("/");
        var options = new RedisClassicAdapterOptions
        {
            TimeProvider = time,
            RequestsTimeout = 100,
        };
        var adapter = new RedisClassicAdapter(namespaceView, broker, options);
        await adapter.InitAsync();
        broker.SeedPeerSubscriber(adapter.RequestChannel);

        try
        {
            var fetchTask = adapter.FetchSockets(new BroadcastOptions());
            Assert.Equal(1, adapter.PendingRequestCount);
            Assert.Equal(1, time.ActiveTimerCount);
            var published = Assert.Single(broker.Published);
            Assert.Equal(adapter.RequestChannel, published.Channel);
            var request = RedisRequestEnvelope.DecodeJson(published.Payload);
            Assert.Equal(RedisRequestType.RemoteFetch, request.Type);
            var requestId = request.RequestId!;

            time.AdvanceMilliseconds(99);
            Assert.False(fetchTask.IsCompleted);
            Assert.Equal(1, adapter.PendingRequestCount);
            Assert.Equal(1, time.ActiveTimerCount);

            time.AdvanceMilliseconds(1);
            var timeout = await Assert.ThrowsAsync<TimeoutException>(
                () => fetchTask.WaitAsync(TimeSpan.FromSeconds(5)));

            Assert.Equal("timeout reached while waiting for fetchSockets response", timeout.Message);
            Assert.Equal(0, adapter.PendingRequestCount);
            Assert.Equal(0, adapter.PendingOperations.Count);
            Assert.Equal(0, time.ActiveTimerCount);

            await broker.PeerPublishAsync(
                adapter.ResponseChannel,
                RedisResponseEnvelope.FetchSockets(requestId, Array.Empty<RedisFetchSocket>()).EncodeJson());
            Assert.Equal(0, adapter.PendingRequestCount);
            Assert.Equal(0, adapter.PendingOperations.Count);
            Assert.Equal(0, time.ActiveTimerCount);
        }
        finally
        {
            await adapter.CloseAsync();
        }
    }

    private static EngineIoPacket EdgeLinkedMessage(string data) =>
        new(EngineIoPacketType.Message, data);
}
