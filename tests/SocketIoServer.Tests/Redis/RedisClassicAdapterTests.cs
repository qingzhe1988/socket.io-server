using System.Reflection;
using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.MsgPack;
using Queeny.Registry.Protocol.Redis;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.MsgPack;
using StackExchange.Redis;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.Redis;

[Trait("Category", "RedisCore")]
public sealed class RedisClassicAdapterTests
{
    private const string UidAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";

    [Fact]
    public async Task ChannelNames_MatchNodeFixtureDefaultsAndCustomKeyAndNamespace()
    {
        var time = new ManualTimeProvider();
        var defaultBroker = new FakeRedisClassicPubSub();
        var defaultAdapter = CreateAdapter(defaultBroker, new RedisClassicAdapterOptions { TimeProvider = time }, "/");

        var fixtureChannels = MsgPackFixture.Root.GetProperty("channels").GetProperty("defaultKey");
        Assert.Equal(fixtureChannels.GetProperty("broadcastChannel").GetString(), defaultAdapter.Channel);
        Assert.Equal(fixtureChannels.GetProperty("pattern").GetString(), defaultAdapter.BroadcastPattern);
        Assert.Equal(fixtureChannels.GetProperty("requestChannel").GetString(), defaultAdapter.RequestChannel);
        Assert.Equal(fixtureChannels.GetProperty("responseChannel").GetString(), defaultAdapter.ResponseChannel);
        Assert.Equal(
            fixtureChannels.GetProperty("specificResponseChannel").GetString()!.Replace("UID000", defaultAdapter.Uid, StringComparison.Ordinal),
            defaultAdapter.SpecificResponseChannel);
        Assert.Equal("socket.io#/#", defaultAdapter.Channel);
        Assert.Equal("socket.io#/#*", defaultAdapter.BroadcastPattern);
        Assert.Equal("socket.io-request#/#", defaultAdapter.RequestChannel);
        Assert.Equal("socket.io-response#/#", defaultAdapter.ResponseChannel);
        Assert.Equal($"socket.io-response#/#{defaultAdapter.Uid}#", defaultAdapter.SpecificResponseChannel);

        var customBroker = new FakeRedisClassicPubSub();
        var customOptions = new RedisClassicAdapterOptions
        {
            Key = "custom",
            RequestsTimeout = 432,
            PublishOnSpecificResponseChannel = true,
            TimeProvider = time,
        };
        var customAdapter = CreateAdapter(customBroker, customOptions, "/");
        var customFixture = MsgPackFixture.Root.GetProperty("channels").GetProperty("customKey");
        Assert.Equal(customFixture.GetProperty("broadcastChannel").GetString(), customAdapter.Channel);
        Assert.Equal(customFixture.GetProperty("pattern").GetString(), customAdapter.BroadcastPattern);
        Assert.Equal(customFixture.GetProperty("requestChannel").GetString(), customAdapter.RequestChannel);
        Assert.Equal(customFixture.GetProperty("responseChannel").GetString(), customAdapter.ResponseChannel);
        Assert.Equal(
            customFixture.GetProperty("specificResponseChannel").GetString()!.Replace("UID000", customAdapter.Uid, StringComparison.Ordinal),
            customAdapter.SpecificResponseChannel);

        var chatBroker = new FakeRedisClassicPubSub();
        var chatAdapter = CreateAdapter(chatBroker, customOptions, "/chat");
        Assert.Equal("custom#/chat#", chatAdapter.Channel);
        Assert.Equal("custom#/chat#*", chatAdapter.BroadcastPattern);
        Assert.Equal("custom-request#/chat#", chatAdapter.RequestChannel);
        Assert.Equal("custom-response#/chat#", chatAdapter.ResponseChannel);
        Assert.Equal($"custom-response#/chat#{chatAdapter.Uid}#", chatAdapter.SpecificResponseChannel);
    }

    [Fact]
    public void Uid_IsSixCharUrlSafeAndUnique()
    {
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < 2_000; i++)
        {
            var uid = RedisClassicAdapter.GenerateUid();
            Assert.Equal(6, uid.Length);
            Assert.All(uid, character => Assert.Contains(character, UidAlphabet));
            Assert.True(seen.Add(uid), $"Duplicate uid generated: {uid}");
        }

        var adapter = CreateAdapter(new FakeRedisClassicPubSub(), new RedisClassicAdapterOptions());
        Assert.Equal(6, adapter.Uid.Length);
        Assert.All(adapter.Uid, character => Assert.Contains(character, UidAlphabet));
        Assert.Equal(adapter.Uid, adapter.Uid);
    }

    [Fact]
    public async Task InitAsync_SubscribesPatternAndAllThreeChannels_Idempotently()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });

        Assert.Empty(broker.SubscribedPatterns);
        Assert.Empty(broker.SubscribedChannels);

        await adapter.InitAsync();

        Assert.Equal(new[] { adapter.BroadcastPattern }, broker.SubscribedPatterns);
        Assert.Equal(
            new[] { adapter.RequestChannel, adapter.ResponseChannel, adapter.SpecificResponseChannel },
            broker.SubscribedChannels);
        Assert.Equal(1, broker.ActivePatternSubscriptionCount(adapter.BroadcastPattern));
        Assert.Equal(1, broker.ActiveChannelSubscriptionCount(adapter.RequestChannel));
        Assert.Equal(1, broker.ActiveChannelSubscriptionCount(adapter.ResponseChannel));
        Assert.Equal(1, broker.ActiveChannelSubscriptionCount(adapter.SpecificResponseChannel));
        Assert.Equal(4, broker.ActiveSubscriptionCount);
        Assert.False(broker.DisposeCalled);

        await adapter.InitAsync();

        Assert.Single(broker.SubscribedPatterns);
        Assert.Equal(3, broker.SubscribedChannels.Count);
        Assert.Equal(4, broker.ActiveSubscriptionCount);
    }

    [Fact]
    public async Task CloseAsync_UnsubscribesAllSubscriptions_IsIdempotent_AndRejectsLaterOperations()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });
        await adapter.InitAsync();

        await adapter.CloseAsync();

        Assert.Equal(new[] { adapter.BroadcastPattern }, broker.UnsubscribedPatterns);
        Assert.Equal(
            new[] { adapter.RequestChannel, adapter.ResponseChannel, adapter.SpecificResponseChannel },
            broker.UnsubscribedChannels.OrderBy(x => x, StringComparer.Ordinal).ToArray());
        Assert.Equal(0, broker.ActiveSubscriptionCount);
        Assert.True(broker.DisposeCalled);
        Assert.True(adapter.IsClosed);

        var disposeCalls = broker.DisposeCallCount;
        var unsubscribeAttempts = broker.UnsubscribeAttempts.Count;
        await adapter.CloseAsync();
        Assert.Equal(disposeCalls, broker.DisposeCallCount);
        Assert.Equal(unsubscribeAttempts, broker.UnsubscribeAttempts.Count);

        await Assert.ThrowsAsync<ObjectDisposedException>(() => adapter.InitAsync());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => adapter.ServerCountAsync());
        await Assert.ThrowsAsync<ObjectDisposedException>(() => adapter.PublishRequestAsync(new byte[] { 1 }));
    }

    [Fact]
    public async Task PublishRequestAsync_RequiresInit_ThenPublishesToRequestChannel()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });

        var notInitialized = await Assert.ThrowsAsync<InvalidOperationException>(
            () => adapter.PublishRequestAsync(new byte[] { 1, 2, 3 }));
        Assert.Contains("InitAsync", notInitialized.Message, StringComparison.Ordinal);

        await adapter.InitAsync();
        var payload = new byte[] { 0x01, 0x02, 0xff };
        await adapter.PublishRequestAsync(payload);

        var published = Assert.Single(broker.Published);
        Assert.Equal(adapter.RequestChannel, published.Channel);
        Assert.Equal(payload, published.Payload);
    }

    [Fact]
    public async Task PublishResponseAsync_UsesSharedOrSpecificResponseChannel_PerOption()
    {
        var time = new ManualTimeProvider();
        var sharedBroker = new FakeRedisClassicPubSub();
        var sharedAdapter = CreateAdapter(
            sharedBroker,
            new RedisClassicAdapterOptions { TimeProvider = time, PublishOnSpecificResponseChannel = false });
        await sharedAdapter.InitAsync();

        var sharedPayload = FixtureBytes("requestTypes", "1", "response");
        await sharedAdapter.PublishResponseAsync("PEER01", sharedPayload);
        var sharedPublished = Assert.Single(sharedBroker.Published);
        Assert.Equal("socket.io-response#/#", sharedPublished.Channel);
        Assert.Equal(sharedPayload, sharedPublished.Payload);

        var specificBroker = new FakeRedisClassicPubSub();
        var specificAdapter = CreateAdapter(
            specificBroker,
            new RedisClassicAdapterOptions { TimeProvider = time, PublishOnSpecificResponseChannel = true });
        await specificAdapter.InitAsync();

        var specificPayload = FixtureBytes("requestTypes", "9", "response");
        await specificAdapter.PublishResponseAsync("PEER01", specificPayload);
        var specificPublished = Assert.Single(specificBroker.Published);
        Assert.Equal("socket.io-response#/#PEER01#", specificPublished.Channel);
        Assert.Equal(specificPayload, specificPublished.Payload);
    }

    [Fact]
    public async Task ServerCountAsync_UsesPubSubNumSubOnRequestChannel_IncludingSelfAndPeers()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });
        await adapter.InitAsync();

        Assert.Equal(1, await adapter.ServerCountAsync());
        Assert.Equal(new[] { adapter.RequestChannel }, broker.NumSubQueries);

        broker.SeedPeerSubscriber(adapter.RequestChannel);
        Assert.Equal(2, await adapter.ServerCountAsync());
        Assert.Equal(2, broker.NumSubQueries.Count);

        broker.SeedPeerSubscriber(adapter.RequestChannel);
        Assert.Equal(3, await adapter.ServerCountAsync());
        broker.RemovePeerSubscriber(adapter.RequestChannel);
        Assert.Equal(2, await adapter.ServerCountAsync());
    }

    [Fact]
    public async Task ServerCountAsync_CustomKeyAndNamespace_QueriesCustomRequestChannel()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { Key = "appID", TimeProvider = new ManualTimeProvider() },
            "/SDTU");
        await adapter.InitAsync();
        broker.SeedPeerSubscriber("appID-request#/SDTU#");

        Assert.Equal(2, await adapter.ServerCountAsync());
        Assert.Equal(new[] { "appID-request#/SDTU#" }, broker.NumSubQueries);
    }

    [Fact]
    public async Task ServerCountAsync_FailureThrowsClearConnectionExceptionAndMarksConnectionFailed()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });
        await adapter.InitAsync();
        broker.NumSubFailure = new InvalidOperationException("numsub down");

        var exception = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => adapter.ServerCountAsync());

        Assert.Contains(adapter.RequestChannel, exception.Message, StringComparison.Ordinal);
        Assert.Contains("numsub down", exception.Message, StringComparison.Ordinal);
        Assert.True(adapter.IsConnectionFailed);
        Assert.IsType<InvalidOperationException>(exception.InnerException);
    }

    [Fact]
    public async Task MismatchedKeyOrNamespace_TrafficIsNotReceived_AndChannelsDifferLoudly()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { Key = "custom", TimeProvider = time },
            "/chat");
        await adapter.InitAsync();

        Assert.NotEqual("socket.io#/#", adapter.Channel);
        Assert.NotEqual("socket.io#/#*", adapter.BroadcastPattern);
        Assert.NotEqual("socket.io-request#/#", adapter.RequestChannel);
        Assert.NotEqual("socket.io-response#/#", adapter.ResponseChannel);
        Assert.Equal("custom#/chat#", adapter.Channel);

        var jsonRequest = FixtureBytes("requestTypes", "1", "request");
        var jsonResponse = FixtureBytes("requestTypes", "1", "response");
        var payload = new MsgPayload(
            "PEER01",
            new BroadcastPacket(2, new object?[] { "event" }, "/chat", null),
            new RawOpts(Array.Empty<string>(), Array.Empty<string>(), null));

        await broker.PeerPublishAsync("socket.io-request#/#", jsonRequest);
        await broker.PeerPublishAsync("socket.io-response#/#", jsonResponse);
        await broker.PeerPublishAsync("socket.io#/chat#", payload.Encode());
        await broker.PeerPublishAsync("custom-request#/#", jsonRequest);

        Assert.Empty(adapter.Requests);
        Assert.Empty(adapter.Responses);
        Assert.Empty(adapter.Broadcasts);

        await broker.PeerPublishAsync(adapter.RequestChannel, jsonRequest);
        await broker.PeerPublishAsync(adapter.ResponseChannel, jsonResponse);
        await broker.PeerPublishAsync(adapter.Channel, payload.Encode());

        Assert.Single(adapter.Requests);
        Assert.Single(adapter.Responses);
        Assert.Single(adapter.Broadcasts);
        Assert.Equal(adapter.RequestChannel, adapter.Requests[0].Channel);
        Assert.Equal(adapter.ResponseChannel, adapter.Responses[0].Channel);
        Assert.Equal(string.Empty, adapter.Broadcasts[0].Room);
    }

    [Fact]
    public async Task InitAsync_SubscriptionFailure_CleansPartialSubscriptionsAndRecoversOnReconnect()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub();
        var options = new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 };
        var adapter = CreateAdapter(broker, options);

        broker.SubscribeFailureFactory = target =>
            !target.IsPattern && target.Target == adapter.ResponseChannel
                ? new InvalidOperationException("subscribe response channel failed")
                : null;

        var exception = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => adapter.InitAsync());

        Assert.Contains("subscribe", exception.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("subscribe response channel failed", exception.Message, StringComparison.Ordinal);
        Assert.True(adapter.IsConnectionFailed);
        Assert.Equal(0, broker.ActiveSubscriptionCount);
        Assert.Contains(adapter.BroadcastPattern, broker.UnsubscribedPatterns);
        Assert.Contains(adapter.RequestChannel, broker.UnsubscribedChannels);
        Assert.DoesNotContain(adapter.ResponseChannel, broker.SubscribedChannels);

        var rejected = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => adapter.ServerCountAsync());
        Assert.Contains("subscribe response channel failed", rejected.Message, StringComparison.Ordinal);

        broker.SubscribeFailureFactory = null;
        broker.RaiseConnectionRestored();
        await adapter.ReconnectTask;

        Assert.False(adapter.IsConnectionFailed);
        Assert.Equal(4, broker.ActiveSubscriptionCount);
        Assert.Equal(1, await adapter.ServerCountAsync());
    }

    [Fact]
    public async Task InboundRequest_RoutesJsonAndMsgpackByFirstByte_AndIgnoresMalformed()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });
        await adapter.InitAsync();

        var jsonRequest = FixtureBytes("requestTypes", "1", "request");
        Assert.Equal(RedisWireCodec.JsonObjectFirstByte, jsonRequest[0]);
        await broker.PeerPublishAsync(adapter.RequestChannel, jsonRequest);

        var jsonCapture = Assert.Single(adapter.Requests);
        Assert.Equal(adapter.RequestChannel, jsonCapture.Channel);
        Assert.Equal(RedisRequestType.AllRooms, jsonCapture.Request.Type);
        Assert.Equal("UID000", jsonCapture.Request.Uid);
        Assert.Equal("REQ000", jsonCapture.Request.RequestId);

        var msgpackRequest = FixtureBytes("requestTypes", "7", "request");
        Assert.NotEqual(RedisWireCodec.JsonObjectFirstByte, msgpackRequest[0]);
        await broker.PeerPublishAsync(adapter.RequestChannel, msgpackRequest);

        Assert.Equal(2, adapter.Requests.Count);
        var msgpackCapture = adapter.Requests[1];
        Assert.Equal(adapter.RequestChannel, msgpackCapture.Channel);
        Assert.Equal(RedisRequestType.Broadcast, msgpackCapture.Request.Type);
        Assert.Equal("UID000", msgpackCapture.Request.Uid);
        Assert.Equal("REQ000", msgpackCapture.Request.RequestId);
        Assert.Equal(2, msgpackCapture.Request.Packet?.Type);
        Assert.Equal(new object?[] { "ack-event", "arg" }, msgpackCapture.Request.Packet?.Data);
        Assert.Equal("roomA", Assert.Single(msgpackCapture.Request.Opts!.Rooms));

        await broker.PeerPublishAsync(adapter.RequestChannel, Encoding.UTF8.GetBytes("{not-json"));
        await broker.PeerPublishAsync(adapter.RequestChannel, new byte[] { 0xc1 });
        await broker.PeerPublishAsync(adapter.RequestChannel, Array.Empty<byte>());

        Assert.Equal(2, adapter.Requests.Count);

        await broker.PeerPublishAsync(adapter.RequestChannel, jsonRequest);
        Assert.Equal(3, adapter.Requests.Count);
    }

    [Fact]
    public async Task InboundResponse_RoutesSharedAndSpecificChannels_AndSniffsJsonOrMsgpack()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });
        await adapter.InitAsync();

        var jsonResponse = FixtureBytes("requestTypes", "1", "response");
        Assert.Equal(RedisWireCodec.JsonObjectFirstByte, jsonResponse[0]);
        await broker.PeerPublishAsync(adapter.ResponseChannel, jsonResponse);

        var sharedCapture = Assert.Single(adapter.Responses);
        Assert.Equal(adapter.ResponseChannel, sharedCapture.Channel);
        Assert.Equal(RedisRequestType.AllRooms, sharedCapture.Response.Type);
        Assert.Equal("REQ000", sharedCapture.Response.RequestId);
        Assert.Equal(new[] { "sidPeer", "roomA" }, sharedCapture.Response.Rooms);

        var msgpackResponse = FixtureBytes("requestTypes", "9", "response");
        Assert.NotEqual(RedisWireCodec.JsonObjectFirstByte, msgpackResponse[0]);
        await broker.PeerPublishAsync(adapter.SpecificResponseChannel, msgpackResponse);

        Assert.Equal(2, adapter.Responses.Count);
        var specificCapture = adapter.Responses[1];
        Assert.Equal(adapter.SpecificResponseChannel, specificCapture.Channel);
        Assert.Equal(RedisRequestType.BroadcastAck, specificCapture.Response.Type);
        Assert.Equal("REQ000", specificCapture.Response.RequestId);
        Assert.Equal("ack-value", specificCapture.Response.Packet);

        var peerSpecificChannel = $"{adapter.ResponseChannel}PEER01#";
        await broker.PeerPublishAsync(peerSpecificChannel, jsonResponse);
        Assert.Equal(2, adapter.Responses.Count);

        await broker.PeerPublishAsync(adapter.ResponseChannel, Encoding.UTF8.GetBytes("{broken"));
        await broker.PeerPublishAsync(adapter.ResponseChannel, new byte[] { 0xc1 });

        Assert.Equal(2, adapter.Responses.Count);
    }

    [Fact]
    public async Task InboundBroadcast_ParsesPatternRoomAndPacket_IgnoresSelfOtherNamespaceUnknownRoomAndMalformed()
    {
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, new RedisClassicAdapterOptions { TimeProvider = new ManualTimeProvider() });
        await adapter.InitAsync();

        var packet = new BroadcastPacket(
            2,
            new object?[] { "hello", "world", new byte[] { 0x00, 0x01, 0xff } },
            "/",
            null);
        var payload = new MsgPayload("PEER01", packet, new RawOpts(Array.Empty<string>(), Array.Empty<string>(), null));
        await broker.PeerPublishAsync(adapter.Channel, payload.Encode());

        var capture = Assert.Single(adapter.Broadcasts);
        Assert.Equal(string.Empty, capture.Room);
        Assert.Equal("PEER01", capture.Payload.Uid);
        Assert.Equal(2, capture.Payload.Packet.Type);
        var data = capture.Payload.Packet.Data;
        Assert.Equal("hello", data[0]);
        Assert.Equal("world", data[1]);
        Assert.Equal(new byte[] { 0x00, 0x01, 0xff }, data[2]);

        var selfPayload = new MsgPayload(adapter.Uid, packet, new RawOpts(Array.Empty<string>(), Array.Empty<string>(), null));
        await broker.PeerPublishAsync(adapter.Channel, selfPayload.Encode());
        Assert.Single(adapter.Broadcasts);

        var otherNamespacePayload = new MsgPayload(
            "PEER01",
            new BroadcastPacket(2, new object?[] { "event" }, "/other", null),
            new RawOpts(Array.Empty<string>(), Array.Empty<string>(), null));
        await broker.PeerPublishAsync(adapter.Channel, otherNamespacePayload.Encode());
        Assert.Single(adapter.Broadcasts);

        var roomPayload = new MsgPayload(
            "PEER01",
            new BroadcastPacket(2, new object?[] { "room-event" }, "/", null),
            new RawOpts(new[] { "room1" }, Array.Empty<string>(), null));
        await broker.PeerPublishAsync(adapter.Channel + "room1#", roomPayload.Encode());
        Assert.Single(adapter.Broadcasts);

        await adapter.AddAll("s1", new[] { "room1" });
        await broker.PeerPublishAsync(adapter.Channel + "room1#", roomPayload.Encode());
        Assert.Equal(2, adapter.Broadcasts.Count);
        Assert.Equal("room1", adapter.Broadcasts[1].Room);
        Assert.Equal("room-event", adapter.Broadcasts[1].Payload.Packet.Data[0]);

        await broker.PeerPublishAsync(adapter.Channel, new byte[] { 0xc1 });
        await broker.PeerPublishAsync(adapter.Channel, Array.Empty<byte>());
        Assert.Equal(2, adapter.Broadcasts.Count);
    }

    [Fact]
    public async Task PendingOperation_Timeout_UsesFakeTimeProvider_FiresOnce_AndCleansUp()
    {
        var time = new ManualTimeProvider();
        var options = new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 };
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(broker, options);
        await adapter.InitAsync();

        var timeouts = 0;
        var failures = new List<Exception>();
        var operation = adapter.TrackPendingOperation(
            "req-timeout",
            () => timeouts++,
            failures.Add);

        Assert.Equal(1, adapter.PendingOperations.Count);
        Assert.True(adapter.PendingOperations.TryGet("req-timeout", out var sameOperation));
        Assert.Same(operation, sameOperation);

        time.Advance(TimeSpan.FromMilliseconds(4_999));
        Assert.Equal(0, timeouts);
        Assert.Equal(1, adapter.PendingOperations.Count);

        time.Advance(TimeSpan.FromMilliseconds(1));
        Assert.Equal(1, timeouts);
        Assert.Empty(failures);
        Assert.Equal(0, adapter.PendingOperations.Count);
        Assert.False(adapter.PendingOperations.TryGet("req-timeout", out _));

        time.Advance(TimeSpan.FromMinutes(5));
        Assert.Equal(1, timeouts);
        operation.Complete();

        var completedTimeouts = 0;
        adapter.TrackPendingOperation(
            "req-completed",
            TimeSpan.FromMilliseconds(1_000),
            () => completedTimeouts++,
            failures.Add).Complete();
        Assert.Equal(0, adapter.PendingOperations.Count);
        time.Advance(TimeSpan.FromMinutes(1));
        Assert.Equal(0, completedTimeouts);

        adapter.TrackPendingOperation("req-dup", () => { }, failures.Add);
        var duplicate = Assert.Throws<InvalidOperationException>(() =>
            adapter.TrackPendingOperation("req-dup", () => { }, failures.Add));
        Assert.Contains("req-dup", duplicate.Message, StringComparison.Ordinal);
        adapter.PendingOperations.TryGet("req-dup", out var duplicateOperation);
        duplicateOperation!.Complete();
        Assert.Equal(0, adapter.PendingOperations.Count);
    }

    [Fact]
    public async Task ConnectionFailure_FailsPendingWithClearError_CleansMaps_RejectsUntilRestored_AndReconnects()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub { DropSubscriptionsOnFailure = true };
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 });
        await adapter.InitAsync();
        Assert.Equal(4, broker.ActiveSubscriptionCount);

        var first = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var second = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeouts = 0;
        adapter.TrackPendingOperation(
            "req-1",
            () => timeouts++,
            exception => first.TrySetException(exception));
        adapter.TrackPendingOperation(
            "req-2",
            () => timeouts++,
            exception => second.TrySetException(exception));
        Assert.Equal(2, adapter.PendingOperations.Count);

        broker.RaiseConnectionFailed(new InvalidOperationException("connection lost"));
        Assert.Equal(0, adapter.PendingOperations.Count);
        Assert.True(adapter.IsConnectionFailed);
        Assert.Equal(0, broker.ActiveSubscriptionCount);

        var firstError = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => first.Task);
        var secondError = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => second.Task);
        Assert.Contains("connection lost", firstError.Message, StringComparison.Ordinal);
        Assert.Contains("connection lost", secondError.Message, StringComparison.Ordinal);

        time.Advance(TimeSpan.FromMinutes(10));
        Assert.Equal(0, timeouts);

        var rejected = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => adapter.ServerCountAsync());
        Assert.Contains("connection", rejected.Message, StringComparison.OrdinalIgnoreCase);
        await Assert.ThrowsAsync<RedisClassicConnectionException>(
            () => adapter.PublishRequestAsync(new byte[] { 1 }));
        Assert.Throws<RedisClassicConnectionException>(
            () => adapter.TrackPendingOperation("req-3", () => timeouts++, _ => { }));

        broker.RaiseConnectionRestored();
        await adapter.ReconnectTask;

        Assert.False(adapter.IsConnectionFailed);
        Assert.Equal(4, broker.ActiveSubscriptionCount);
        Assert.Equal(1, await adapter.ServerCountAsync());
        await adapter.PublishRequestAsync(new byte[] { 9 });
        Assert.Equal(adapter.RequestChannel, broker.Published[^1].Channel);
        adapter.TrackPendingOperation("req-4", () => timeouts++, _ => { }).Complete();
        Assert.Equal(0, adapter.PendingOperations.Count);
    }

    [Fact]
    public async Task ReconnectSubscriptionFailure_KeepsAdapterFailedWithClearError_ThenRecovers()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub { DropSubscriptionsOnFailure = true };
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 });
        await adapter.InitAsync();

        broker.RaiseConnectionFailed(new InvalidOperationException("first failure"));
        Assert.True(adapter.IsConnectionFailed);

        broker.SubscribeFailure = new InvalidOperationException("still down");
        broker.RaiseConnectionRestored();
        await adapter.ReconnectTask;

        Assert.True(adapter.IsConnectionFailed);
        var failed = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => adapter.ServerCountAsync());
        Assert.Contains("still down", failed.Message, StringComparison.Ordinal);

        broker.SubscribeFailure = null;
        broker.RaiseConnectionRestored();
        await adapter.ReconnectTask;

        Assert.False(adapter.IsConnectionFailed);
        Assert.Equal(4, broker.ActiveSubscriptionCount);
        Assert.Equal(1, await adapter.ServerCountAsync());
    }

    [Fact]
    public async Task PublishFailure_MarksConnectionFailed_FailsPendingWithClearError_AndRecoversAfterRestore()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 });
        await adapter.InitAsync();

        var pending = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        adapter.TrackPendingOperation("req-publish", () => { }, exception => pending.TrySetException(exception));
        broker.PublishFailure = new InvalidOperationException("redis socket closed");

        var exception = await Assert.ThrowsAsync<RedisClassicConnectionException>(
            () => adapter.PublishRequestAsync(new byte[] { 1, 2 }));
        Assert.Contains(adapter.RequestChannel, exception.Message, StringComparison.Ordinal);
        Assert.Contains("redis socket closed", exception.Message, StringComparison.Ordinal);
        Assert.True(adapter.IsConnectionFailed);
        Assert.Equal(0, adapter.PendingOperations.Count);
        await Assert.ThrowsAsync<RedisClassicConnectionException>(() => pending.Task);

        broker.PublishFailure = null;
        broker.RaiseConnectionRestored();
        await adapter.ReconnectTask;

        Assert.False(adapter.IsConnectionFailed);
        await adapter.PublishRequestAsync(new byte[] { 3 });
        Assert.Equal(adapter.RequestChannel, broker.Published[^1].Channel);
    }

    [Fact]
    public async Task CloseAsync_FailsPendingWithObjectDisposed_AndCleansUp()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 });
        await adapter.InitAsync();

        var pending = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        var timeouts = 0;
        adapter.TrackPendingOperation("req-close", () => timeouts++, exception => pending.TrySetException(exception));

        await adapter.CloseAsync();

        var error = await Assert.ThrowsAsync<ObjectDisposedException>(() => pending.Task);
        Assert.Contains("Redis", error.ObjectName, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(0, adapter.PendingOperations.Count);
        time.Advance(TimeSpan.FromMinutes(10));
        Assert.Equal(0, timeouts);
    }

    [Fact]
    public async Task CloseAsync_UnsubscribeFailure_SurfacesClearError_AfterAttemptingAllAndCleaningUp()
    {
        var time = new ManualTimeProvider();
        var broker = new FakeRedisClassicPubSub();
        var adapter = CreateAdapter(
            broker,
            new RedisClassicAdapterOptions { TimeProvider = time, RequestsTimeout = 5_000 });
        await adapter.InitAsync();

        var pending = new TaskCompletionSource<object?>(TaskCreationOptions.RunContinuationsAsynchronously);
        adapter.TrackPendingOperation("req-close-fail", () => { }, exception => pending.TrySetException(exception));

        broker.UnsubscribeFailureFactory = target =>
            target.Target == adapter.RequestChannel
                ? new InvalidOperationException("unsubscribe request channel failed")
                : null;

        var exception = await Assert.ThrowsAsync<RedisClassicConnectionException>(() => adapter.CloseAsync());

        Assert.Contains("unsubscribe", exception.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("unsubscribe request channel failed", exception.Message, StringComparison.Ordinal);
        Assert.Equal(4, broker.UnsubscribeAttempts.Count);
        Assert.Contains(
            broker.UnsubscribeAttempts,
            attempt => attempt.Target == adapter.RequestChannel && !attempt.IsPattern);
        Assert.True(broker.DisposeCalled);
        Assert.True(adapter.IsClosed);
        Assert.Equal(0, adapter.PendingOperations.Count);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => pending.Task);
        await Assert.ThrowsAsync<ObjectDisposedException>(() => adapter.InitAsync());
    }

    [Fact]
    public void Factory_ValidatesClients_AndReturnsAdapterFactoryDelegate()
    {
        var pub = DispatchProxy.Create<IConnectionMultiplexer, TestMultiplexerDispatchProxy>();
        var sub = DispatchProxy.Create<IConnectionMultiplexer, TestMultiplexerDispatchProxy>();

        Func<SocketIoNamespace, IAdapter> factory = RedisClassicAdapterFactory.Create(pub, sub);
        Assert.NotNull(factory);
        Assert.Throws<ArgumentNullException>("pubClient", () => RedisClassicAdapterFactory.Create(null!, sub));
        Assert.Throws<ArgumentNullException>("subClient", () => RedisClassicAdapterFactory.Create(pub, null!));

        var options = new RedisClassicAdapterOptions
        {
            Key = "custom",
            RequestsTimeout = 42,
            PublishOnSpecificResponseChannel = true,
            TimeProvider = new ManualTimeProvider(),
        };
        Func<SocketIoNamespace, IAdapter> customFactory = RedisClassicAdapterFactory.Create(pub, sub, options);
        Assert.NotNull(customFactory);
        Assert.Throws<ArgumentNullException>(() => factory(null!));
    }

    private static RecordingRedisClassicAdapter CreateAdapter(
        FakeRedisClassicPubSub broker,
        RedisClassicAdapterOptions options,
        string namespaceName = "/")
    {
        return new RecordingRedisClassicAdapter(new FakeRedisNamespace(namespaceName), broker, options);
    }

    private static byte[] FixtureBytes(params string[] path)
    {
        JsonElement element = MsgPackFixture.Root;
        foreach (var segment in path)
        {
            element = element.GetProperty(segment);
        }

        return MsgPackFixture.HexBytes(element);
    }
}
