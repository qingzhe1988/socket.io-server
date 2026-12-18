using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.MsgPack;
using Queeny.Registry.Protocol.Redis;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.MsgPack;
using Xunit;
using MsgPackCodec = Queeny.Registry.Protocol.MsgPack.MsgPack;

namespace Queeny.Registry.Protocol.Tests.Redis;

[Trait("Category", "RedisRequests")]
public sealed class RedisClassicAdapterRequestsTests
{
    [Fact]
    public async Task Broadcast_Outbound_PublishesNodeFixtureMsgpack_SingleAndMultiRoom_LocalFlagBypassesPublish()
    {
        var harness = await Harness.CreateAsync();
        var socket = await harness.AddSocketAsync("s1", new[] { "s1", "room1" });
        var packet = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "hello", "world" });

        var singleOptions = new BroadcastOptions(
            new[] { "room1" },
            new[] { "sid2" },
            new BroadcastFlags { Timeout = 5000 });
        await harness.Adapter.Broadcast(packet, singleOptions);

        var single = Assert.Single(harness.Broker.Published);
        Assert.Equal("socket.io#/#room1#", single.Channel);
        AssertMsgPackPayloadMatchesFixture(
            single.Payload,
            harness.Adapter.Uid,
            null,
            "broadcastPayload",
            "singleRoom",
            "payload");
        var localDelivery = Assert.Single(socket.Deliveries);
        Assert.Equal(SocketIoPacketType.Event, localDelivery.Type);
        Assert.Equal("/", localDelivery.Namespace);
        Assert.Equal(new object?[] { "hello", "world" }, localDelivery.Data);

        var beforeMulti = harness.Broker.Published.Count;
        var multiOptions = new BroadcastOptions(
            new[] { "room1", "room2" },
            new[] { "sid2", "sid2", "sid3" },
            new BroadcastFlags { Compress = false, Local = false, Timeout = 1000 });
        await harness.Adapter.Broadcast(packet, multiOptions);

        var multiMessages = harness.Broker.Published.Skip(beforeMulti).ToArray();
        var multi = Assert.Single(multiMessages);
        Assert.Equal("socket.io#/#", multi.Channel);
        AssertMsgPackPayloadMatchesFixture(
            multi.Payload,
            harness.Adapter.Uid,
            null,
            "broadcastPayload",
            "multiRoomDedupedExcept",
            "payload");
        Assert.Equal(2, socket.Deliveries.Count);

        var beforeLocal = harness.Broker.Published.Count;
        var localOptions = new BroadcastOptions(
            Array.Empty<string>(),
            Array.Empty<string>(),
            new BroadcastFlags { Local = true });
        await harness.Adapter.Broadcast(packet, localOptions);

        Assert.Equal(beforeLocal, harness.Broker.Published.Count);
        Assert.Equal(3, socket.Deliveries.Count);
    }

    [Fact]
    public async Task Broadcast_Inbound_DeliversLocallyWithRawOptsAndIgnoresSelfNamespaceUnknownRoomMalformed()
    {
        var harness = await Harness.CreateAsync();
        var room1 = await harness.AddSocketAsync("s1", new[] { "s1", "room1" });
        var room2 = await harness.AddSocketAsync("s2", new[] { "s2", "room2" });

        var packet = new BroadcastPacket(2, new object?[] { "hello", "world" }, "/", null);
        var payload = new MsgPayload(
            "PEER01",
            packet,
            new RawOpts(new[] { "room1" }, Array.Empty<string>(), null)).Encode();
        await harness.Broker.PeerPublishAsync(harness.Adapter.Channel + "room1#", payload);

        var delivery = Assert.Single(room1.Deliveries);
        Assert.Equal(SocketIoPacketType.Event, delivery.Type);
        Assert.Equal("/", delivery.Namespace);
        Assert.Equal(new object?[] { "hello", "world" }, delivery.Data);
        Assert.Empty(room2.Deliveries);

        var selfPayload = new MsgPayload(
            harness.Adapter.Uid,
            packet,
            new RawOpts(new[] { "room1" }, Array.Empty<string>(), null)).Encode();
        await harness.Broker.PeerPublishAsync(harness.Adapter.Channel + "room1#", selfPayload);
        await harness.Broker.PeerPublishAsync(harness.Adapter.Channel + "unknown#", payload);
        await harness.Broker.PeerPublishAsync(harness.Adapter.Channel + "room1#", new byte[] { 0xc1 });
        Assert.Single(room1.Deliveries);
    }

    [Fact]
    public async Task LegacyHandlers_Type0AllRoomsFetchAndLegacyJoinLeaveDisconnect_PublishNodeResponses()
    {
        var harness = await Harness.CreateAsync();
        var socket = await harness.AddSocketAsync(
            "sidPeer",
            new[] { "sidPeer", "roomA" },
            new JsonObject { ["role"] = "peer", ["n"] = 2 });

        await AssertRequestResponseMatchesFixtureAsync(harness, "0", "request", "response");

        // ALL_ROOMS response depends on local room key order.
        var beforeRooms = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "1", "request"));
        var allRoomsMessage = Assert.Single(harness.Broker.Published.Skip(beforeRooms));
        Assert.Equal(harness.Adapter.ResponseChannel, allRoomsMessage.Channel);
        Assert.Equal(
            FixtureHex("requestTypes", "1", "response"),
            Encoding.UTF8.GetString(allRoomsMessage.Payload));

        // REMOTE_FETCH response shape + handshake sanitization.
        var beforeFetch = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "5", "request"));
        var fetchMessage = Assert.Single(harness.Broker.Published.Skip(beforeFetch));
        Assert.Equal(harness.Adapter.ResponseChannel, fetchMessage.Channel);
        var fetchText = Encoding.UTF8.GetString(fetchMessage.Payload);
        Assert.DoesNotContain("sessionStore", fetchText, StringComparison.Ordinal);
        var fetchResponse = RedisResponseEnvelope.DecodeJson(fetchMessage.Payload);
        Assert.Equal(RedisRequestType.RemoteFetch, fetchResponse.Type);
        Assert.Equal("REQ000", fetchResponse.RequestId);
        var fetchSocket = Assert.Single(fetchResponse.Sockets!);
        Assert.Equal("sidPeer", fetchSocket.Id);
        Assert.Equal(new[] { "sidPeer", "roomA" }, fetchSocket.Rooms);
        Assert.Equal("peer.example", fetchSocket.Handshake.Headers["host"]);
        Assert.Equal("https://client.example", fetchSocket.Handshake.Headers["origin"]);
        Assert.Equal("127.0.0.1", fetchSocket.Handshake.Address);
        Assert.True(fetchSocket.Handshake.Xdomain);
        Assert.False(fetchSocket.Handshake.Secure);
        Assert.Equal(1_790_000_000_000L, fetchSocket.Handshake.Issued);
        Assert.Equal("/socket.io/?EIO=4&transport=websocket", fetchSocket.Handshake.Url);
        Assert.Equal("4", fetchSocket.Handshake.Query["EIO"]);
        Assert.Equal("websocket", fetchSocket.Handshake.Query["transport"]);
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["token"] = "peer-token" },
            fetchSocket.Handshake.Auth));
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["role"] = "peer", ["n"] = 2L },
            fetchSocket.Data));
        Assert.DoesNotContain("sessionStore", fetchSocket.Handshake.ToValue().Keys);

        // Legacy join.
        var beforeJoin = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "2", "legacyRequest"));
        var joinMessage = Assert.Single(harness.Broker.Published.Skip(beforeJoin));
        Assert.Equal(harness.Adapter.ResponseChannel, joinMessage.Channel);
        Assert.Equal(FixtureHex("requestTypes", "2", "legacyResponse"), Encoding.UTF8.GetString(joinMessage.Payload));
        Assert.Contains(socket.JoinCalls, call => call.SequenceEqual(new[] { "legacyRoom" }));
        Assert.Contains("legacyRoom", socket.Rooms);
        Assert.Contains("legacyRoom", harness.Adapter.Sids["sidPeer"]);

        // Legacy leave.
        var beforeLeave = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "3", "legacyRequest"));
        var leaveMessage = Assert.Single(harness.Broker.Published.Skip(beforeLeave));
        Assert.Equal(FixtureHex("requestTypes", "3", "legacyResponse"), Encoding.UTF8.GetString(leaveMessage.Payload));
        Assert.Contains(socket.LeaveCalls, call => call.SequenceEqual(new[] { "legacyRoom" }));
        Assert.DoesNotContain("legacyRoom", socket.Rooms);

        // Legacy disconnect with close flag.
        var beforeDisconnect = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "4", "legacyRequest"));
        var disconnectMessage = Assert.Single(harness.Broker.Published.Skip(beforeDisconnect));
        Assert.Equal(FixtureHex("requestTypes", "4", "legacyResponse"), Encoding.UTF8.GetString(disconnectMessage.Payload));
        Assert.Equal(new[] { false }, socket.DisconnectCalls);
        Assert.False(socket.Connected);

        // Legacy request for an unknown sid gets no response.
        var beforeMissing = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            RedisRequestEnvelope.RemoteJoinLegacy("EXTERNAL", "REQ404", "missing", "roomX").EncodeJson());
        Assert.Equal(beforeMissing, harness.Broker.Published.Count);
    }

    private static async Task AssertRequestResponseMatchesFixtureAsync(
        Harness harness,
        string type,
        string requestEntry,
        string responseEntry)
    {
        var before = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", type, requestEntry));
        var message = Assert.Single(harness.Broker.Published.Skip(before));
        Assert.Equal(harness.Adapter.ResponseChannel, message.Channel);
        Assert.Equal(
            FixtureHex("requestTypes", type, responseEntry),
            Encoding.UTF8.GetString(message.Payload));
    }

    [Fact]
    public async Task ModernRemoteJoinLeaveDisconnect_OutboundPublishesFixtureJson_AppliesLocally_IncludingFilters()
    {
        var harness = await Harness.CreateAsync();
        var s1 = await harness.AddSocketAsync("s1", new[] { "s1", "roomA" });
        var s2 = await harness.AddSocketAsync("s2", new[] { "s2", "roomA", "s2keep" });

        var beforeJoin = harness.Broker.Published.Count;
        await harness.Adapter.AddSockets(
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>()),
            new[] { "roomB" });
        var joinMessages = harness.Broker.Published.Skip(beforeJoin).ToArray();
        var joinMessage = Assert.Single(joinMessages);
        Assert.Equal(harness.Adapter.RequestChannel, joinMessage.Channel);
        var joinEnvelope = RedisRequestEnvelope.DecodeWire(joinMessage.Payload);
        AssertJsonPayloadMatchesFixture(
            joinMessage.Payload,
            harness.Adapter.Uid,
            joinEnvelope.RequestId,
            "requestTypes",
            "2",
            "modernRequest");
        Assert.Contains(s1.JoinCalls, call => call.SequenceEqual(new[] { "roomB" }));
        Assert.Contains(s2.JoinCalls, call => call.SequenceEqual(new[] { "roomB" }));

        // Incoming modern join with except filter applies only to matching local sockets.
        var beforeIncomingJoin = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            RedisRequestEnvelope.RemoteJoinModern(
                "EXTERNAL",
                new RawOpts(new[] { "roomA" }, new[] { "s2" }, null),
                new[] { "roomFiltered" }).EncodeJson());
        Assert.Equal(beforeIncomingJoin, harness.Broker.Published.Count);
        Assert.Contains("roomFiltered", s1.Rooms);
        Assert.DoesNotContain("roomFiltered", s2.Rooms);

        var beforeLeave = harness.Broker.Published.Count;
        await harness.Adapter.DelSockets(
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>()),
            new[] { "roomB" });
        var leaveMessage = Assert.Single(harness.Broker.Published.Skip(beforeLeave));
        var leaveEnvelope = RedisRequestEnvelope.DecodeWire(leaveMessage.Payload);
        AssertJsonPayloadMatchesFixture(
            leaveMessage.Payload,
            harness.Adapter.Uid,
            leaveEnvelope.RequestId,
            "requestTypes",
            "3",
            "modernRequest");
        Assert.Contains(s1.LeaveCalls, call => call.SequenceEqual(new[] { "roomB" }));
        Assert.Contains(s2.LeaveCalls, call => call.SequenceEqual(new[] { "roomB" }));

        await s2.JoinAsync(new[] { "roomFiltered" });
        var beforeIncomingLeave = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            RedisRequestEnvelope.RemoteLeaveModern(
                "EXTERNAL",
                new RawOpts(new[] { "roomA" }, new[] { "s2" }, null),
                new[] { "roomFiltered" }).EncodeJson());
        Assert.Equal(beforeIncomingLeave, harness.Broker.Published.Count);
        Assert.DoesNotContain("roomFiltered", s1.Rooms);
        Assert.Contains("roomFiltered", s2.Rooms);

        var beforeDisconnect = harness.Broker.Published.Count;
        await harness.Adapter.DisconnectSockets(new BroadcastOptions(new[] { "roomA" }), close: true);
        var disconnectMessage = Assert.Single(harness.Broker.Published.Skip(beforeDisconnect));
        var disconnectEnvelope = RedisRequestEnvelope.DecodeWire(disconnectMessage.Payload);
        AssertJsonPayloadMatchesFixture(
            disconnectMessage.Payload,
            harness.Adapter.Uid,
            disconnectEnvelope.RequestId,
            "requestTypes",
            "4",
            "modernRequest");
        Assert.Equal(new[] { true }, s1.DisconnectCalls);
        Assert.Equal(new[] { true }, s2.DisconnectCalls);

        var localHarness = await Harness.CreateAsync();
        var localSocket = await localHarness.AddSocketAsync("local", new[] { "local", "roomA" });
        var localBefore = localHarness.Broker.Published.Count;
        var localFlags = new BroadcastFlags { Local = true };
        await localHarness.Adapter.AddSockets(
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>(), localFlags),
            new[] { "roomB" });
        await localHarness.Adapter.DelSockets(
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>(), localFlags),
            new[] { "roomB" });
        await localHarness.Adapter.DisconnectSockets(
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>(), localFlags),
            close: false);
        Assert.Equal(localBefore, localHarness.Broker.Published.Count);
        Assert.Contains(localSocket.JoinCalls, call => call.SequenceEqual(new[] { "roomB" }));
        Assert.Contains(localSocket.LeaveCalls, call => call.SequenceEqual(new[] { "roomB" }));
        Assert.Equal(new[] { false }, localSocket.DisconnectCalls);
    }

    [Fact]
    public async Task BroadcastWithAck_Outbound_PublishesFixtureType7_HonorsExplicitId_SelfIgnores_CollectsCallbacks_CleansOnTimeout()
    {
        var harness = await Harness.CreateAsync();
        var socket = await harness.AddSocketAsync("s1", new[] { "s1", "roomA" });

        var counts = new List<int>();
        var acks = new List<object?[]>();
        var explicitPacket = new AdapterBroadcastPacket(
            SocketIoPacketType.Event,
            "/",
            new object?[] { "ack-event", "arg" },
            id: 42);
        var options = new BroadcastOptions(
            new[] { "roomA" },
            Array.Empty<string>(),
            new BroadcastFlags { Timeout = 60 });
        await harness.Adapter.BroadcastWithAck(
            explicitPacket,
            options,
            count => counts.Add(count),
            args =>
            {
                acks.Add(args);
                return Task.CompletedTask;
            });

        var requestMessage = Assert.Single(harness.Broker.Published);
        Assert.Equal(harness.Adapter.RequestChannel, requestMessage.Channel);
        var requestEnvelope = RedisRequestEnvelope.DecodeWire(requestMessage.Payload);
        Assert.Equal(RedisRequestType.Broadcast, requestEnvelope.Type);
        Assert.Equal(42, requestEnvelope.Packet!.Id);
        Assert.Equal("roomA", Assert.Single(requestEnvelope.Opts!.Rooms));
        Assert.Equal(60L, requestEnvelope.Opts.Flags!["timeout"]);
        Assert.Equal(new[] { 1 }, counts);
        var localAck = Assert.Single(socket.AckDeliveries);
        Assert.Equal(42, localAck.Packet.Id);
        Assert.Equal(1, harness.Adapter.PendingOperations.Count);

        var requestId = requestEnvelope.RequestId!;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastClientCount(requestId, 2).EncodeJson());
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastAck(requestId, "ack-value").EncodeMsgPack());
        await localAck.Ack(new object?[] { "local-ack" });

        Assert.Equal(new[] { 1, 2 }, counts);
        Assert.Equal(2, acks.Count);
        Assert.True(ProtocolValue.DeepEquals(new object?[] { "ack-value" }, acks[0]));
        Assert.True(ProtocolValue.DeepEquals(new object?[] { "local-ack" }, acks[1]));

        harness.Time.AdvanceMilliseconds(60);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastClientCount(requestId, 9).EncodeJson());
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastAck(requestId, "late").EncodeMsgPack());
        Assert.Equal(new[] { 1, 2 }, counts);
        Assert.Equal(2, acks.Count);

        var fixtureHarness = await Harness.CreateAsync();
        await fixtureHarness.AddSocketAsync("s1", new[] { "s1", "roomA" });
        await fixtureHarness.Adapter.BroadcastWithAck(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "ack-event", "arg" }),
            options,
            null,
            _ => Task.CompletedTask);
        var fixtureRequest = Assert.Single(fixtureHarness.Broker.Published);
        var fixtureEnvelope = RedisRequestEnvelope.DecodeWire(fixtureRequest.Payload);
        AssertMsgPackPayloadMatchesFixture(
            fixtureRequest.Payload,
            fixtureHarness.Adapter.Uid,
            fixtureEnvelope.RequestId,
            "requestTypes",
            "7",
            "request");
        fixtureHarness.Time.AdvanceMilliseconds(60);
        Assert.Equal(0, fixtureHarness.Adapter.PendingOperations.Count);
    }

    [Fact]
    public async Task BroadcastWithAck_InboundType7_PublishesType8AndType9_PerResponseChannelOption()
    {
        foreach (var specific in new[] { false, true })
        {
            var harness = await Harness.CreateAsync(specificResponseChannel: specific);
            var socket = await harness.AddSocketAsync("sidPeer", new[] { "sidPeer", "roomA" });
            var before = harness.Broker.Published.Count;
            await harness.Broker.PeerPublishAsync(
                harness.Adapter.RequestChannel,
                FixtureBytes("requestTypes", "7", "request"));
            var responses = harness.Broker.Published.Skip(before).ToArray();
            var countMessage = Assert.Single(responses);
            var expectedChannel = specific
                ? harness.Adapter.ResponseChannel + "UID000#"
                : harness.Adapter.ResponseChannel;
            Assert.Equal(expectedChannel, countMessage.Channel);
            Assert.Equal(
                FixtureHex("requestTypes", "8", "response"),
                Encoding.UTF8.GetString(countMessage.Payload));

            var ackDelivery = Assert.Single(socket.AckDeliveries);
            Assert.Equal(SocketIoPacketType.Event, ackDelivery.Packet.Type);
            Assert.Equal(new object?[] { "ack-event", "arg" }, ackDelivery.Packet.Data);
            Assert.Equal("/", ackDelivery.Packet.Namespace);
            await ackDelivery.Ack(new object?[] { "ack-value" });

            var ackMessage = harness.Broker.Published.Skip(before).Skip(1).Single();
            Assert.Equal(expectedChannel, ackMessage.Channel);
            AssertMsgPackPayloadMatchesFixture(
                ackMessage.Payload,
                string.Empty,
                null,
                "requestTypes",
                "9",
                "response");
        }
    }

    [Fact]
    public async Task BroadcastOperator_WithRedisAdapter_AggregatesClientCountAndAcks_PartialTimeoutCleansPending()
    {
        var harness = await Harness.CreateAsync();
        var socket = await harness.AddSocketAsync("s1", new[] { "s1", "roomA" });
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);

        var successTask = new BroadcastOperator(
                harness.Adapter,
                new[] { "roomA" },
                exceptRooms: null,
                new BroadcastFlags { Timeout = 100 })
            .EmitWithAckAsync("broadcast-all", new object?[] { "q" });
        Assert.False(successTask.IsCompleted);
        var requestMessage = Assert.Single(harness.Broker.Published);
        var requestId = RedisRequestEnvelope.DecodeWire(requestMessage.Payload).RequestId!;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastClientCount(requestId, 1).EncodeJson());
        await socket.AckDeliveries[0].Ack(new object?[] { "local-ack" });
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastAck(requestId, "remote-ack").EncodeMsgPack());
        var success = await successTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(success.IsSuccess);
        Assert.Equal(2, success.ResponseCount);
        Assert.Contains(success.Responses, response =>
            ProtocolValue.DeepEquals(new object?[] { "local-ack" }, response));
        Assert.Contains(success.Responses, response =>
            ProtocolValue.DeepEquals(new object?[] { "remote-ack" }, response));
        harness.Time.AdvanceMilliseconds(100);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        var timeoutHarness = await Harness.CreateAsync();
        var timeoutSocket = await timeoutHarness.AddSocketAsync("s1", new[] { "s1", "roomA" });
        timeoutHarness.Broker.SeedPeerSubscriber(timeoutHarness.Adapter.RequestChannel);
        var timeoutTask = new BroadcastOperator(
                timeoutHarness.Adapter,
                new[] { "roomA" },
                exceptRooms: null,
                new BroadcastFlags { Timeout = 100 })
            .EmitWithAckAsync("broadcast-partial", Array.Empty<object?>());
        var timeoutRequestId = RedisRequestEnvelope
            .DecodeWire(timeoutHarness.Broker.Published[0].Payload).RequestId!;
        await timeoutHarness.Broker.PeerPublishAsync(
            timeoutHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastClientCount(timeoutRequestId, 1).EncodeJson());
        await timeoutSocket.AckDeliveries[0].Ack(new object?[] { "local-ack" });
        Assert.False(timeoutTask.IsCompleted);

        timeoutHarness.Time.AdvanceMilliseconds(100);
        var timedOut = await timeoutTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(timedOut.TimedOut);
        Assert.Equal("operation has timed out", timedOut.Error);
        Assert.Equal(1, timedOut.ResponseCount);
        Assert.True(ProtocolValue.DeepEquals(new object?[] { "local-ack" }, timedOut.Responses[0]));
        Assert.Equal(0, timeoutHarness.Adapter.PendingOperations.Count);

        await timeoutHarness.Broker.PeerPublishAsync(
            timeoutHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.BroadcastAck(timeoutRequestId, "late").EncodeMsgPack());
        Assert.Equal(1, timedOut.ResponseCount);
    }

    [Fact]
    public async Task ServerSideEmit_OutboundNoAckAndWithAck_MatchesFixture_AcceptsSharedOrSpecificResponses_TimeoutCleanup()
    {
        var harness = await Harness.CreateAsync();
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);

        await harness.Adapter.ServerSideEmit(new ServerSideEmitPacket("hello", new object?[] { "world" }));
        var noAckMessage = Assert.Single(harness.Broker.Published);
        Assert.Equal(harness.Adapter.RequestChannel, noAckMessage.Channel);
        AssertJsonPayloadMatchesFixture(
            noAckMessage.Payload,
            harness.Adapter.Uid,
            null,
            "requestTypes",
            "6",
            "noAckRequest");
        Assert.Empty(harness.Namespace.DispatchCalls);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        var beforeAck = harness.Broker.Published.Count;
        var results = new List<SocketIoServerSideEmitResult>();
        await harness.Adapter.ServerSideEmit(new ServerSideEmitPacket(
            "ping",
            new object?[] { "value" },
            result =>
            {
                results.Add(result);
                return Task.CompletedTask;
            }));
        var withAckMessage = Assert.Single(harness.Broker.Published.Skip(beforeAck));
        var requestEnvelope = RedisRequestEnvelope.DecodeWire(withAckMessage.Payload);
        AssertJsonPayloadMatchesFixture(
            withAckMessage.Payload,
            harness.Adapter.Uid,
            requestEnvelope.RequestId,
            "requestTypes",
            "6",
            "withAckRequest");
        Assert.Equal(1, harness.Adapter.PendingOperations.Count);

        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.ServerSideEmitAck(requestEnvelope.RequestId!, "pong1").EncodeJson());
        Assert.Empty(results);
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.SpecificResponseChannel,
            RedisResponseEnvelope.ServerSideEmitAck(requestEnvelope.RequestId!, "pong2").EncodeJson());
        var result = Assert.Single(results);
        Assert.True(result.IsSuccess);
        Assert.Equal(new object?[] { "pong1", "pong2" }, result.Responses);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        // publishOnSpecificResponseChannel=true still accepts type6 responses on the shared channel.
        var specificHarness = await Harness.CreateAsync(specificResponseChannel: true);
        specificHarness.Broker.SeedPeerSubscriber(specificHarness.Adapter.RequestChannel);
        var specificResults = new List<SocketIoServerSideEmitResult>();
        await specificHarness.Adapter.ServerSideEmit(new ServerSideEmitPacket(
            "ping",
            new object?[] { "value" },
            value =>
            {
                specificResults.Add(value);
                return Task.CompletedTask;
            }));
        var specificRequest = RedisRequestEnvelope.DecodeWire(Assert.Single(specificHarness.Broker.Published).Payload);
        await specificHarness.Broker.PeerPublishAsync(
            specificHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.ServerSideEmitAck(specificRequest.RequestId!, "shared-pong").EncodeJson());
        var specificResult = Assert.Single(specificResults);
        Assert.True(specificResult.IsSuccess);
        Assert.Equal(new object?[] { "shared-pong" }, specificResult.Responses);

        // Timeout preserves partial responses, cleans pending, and ignores late responses.
        var time = new ManualTimeProvider();
        var timeoutHarness = await Harness.CreateAsync(requestsTimeout: 70, time: time);
        timeoutHarness.Broker.SeedPeerSubscriber(timeoutHarness.Adapter.RequestChannel);
        timeoutHarness.Broker.SeedPeerSubscriber(timeoutHarness.Adapter.RequestChannel);
        var timeoutResults = new List<SocketIoServerSideEmitResult>();
        await timeoutHarness.Adapter.ServerSideEmit(new ServerSideEmitPacket(
            "ping",
            new object?[] { "value" },
            value =>
            {
                timeoutResults.Add(value);
                return Task.CompletedTask;
            }));
        var timeoutRequestId = RedisRequestEnvelope
            .DecodeWire(timeoutHarness.Broker.Published[^1].Payload).RequestId!;
        await timeoutHarness.Broker.PeerPublishAsync(
            timeoutHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.ServerSideEmitAck(timeoutRequestId, "ok").EncodeJson());
        time.AdvanceMilliseconds(69);
        Assert.Empty(timeoutResults);
        time.AdvanceMilliseconds(1);
        var timeoutResult = Assert.Single(timeoutResults);
        Assert.False(timeoutResult.IsSuccess);
        Assert.Equal("timeout reached: only 1 responses received out of 2", timeoutResult.Error);
        Assert.Equal(new object?[] { "ok" }, timeoutResult.Responses);
        Assert.Equal(0, timeoutHarness.Adapter.PendingOperations.Count);
        await timeoutHarness.Broker.PeerPublishAsync(
            timeoutHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.ServerSideEmitAck(timeoutRequestId, "late").EncodeJson());
        Assert.Single(timeoutResults);

        // Zero peers: immediate empty success, no publish, no timer.
        var zeroHarness = await Harness.CreateAsync();
        var zeroResults = new List<SocketIoServerSideEmitResult>();
        await zeroHarness.Adapter.ServerSideEmit(new ServerSideEmitPacket(
            "ping",
            new object?[] { "value" },
            value =>
            {
                zeroResults.Add(value);
                return Task.CompletedTask;
            }));
        var zeroResult = Assert.Single(zeroResults);
        Assert.True(zeroResult.IsSuccess);
        Assert.Empty(zeroResult.Responses);
        Assert.Empty(zeroHarness.Broker.Published);
        Assert.Equal(0, zeroHarness.Adapter.PendingOperations.Count);
    }

    [Fact]
    public async Task ServerSideEmit_Inbound_DispatchesTarget_AckResponseAlwaysShared_IgnoresSelfUid_AndMalformedData()
    {
        var harness = await Harness.CreateAsync(specificResponseChannel: true);
        harness.Namespace.DispatchHandler = (eventName, args, ack, _) =>
        {
            if (eventName == "ping" && ack is not null)
            {
                return Task.WhenAll(ack("pong"), ack("duplicate"));
            }

            return Task.CompletedTask;
        };

        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "6", "noAckRequest"));
        var noAckCall = Assert.Single(harness.Namespace.DispatchCalls);
        Assert.Equal("hello", noAckCall.EventName);
        Assert.False(noAckCall.HasAck);
        Assert.Equal(new object?[] { "world" }, noAckCall.Args);
        Assert.Empty(harness.Broker.Published);

        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "6", "withAckRequest"));
        Assert.Equal(2, harness.Namespace.DispatchCalls.Count);
        var withAckCall = harness.Namespace.DispatchCalls[1];
        Assert.Equal("ping", withAckCall.EventName);
        Assert.True(withAckCall.HasAck);
        Assert.Equal(new object?[] { "value" }, withAckCall.Args);
        var response = Assert.Single(harness.Broker.Published);
        Assert.Equal(harness.Adapter.ResponseChannel, response.Channel);
        Assert.Equal(FixtureHex("requestTypes", "6", "ackResponse"), Encoding.UTF8.GetString(response.Payload));

        // Self-uid requests are ignored.
        var beforeSelf = harness.Namespace.DispatchCalls.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            RedisRequestEnvelope.ServerSideEmit(
                harness.Adapter.Uid,
                new object?[] { "ping", "value" },
                "REQ999").EncodeJson());
        Assert.Equal(beforeSelf, harness.Namespace.DispatchCalls.Count);
        Assert.Single(harness.Broker.Published);

        // Malformed empty data array is ignored safely.
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            RedisRequestEnvelope.ServerSideEmit(
                "EXTERNAL",
                Array.Empty<object?>(),
                "REQ888").EncodeJson());
        Assert.Equal(beforeSelf, harness.Namespace.DispatchCalls.Count);
        Assert.Single(harness.Broker.Published);
    }

    [Fact]
    public async Task FetchSockets_Outbound_LocalPlusRemote_MapsDescriptorAndSanitizesHandshake_TimeoutCleanup()
    {
        var harness = await Harness.CreateAsync();
        var local = await harness.AddSocketAsync(
            "localS",
            new[] { "localS", "roomLocal" },
            new JsonObject { ["role"] = "local", ["n"] = 1 });
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);

        var fetchTask = harness.Adapter.FetchSockets(new BroadcastOptions());
        Assert.False(fetchTask.IsCompleted);
        var requestMessage = Assert.Single(harness.Broker.Published);
        Assert.Equal(harness.Adapter.RequestChannel, requestMessage.Channel);
        var requestEnvelope = RedisRequestEnvelope.DecodeWire(requestMessage.Payload);
        AssertJsonPayloadMatchesFixture(
            requestMessage.Payload,
            harness.Adapter.Uid,
            requestEnvelope.RequestId,
            "requestTypes",
            "5",
            "request");
        Assert.Equal(1, harness.Adapter.PendingOperations.Count);

        var fixtureResponse = RedisResponseEnvelope.DecodeJson(
            FixtureBytes("requestTypes", "5", "response"));
        var peerResponse = RedisResponseEnvelope
            .FetchSockets(requestEnvelope.RequestId!, fixtureResponse.Sockets!)
            .EncodeJson();
        await harness.Broker.PeerPublishAsync(harness.Adapter.ResponseChannel, peerResponse);

        var descriptors = await fetchTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(2, descriptors.Count);
        Assert.True(descriptors[0].IsLocal);
        Assert.Equal("localS", descriptors[0].Id);
        Assert.False(descriptors[1].IsLocal);
        var remote = descriptors[1];
        Assert.Equal("sidPeer", remote.Id);
        Assert.Equal("127.0.0.1", remote.Handshake.Address);
        Assert.Equal("peer.example", remote.Handshake.Headers["host"]);
        Assert.Equal("https://client.example", remote.Handshake.Headers["origin"]);
        Assert.True(remote.Handshake.Xdomain);
        Assert.False(remote.Handshake.Secure);
        Assert.Equal(1_790_000_000_000L, remote.Handshake.Issued);
        Assert.Equal("/socket.io/?EIO=4&transport=websocket", remote.Handshake.Url);
        Assert.Equal("4", remote.Handshake.Query["EIO"]);
        Assert.Equal("websocket", remote.Handshake.Query["transport"]);
        Assert.Equal(new HashSet<string>(new[] { "sidPeer", "roomA" }, StringComparer.Ordinal), remote.Rooms.ToHashSet());
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["token"] = "peer-token" },
            ProtocolValue.FromJsonObject(remote.Handshake.Auth)));
        Assert.True(ProtocolValue.DeepEquals(
            new Dictionary<string, object?> { ["role"] = "peer", ["n"] = 2L },
            ProtocolValue.FromJsonObject(remote.Data)));
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        // Late duplicate response is ignored.
        await harness.Broker.PeerPublishAsync(harness.Adapter.ResponseChannel, peerResponse);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        // Local flag bypasses Redis entirely.
        var publishedBeforeLocal = harness.Broker.Published.Count;
        var numSubBeforeLocal = harness.Broker.NumSubQueries.Count;
        var localOnly = await harness.Adapter.FetchSockets(new BroadcastOptions(
            Array.Empty<string>(),
            Array.Empty<string>(),
            new BroadcastFlags { Local = true }));
        var localOnlyDescriptor = Assert.Single(localOnly);
        Assert.True(localOnlyDescriptor.IsLocal);
        Assert.Equal("localS", localOnlyDescriptor.Id);
        Assert.Equal(publishedBeforeLocal, harness.Broker.Published.Count);
        Assert.Equal(numSubBeforeLocal, harness.Broker.NumSubQueries.Count);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        // Timeout with fake clock cleans pending and ignores late responses.
        var time = new ManualTimeProvider();
        var timeoutHarness = await Harness.CreateAsync(requestsTimeout: 70, time: time);
        await timeoutHarness.AddSocketAsync("localS", new[] { "localS" });
        timeoutHarness.Broker.SeedPeerSubscriber(timeoutHarness.Adapter.RequestChannel);
        var timeoutTask = timeoutHarness.Adapter.FetchSockets(new BroadcastOptions());
        var timeoutRequestId = RedisRequestEnvelope
            .DecodeWire(timeoutHarness.Broker.Published[0].Payload).RequestId!;
        Assert.Equal(1, timeoutHarness.Adapter.PendingOperations.Count);
        time.AdvanceMilliseconds(70);
        var timeout = await Assert.ThrowsAsync<TimeoutException>(
            () => timeoutTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("timeout reached while waiting for fetchSockets response", timeout.Message, StringComparison.Ordinal);
        Assert.Equal(0, timeoutHarness.Adapter.PendingOperations.Count);
        await timeoutHarness.Broker.PeerPublishAsync(
            timeoutHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.FetchSockets(timeoutRequestId, fixtureResponse.Sockets!).EncodeJson());
        Assert.True(timeoutTask.IsFaulted);
    }

    [Fact]
    public async Task AllRooms_Outbound_UnionsLocalAndRemote_HandlesLocalOnlyAndTimeoutCleanup()
    {
        var harness = await Harness.CreateAsync();
        await harness.AddSocketAsync("s1", new[] { "s1", "localRoom" });
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);

        var allRoomsTask = harness.Adapter.AllRooms();
        Assert.False(allRoomsTask.IsCompleted);
        var requestMessage = Assert.Single(harness.Broker.Published);
        var requestEnvelope = RedisRequestEnvelope.DecodeWire(requestMessage.Payload);
        AssertJsonPayloadMatchesFixture(
            requestMessage.Payload,
            harness.Adapter.Uid,
            requestEnvelope.RequestId,
            "requestTypes",
            "1",
            "request");
        Assert.Equal(1, harness.Adapter.PendingOperations.Count);

        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.AllRooms(requestEnvelope.RequestId!, new[] { "roomA", "roomB" }).EncodeJson());
        var rooms = await allRoomsTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(
            new HashSet<string>(new[] { "s1", "localRoom", "roomA", "roomB" }, StringComparer.Ordinal),
            rooms.ToHashSet(StringComparer.Ordinal));
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        var localOnlyHarness = await Harness.CreateAsync();
        await localOnlyHarness.AddSocketAsync("s1", new[] { "s1", "localRoom" });
        var localRooms = await localOnlyHarness.Adapter.AllRooms();
        Assert.Equal(
            new HashSet<string>(new[] { "s1", "localRoom" }, StringComparer.Ordinal),
            localRooms.ToHashSet(StringComparer.Ordinal));
        Assert.Empty(localOnlyHarness.Broker.Published);
        Assert.Contains(localOnlyHarness.Adapter.RequestChannel, localOnlyHarness.Broker.NumSubQueries);

        var time = new ManualTimeProvider();
        var timeoutHarness = await Harness.CreateAsync(requestsTimeout: 70, time: time);
        await timeoutHarness.AddSocketAsync("s1", new[] { "s1" });
        timeoutHarness.Broker.SeedPeerSubscriber(timeoutHarness.Adapter.RequestChannel);
        var timeoutTask = timeoutHarness.Adapter.AllRooms();
        var timeoutRequestId = RedisRequestEnvelope
            .DecodeWire(timeoutHarness.Broker.Published[0].Payload).RequestId!;
        time.AdvanceMilliseconds(70);
        var timeout = await Assert.ThrowsAsync<TimeoutException>(
            () => timeoutTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("timeout reached while waiting for allRooms response", timeout.Message, StringComparison.Ordinal);
        Assert.Equal(0, timeoutHarness.Adapter.PendingOperations.Count);
        await timeoutHarness.Broker.PeerPublishAsync(
            timeoutHarness.Adapter.ResponseChannel,
            RedisResponseEnvelope.AllRooms(timeoutRequestId, new[] { "late" }).EncodeJson());
        Assert.True(timeoutTask.IsFaulted);
    }

    [Fact]
    public async Task ResponseChannels_OptionSpecific_AppliesToAllResponsesExceptType6_AndAcceptsSpecificInboundResponses()
    {
        foreach (var specific in new[] { false, true })
        {
            var harness = await Harness.CreateAsync(specificResponseChannel: specific);
            await harness.AddSocketAsync("sidPeer", new[] { "sidPeer", "roomA" });
            var expectedChannel = specific
                ? harness.Adapter.ResponseChannel + "UID000#"
                : harness.Adapter.ResponseChannel;

            foreach (var type in new[] { "0", "1", "5" })
            {
                var before = harness.Broker.Published.Count;
                await harness.Broker.PeerPublishAsync(
                    harness.Adapter.RequestChannel,
                    FixtureBytes("requestTypes", type, "request"));
                var response = Assert.Single(harness.Broker.Published.Skip(before));
                Assert.Equal(expectedChannel, response.Channel);
            }

            var beforeLegacy = harness.Broker.Published.Count;
            await harness.Broker.PeerPublishAsync(
                harness.Adapter.RequestChannel,
                FixtureBytes("requestTypes", "2", "legacyRequest"));
            var legacyResponse = Assert.Single(harness.Broker.Published.Skip(beforeLegacy));
            Assert.Equal(expectedChannel, legacyResponse.Channel);
        }

        var specificHarness = await Harness.CreateAsync(specificResponseChannel: true);
        var socket = await specificHarness.AddSocketAsync("s1", new[] { "s1", "roomA" });
        var acks = new List<object?[]>();
        await specificHarness.Adapter.BroadcastWithAck(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "ev" }),
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>(), new BroadcastFlags { Timeout = 60 }),
            null,
            args =>
            {
                acks.Add(args);
                return Task.CompletedTask;
            });
        var requestId = RedisRequestEnvelope
            .DecodeWire(specificHarness.Broker.Published[0].Payload).RequestId!;
        await specificHarness.Broker.PeerPublishAsync(
            specificHarness.Adapter.SpecificResponseChannel,
            RedisResponseEnvelope.BroadcastAck(requestId, "specific-ack").EncodeMsgPack());
        var ackResponse = Assert.Single(acks);
        Assert.True(ProtocolValue.DeepEquals(new object?[] { "specific-ack" }, ackResponse));

        specificHarness.Broker.SeedPeerSubscriber(specificHarness.Adapter.RequestChannel);
        var allRoomsTask = specificHarness.Adapter.AllRooms();
        var allRoomsRequestId = RedisRequestEnvelope
            .DecodeWire(specificHarness.Broker.Published.Skip(1).First().Payload).RequestId!;
        await specificHarness.Broker.PeerPublishAsync(
            specificHarness.Adapter.SpecificResponseChannel,
            RedisResponseEnvelope.AllRooms(allRoomsRequestId, new[] { "remoteSpecific" }).EncodeJson());
        var rooms = await allRoomsTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Contains("remoteSpecific", rooms);
    }

    [Fact]
    public async Task MalformedRequestsAndResponses_AreRejectedSafely_WithoutCorruptingPendingState()
    {
        var harness = await Harness.CreateAsync();
        await harness.AddSocketAsync("sidPeer", new[] { "sidPeer", "roomA" });

        var malformedRequests = new[]
        {
            Encoding.UTF8.GetBytes("{not-json"),
            new byte[] { 0xc1 },
            new byte[] { 0x82 },
            Encoding.UTF8.GetBytes("{\"uid\":\"X\",\"type\":99,\"requestId\":\"R\"}"),
            Encoding.UTF8.GetBytes("{\"uid\":\"X\",\"type\":1}"),
            Array.Empty<byte>(),
        };
        foreach (var payload in malformedRequests)
        {
            await harness.Broker.PeerPublishAsync(harness.Adapter.RequestChannel, payload);
        }

        Assert.Empty(harness.Broker.Published);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        var beforeValid = harness.Broker.Published.Count;
        await harness.Broker.PeerPublishAsync(
            harness.Adapter.RequestChannel,
            FixtureBytes("requestTypes", "1", "request"));
        var validResponse = Assert.Single(harness.Broker.Published.Skip(beforeValid));
        Assert.Equal(FixtureHex("requestTypes", "1", "response"), Encoding.UTF8.GetString(validResponse.Payload));

        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);
        var allRoomsTask = harness.Adapter.AllRooms();
        var requestId = RedisRequestEnvelope.DecodeWire(harness.Broker.Published[^1].Payload).RequestId!;
        var malformedResponses = new[]
        {
            Encoding.UTF8.GetBytes("{broken"),
            new byte[] { 0xc1 },
            Encoding.UTF8.GetBytes("{\"requestId\":\"" + requestId + "\"}"),
            Encoding.UTF8.GetBytes("{\"requestId\":\"unknown\",\"rooms\":[\"x\"]}"),
        };
        foreach (var payload in malformedResponses)
        {
            await harness.Broker.PeerPublishAsync(harness.Adapter.ResponseChannel, payload);
        }

        Assert.False(allRoomsTask.IsCompleted);
        Assert.Equal(1, harness.Adapter.PendingOperations.Count);

        await harness.Broker.PeerPublishAsync(
            harness.Adapter.ResponseChannel,
            RedisResponseEnvelope.AllRooms(requestId, new[] { "ok" }).EncodeJson());
        var rooms = await allRoomsTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Contains("ok", rooms);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);
    }

    [Fact]
    public async Task PendingOperations_CleanupOnClose_FailsFetchAllRoomsServerSideEmitAndAckRequests_AndIgnoresLateResponses()
    {
        var time = new ManualTimeProvider();
        var harness = await Harness.CreateAsync(requestsTimeout: 5_000, time: time);
        var socket = await harness.AddSocketAsync("s1", new[] { "s1", "roomA" });
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);

        var fetchTask = harness.Adapter.FetchSockets(new BroadcastOptions());
        var allRoomsTask = harness.Adapter.AllRooms();
        var emitResults = new List<SocketIoServerSideEmitResult>();
        await harness.Adapter.ServerSideEmit(new ServerSideEmitPacket(
            "ping",
            new object?[] { "value" },
            result =>
            {
                emitResults.Add(result);
                return Task.CompletedTask;
            }));
        var ackCounts = new List<int>();
        await harness.Adapter.BroadcastWithAck(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "ev" }),
            new BroadcastOptions(new[] { "roomA" }, Array.Empty<string>(), new BroadcastFlags { Timeout = 5_000 }),
            ackCounts.Add,
            _ => Task.CompletedTask);
        Assert.Equal(4, harness.Adapter.PendingOperations.Count);

        await harness.Adapter.CloseAsync();

        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => fetchTask.WaitAsync(TimeSpan.FromSeconds(5)));
        await Assert.ThrowsAsync<ObjectDisposedException>(
            () => allRoomsTask.WaitAsync(TimeSpan.FromSeconds(5)));
        var emitResult = Assert.Single(emitResults);
        Assert.False(emitResult.IsSuccess);
        Assert.False(string.IsNullOrWhiteSpace(emitResult.Error));
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        time.AdvanceMilliseconds(10_000);
        Assert.Single(emitResults);
        Assert.True(fetchTask.IsFaulted);
        Assert.True(allRoomsTask.IsFaulted);
        Assert.Single(socket.AckDeliveries);
    }

    [Fact]
    public async Task ConnectionFailure_FailsPendingOperations_AndRestoresAfterReconnect()
    {
        var harness = await Harness.CreateAsync();
        await harness.AddSocketAsync("s1", new[] { "s1" });
        harness.Broker.SeedPeerSubscriber(harness.Adapter.RequestChannel);
        var fetchTask = harness.Adapter.FetchSockets(new BroadcastOptions());
        Assert.Equal(1, harness.Adapter.PendingOperations.Count);

        harness.Broker.RaiseConnectionFailed(new InvalidOperationException("redis down"));

        var failure = await Assert.ThrowsAsync<RedisClassicConnectionException>(
            () => fetchTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Contains("redis down", failure.Message, StringComparison.Ordinal);
        Assert.Equal(0, harness.Adapter.PendingOperations.Count);

        harness.Broker.RaiseConnectionRestored();
        await harness.Adapter.ReconnectTask;
        Assert.Equal(2, await harness.Adapter.ServerCountAsync());
    }

    private static void AssertJsonPayloadMatchesFixture(
        byte[] payload,
        string uid,
        string? requestId,
        params string[] path)
    {
        var entry = FixtureEntry(path);
        var expected = entry.GetProperty("text").GetString();
        var text = Encoding.UTF8.GetString(payload);
        text = text.Replace($"\"uid\":\"{uid}\"", "\"uid\":\"UID000\"", StringComparison.Ordinal);
        if (requestId is not null)
        {
            text = text.Replace($"\"requestId\":\"{requestId}\"", "\"requestId\":\"REQ000\"", StringComparison.Ordinal);
        }

        Assert.Equal(expected, text);
    }

    private static void AssertMsgPackPayloadMatchesFixture(
        byte[] payload,
        string uid,
        string? requestId,
        params string[] path)
    {
        var entry = FixtureEntry(path);
        var normalized = NormalizeMsgPack(payload, uid, requestId);
        Assert.Equal(MsgPackFixture.HexBytes(entry), normalized);
    }

    private static byte[] NormalizeMsgPack(byte[] payload, string uid, string? requestId)
    {
        var value = MsgPackCodec.Decode(payload);
        NormalizeMsgPackValue(value, uid, requestId);
        return MsgPackCodec.Encode(value);
    }

    private static void NormalizeMsgPackValue(object? value, string uid, string? requestId)
    {
        switch (value)
        {
            case object?[] array:
                if (array.Length == 3 && array[0] is string arrayUid && arrayUid == uid)
                {
                    array[0] = "UID000";
                }

                foreach (var item in array)
                {
                    NormalizeMsgPackValue(item, uid, requestId);
                }

                break;
            case Dictionary<string, object?> map:
                if (map.TryGetValue("uid", out var uidValue)
                    && uidValue is string uidText
                    && uidText == uid)
                {
                    map["uid"] = "UID000";
                }

                if (requestId is not null
                    && map.TryGetValue("requestId", out var requestIdValue)
                    && requestIdValue is string requestIdText
                    && requestIdText == requestId)
                {
                    map["requestId"] = "REQ000";
                }

                foreach (var pair in map.ToArray())
                {
                    NormalizeMsgPackValue(pair.Value, uid, requestId);
                }

                break;
        }
    }

    private static JsonElement FixtureEntry(params string[] path)
    {
        var element = MsgPackFixture.Root;
        foreach (var segment in path)
        {
            element = element.GetProperty(segment);
        }

        return element;
    }

    private static byte[] FixtureBytes(params string[] path) =>
        MsgPackFixture.HexBytes(FixtureEntry(path));

    private static string FixtureHex(params string[] path) =>
        Encoding.UTF8.GetString(FixtureBytes(path));

    private sealed class Harness
    {
        private Harness(
            RedisRequestTestNamespace @namespace,
            FakeRedisClassicPubSub broker,
            ManualTimeProvider time,
            RedisClassicAdapter adapter)
        {
            Namespace = @namespace;
            Broker = broker;
            Time = time;
            Adapter = adapter;
        }

        public RedisRequestTestNamespace Namespace { get; }

        public FakeRedisClassicPubSub Broker { get; }

        public ManualTimeProvider Time { get; }

        public RedisClassicAdapter Adapter { get; }

        public static async Task<Harness> CreateAsync(
            string namespaceName = "/",
            int requestsTimeout = 5_000,
            bool specificResponseChannel = false,
            string key = "socket.io",
            ManualTimeProvider? time = null)
        {
            var resolvedTime = time ?? new ManualTimeProvider();
            var @namespace = new RedisRequestTestNamespace(namespaceName);
            var broker = new FakeRedisClassicPubSub();
            var options = new RedisClassicAdapterOptions
            {
                Key = key,
                RequestsTimeout = requestsTimeout,
                PublishOnSpecificResponseChannel = specificResponseChannel,
                TimeProvider = resolvedTime,
            };
            var adapter = new RedisClassicAdapter(@namespace, broker, options);
            await adapter.InitAsync();
            return new Harness(@namespace, broker, resolvedTime, adapter);
        }

        public async Task<FakeRedisLocalSocket> AddSocketAsync(
            string id,
            IReadOnlyCollection<string> rooms,
            JsonObject? data = null,
            SocketIoHandshake? handshake = null)
        {
            var socket = new FakeRedisLocalSocket(id, handshake, data)
            {
                Adapter = Adapter,
            };
            Namespace.AddSocket(socket);
            await socket.JoinAsync(rooms);
            return socket;
        }
    }
}
