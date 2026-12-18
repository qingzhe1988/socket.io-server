using System.Collections.Concurrent;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.Adapters;

[Trait("Category", "Adapter")]
public sealed class InMemoryAdapterTests
{
    [Fact]
    public async Task AddAll_DeduplicatesRooms_AutoJoinsSocketIdRoom_AndMaintainsConsistentMaps()
    {
        var nsp = new FakeNamespace();
        nsp.AddSocket("s1");
        nsp.AddSocket("s2");
        var adapter = new InMemoryAdapter(nsp);

        Assert.Empty(adapter.Rooms);
        Assert.Empty(adapter.Sids);
        AssertSetEquals([], await adapter.AllRooms());

        await adapter.AddAll("s1", ["room1", "room2", "room1", "s1"]);

        AssertSetEquals(["s1", "room1", "room2"], adapter.Rooms.Keys);
        AssertSetEquals(["s1"], adapter.Rooms["s1"]);
        AssertSetEquals(["s1"], adapter.Rooms["room1"]);
        AssertSetEquals(["s1"], adapter.Rooms["room2"]);
        AssertSetEquals(["s1"], adapter.Sids.Keys);
        AssertSetEquals(["s1", "room1", "room2"], adapter.Sids["s1"]);
        AssertSetEquals(["s1", "room1", "room2"], await adapter.SocketRooms("s1") ?? throw new Xunit.Sdk.XunitException("Expected rooms."));

        await adapter.AddAll("s2", ["room1", "room1"]);
        await adapter.AddAll("s1", ["room1", "room1"]);

        AssertSetEquals(["s1", "s2"], adapter.Rooms["room1"]);
        AssertSetEquals(["s2"], adapter.Rooms["s2"]);
        AssertSetEquals(["s2", "room1"], adapter.Sids["s2"]);
        AssertSetEquals(["s1", "room1", "room2"], adapter.Sids["s1"]);
        AssertSetEquals(["s1", "room1", "room2", "s2"], await adapter.AllRooms());

        await adapter.AddAll("s3", Array.Empty<string>());
        AssertSetEquals(["s3"], adapter.Sids["s3"]);
        AssertSetEquals(["s3"], adapter.Rooms["s3"]);
    }

    [Fact]
    public async Task DelAndDelAll_UpdateMaps_PruneEmptyRooms_AndKeepSidEntryUntilDelAll()
    {
        var nsp = new FakeNamespace();
        nsp.AddSocket("s1");
        nsp.AddSocket("s2");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1", "room2"]);
        await adapter.AddAll("s2", ["room1"]);

        await adapter.Del("s1", "room1");

        AssertSetEquals(["s2"], adapter.Rooms["room1"]);
        AssertSetEquals(["s1", "room2"], adapter.Sids["s1"]);
        Assert.DoesNotContain("room1", await adapter.SocketRooms("s1") ?? EmptyRooms);

        await adapter.Del("s1", "s1");
        await adapter.Del("s1", "room2");

        Assert.DoesNotContain("room2", adapter.Rooms.Keys);
        Assert.DoesNotContain("s1", adapter.Rooms.Keys);
        Assert.NotNull(await adapter.SocketRooms("s1"));
        Assert.Empty(await adapter.SocketRooms("s1") ?? EmptyRooms);
        Assert.Contains("s1", adapter.Sids.Keys);

        await adapter.DelAll("s1");

        Assert.Null(await adapter.SocketRooms("s1"));
        Assert.DoesNotContain("s1", adapter.Sids.Keys);
        AssertSetEquals(["room1", "s2"], await adapter.AllRooms());

        await adapter.Del("unknown", "room1");
        await adapter.Del("unknown", "missing-room");
        await adapter.Del("s1", "missing-room");
        await adapter.DelAll("unknown");
        await adapter.DelAll("s1");

        AssertSetEquals(["room1", "s2"], await adapter.AllRooms());
        Assert.DoesNotContain("missing-room", adapter.Rooms.Keys);
        Assert.DoesNotContain("unknown", adapter.Sids.Keys);
    }

    [Fact]
    public async Task RoomsAndSids_AreReadOnlySnapshots_AndDoNotChangeWhenAdapterMutates()
    {
        var nsp = new FakeNamespace();
        nsp.AddSocket("s1");
        nsp.AddSocket("s2");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1"]);

        var roomsSnapshot = adapter.Rooms;
        var sidsSnapshot = adapter.Sids;
        var allRoomsSnapshot = await adapter.AllRooms();

        await adapter.AddAll("s2", ["room2"]);
        await adapter.AddAll("s1", ["extra"]);
        await adapter.Del("s1", "room1");

        AssertSetEquals(["s1", "room1"], roomsSnapshot.Keys);
        AssertSetEquals(["s1"], roomsSnapshot["room1"]);
        AssertSetEquals(["s1"], sidsSnapshot.Keys);
        AssertSetEquals(["s1", "room1"], sidsSnapshot["s1"]);
        AssertSetEquals(["s1", "room1"], allRoomsSnapshot);

        AssertSetEquals(["s1", "s2", "room2", "extra"], adapter.Rooms.Keys);
        AssertSetEquals(["s1", "extra"], adapter.Sids["s1"]);
        AssertSetEquals(["s2", "room2"], adapter.Sids["s2"]);
        AssertSetEquals(["s1", "s2", "room2", "extra"], await adapter.AllRooms());

        foreach (var pair in roomsSnapshot)
        {
            _ = pair.Key;
            foreach (var id in pair.Value)
            {
                Assert.False(string.IsNullOrEmpty(id));
            }
        }

        foreach (var pair in sidsSnapshot)
        {
            _ = pair.Key;
            foreach (var room in pair.Value)
            {
                Assert.False(string.IsNullOrEmpty(room));
            }
        }
    }

    [Fact]
    public async Task Sockets_MatchesRoomUnion_EDgeCasesUnknownRoomsAndNamespaceFilter()
    {
        var nsp = new FakeNamespace();
        nsp.AddSocket("s1");
        nsp.AddSocket("s2");
        nsp.AddSocket("s3");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1", "room2"]);
        await adapter.AddAll("s2", ["room1"]);
        await adapter.AddAll("s3", ["other"]);
        await adapter.AddAll("ghost", ["room1"]);

        AssertSetEquals(["s1", "s2", "s3"], await adapter.Sockets(Array.Empty<string>()));
        AssertSetEquals(["s1", "s2"], await adapter.Sockets(["room1"]));
        AssertSetEquals(["s1", "s2"], await adapter.Sockets(["room1", "room2"]));
        AssertSetEquals(["s1"], await adapter.Sockets(["room2"]));
        AssertSetEquals(["s1", "s2", "s3"], await adapter.Sockets(["room1", "other"]));
        Assert.Empty(await adapter.Sockets(["missing"]));
        AssertSetEquals(["s1", "s2"], await adapter.Sockets(["room1", "missing"]));
        Assert.DoesNotContain("ghost", await adapter.Sockets(["room1"]));
    }

    [Fact]
    public async Task Broadcast_DeliversExactlyOnceToMatches_ExcludesByRoomAndSocketId_AndPassesPacketThrough()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        var s2 = nsp.AddSocket("s2");
        var s3 = nsp.AddSocket("s3");
        var s4 = nsp.AddSocket("s4");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1", "room2"]);
        await adapter.AddAll("s2", ["room1"]);
        await adapter.AddAll("s3", ["room2"]);
        await adapter.AddAll("s4", ["other"]);

        var data = new object?[] { "event", "payload", new byte[] { 1, 2, 3 } };
        var packet = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", data);
        var flags = new BroadcastFlags
        {
            Volatile = true,
            Compress = true,
            Local = true,
            Broadcast = true,
            Binary = true,
            Timeout = 1234,
        };
        var options = new BroadcastOptions(["room1", "room2"], except: ["s2"], flags: flags);

        await adapter.Broadcast(packet, options);

        Assert.Single(s1.Deliveries);
        Assert.Single(s3.Deliveries);
        Assert.Empty(s2.Deliveries);
        Assert.Empty(s4.Deliveries);
        Assert.Same(packet, s1.Deliveries[0]);
        Assert.Same(data, s1.Deliveries[0].Data);
        Assert.Same(flags, options.Flags);

        await adapter.Broadcast(packet, new BroadcastOptions(rooms: Array.Empty<string>(), except: ["room2"]));

        Assert.Single(s2.Deliveries);
        Assert.Single(s4.Deliveries);
        Assert.Single(s1.Deliveries);
        Assert.Single(s3.Deliveries);

        await adapter.Broadcast(packet, new BroadcastOptions(["room1"], except: ["room1"]));
        Assert.Single(s2.Deliveries);

        await adapter.Broadcast(packet, new BroadcastOptions(["missing"]));
        Assert.Single(s2.Deliveries);

        await adapter.Broadcast(packet, new BroadcastOptions(["s4"]));
        Assert.Equal(2, s4.Deliveries.Count);
        Assert.Single(s3.Deliveries);
    }

    [Fact]
    public async Task BroadcastWithAck_DeliversSharedAckPacket_CountsClients_AndInvokesAckPerClient()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        var s2 = nsp.AddSocket("s2");
        var s3 = nsp.AddSocket("s3");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1"]);
        await adapter.AddAll("s2", ["room1"]);
        await adapter.AddAll("s3", ["other"]);

        var packet = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "with-ack", 1 });
        var counts = new List<int>();
        var responses = new List<object?[]>();
        Task Ack(object?[] args)
        {
            lock (responses)
            {
                responses.Add(args);
            }

            return Task.CompletedTask;
        }

        await adapter.BroadcastWithAck(
            packet,
            new BroadcastOptions(["room1", "room2"]),
            count => counts.Add(count),
            Ack);

        Assert.Equal([2], counts);
        Assert.Single(s1.AckDeliveries);
        Assert.Single(s2.AckDeliveries);
        Assert.Empty(s3.AckDeliveries);
        Assert.Same(s1.AckDeliveries[0].Packet, s2.AckDeliveries[0].Packet);
        var delivered = s1.AckDeliveries[0].Packet;
        Assert.NotNull(delivered.Id);
        Assert.Equal(packet.Type, delivered.Type);
        Assert.Equal(packet.Namespace, delivered.Namespace);
        Assert.Same(packet.Data, delivered.Data);
        AssertSetEquals(["ack:s1", "ack:s2"], responses.Select(r => (string?)r[0] ?? string.Empty));

        s1.ClearDeliveries();
        s2.ClearDeliveries();
        var explicitPacket = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", ["explicit"], 77);
        var explicitResponses = new List<object?[]>();
        await adapter.BroadcastWithAck(
            explicitPacket,
            new BroadcastOptions(["s1"]),
            _ => { },
            args =>
            {
                explicitResponses.Add(args);
                return Task.CompletedTask;
            });
        Assert.Single(s1.AckDeliveries);
        Assert.Same(explicitPacket, s1.AckDeliveries[0].Packet);
        Assert.Equal(77, s1.AckDeliveries[0].Packet.Id);
        Assert.Single(explicitResponses);

        await adapter.BroadcastWithAck(
            packet,
            new BroadcastOptions(["missing"]),
            count => counts.Add(count),
            _ => Task.CompletedTask);
        Assert.Equal([2, 0], counts);
    }

    [Fact]
    public async Task BroadcastWithAck_RespectsExceptAndFlags()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        var s2 = nsp.AddSocket("s2");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1"]);
        await adapter.AddAll("s2", ["room1"]);

        var counts = new List<int>();
        var ackCalls = 0;
        await adapter.BroadcastWithAck(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", ["evt"]),
            new BroadcastOptions(["room1"], except: ["s1"], flags: new BroadcastFlags { Volatile = true, Local = true, Timeout = 50 }),
            count => counts.Add(count),
            _ =>
            {
                Interlocked.Increment(ref ackCalls);
                return Task.CompletedTask;
            });

        Assert.Equal([1], counts);
        Assert.Empty(s1.AckDeliveries);
        Assert.Single(s2.AckDeliveries);
        Assert.Equal(1, ackCalls);
    }

    [Fact]
    public async Task FetchSockets_ReturnsLocalDescriptors_WithHandshakeRoomsDataAndLocalFlag()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        s1.Data["role"] = "local";
        var s2 = nsp.AddSocket("s2");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["roomLocal"]);
        await adapter.AddAll("s2", ["roomOther"]);

        var local = await adapter.FetchSockets(new BroadcastOptions(["roomLocal"]));
        var descriptor = Assert.Single(local);
        Assert.Equal("s1", descriptor.Id);
        Assert.True(descriptor.IsLocal);
        Assert.Same(s1.Handshake, descriptor.Handshake);
        Assert.Same(s1.Data, descriptor.Data);
        Assert.Equal("local", descriptor.Data["role"]?.GetValue<string>());
        AssertSetEquals(["s1", "roomLocal"], descriptor.Rooms);

        var all = await adapter.FetchSockets(new BroadcastOptions());
        Assert.Equal(2, all.Count);
        Assert.All(all, d => Assert.True(d.IsLocal));
        AssertSetEquals(["s1", "s2"], all.Select(d => d.Id));

        var excluded = await adapter.FetchSockets(new BroadcastOptions(["roomLocal"], except: ["s1"]));
        Assert.Empty(excluded);

        Assert.Empty(await adapter.FetchSockets(new BroadcastOptions(["missing"])));

        await adapter.AddAll("s1", ["later"]);
        Assert.DoesNotContain("later", descriptor.Rooms);
    }

    [Fact]
    public async Task AddSockets_JoinsMatchingSockets_UpdatesMaps_AndDeduplicatesRooms()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        var s2 = nsp.AddSocket("s2");
        var s3 = nsp.AddSocket("s3");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1"]);
        await adapter.AddAll("s2", ["room1"]);
        await adapter.AddAll("s3", ["other"]);

        await adapter.AddSockets(
            new BroadcastOptions(["room1"], except: ["s2"]),
            ["new1", "new1", "new2"]);

        Assert.Single(s1.JoinCalls);
        AssertSetEquals(["new1", "new2"], s1.JoinCalls[0]);
        Assert.Empty(s2.JoinCalls);
        Assert.Empty(s3.JoinCalls);
        AssertSetEquals(["s1", "room1", "new1", "new2"], await adapter.SocketRooms("s1") ?? EmptyRooms);
        AssertSetEquals(["s2", "room1"], await adapter.SocketRooms("s2") ?? EmptyRooms);
        AssertSetEquals(["s1"], adapter.Rooms["new1"]);
        AssertSetEquals(["s1"], adapter.Rooms["new2"]);
        AssertSetEquals(["new1", "new2"], s1.Rooms);

        await adapter.AddSockets(new BroadcastOptions(["missing"]), ["ignored"]);
        Assert.Single(s1.JoinCalls);
        Assert.DoesNotContain("ignored", adapter.Rooms.Keys);

        await adapter.AddSockets(new BroadcastOptions(["s3"]), ["from-id-room"]);
        AssertSetEquals(["other", "from-id-room", "s3"], await adapter.SocketRooms("s3") ?? EmptyRooms);
        AssertSetEquals(["s3"], adapter.Rooms["from-id-room"]);
    }

    [Fact]
    public async Task DelSockets_LeavesMatchingSockets_UpdatesMaps_AndPrunesEmptyRooms()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        var s2 = nsp.AddSocket("s2");
        var s3 = nsp.AddSocket("s3");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1", "room2"]);
        await adapter.AddAll("s2", ["room1", "room2"]);
        await adapter.AddAll("s3", ["other"]);

        await adapter.DelSockets(
            new BroadcastOptions(["room1"], except: ["s2"]),
            ["room1", "room1"]);

        Assert.Single(s1.LeaveCalls);
        Assert.Empty(s2.LeaveCalls);
        Assert.Empty(s3.LeaveCalls);
        Assert.DoesNotContain("room1", await adapter.SocketRooms("s1") ?? EmptyRooms);
        AssertSetEquals(["s1", "room2"], await adapter.SocketRooms("s1") ?? EmptyRooms);
        AssertSetEquals(["s2", "room1", "room2"], await adapter.SocketRooms("s2") ?? EmptyRooms);
        AssertSetEquals(["s2"], adapter.Rooms["room1"]);
        AssertSetEquals(["s1", "s2"], adapter.Rooms["room2"]);
        Assert.DoesNotContain("room1", s1.Rooms);

        await adapter.DelSockets(new BroadcastOptions(), ["room1", "room2"]);
        Assert.DoesNotContain("room1", adapter.Rooms.Keys);
        Assert.DoesNotContain("room2", adapter.Rooms.Keys);
        AssertSetEquals(["s1"], await adapter.SocketRooms("s1") ?? EmptyRooms);
        AssertSetEquals(["s2"], await adapter.SocketRooms("s2") ?? EmptyRooms);

        await adapter.DelSockets(new BroadcastOptions(["missing"]), ["room1"]);
        Assert.Single(s2.LeaveCalls);
        AssertSetEquals(["s3", "other"], await adapter.SocketRooms("s3") ?? EmptyRooms);
    }

    [Fact]
    public async Task DisconnectSockets_PassesCloseFlag_CleansUpRooms_AndMatchesFilters()
    {
        var nsp = new FakeNamespace();
        var s1 = nsp.AddSocket("s1");
        var s2 = nsp.AddSocket("s2");
        var s3 = nsp.AddSocket("s3");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1", "room2"]);
        await adapter.AddAll("s2", ["room1"]);
        await adapter.AddAll("s3", ["other"]);

        await adapter.DisconnectSockets(
            new BroadcastOptions(["room1"], except: ["s2"]),
            close: true);

        Assert.Equal([true], s1.DisconnectCalls);
        Assert.Empty(s2.DisconnectCalls);
        Assert.Empty(s3.DisconnectCalls);
        Assert.False(s1.Connected);
        Assert.Null(await adapter.SocketRooms("s1"));
        Assert.DoesNotContain("room2", adapter.Rooms.Keys);
        AssertSetEquals(["s2"], adapter.Rooms["room1"]);
        Assert.DoesNotContain("s1", adapter.Rooms.Keys);
        AssertSetEquals(["s2", "room1"], await adapter.SocketRooms("s2") ?? EmptyRooms);

        await adapter.DisconnectSockets(new BroadcastOptions(["room1"]), close: false);

        Assert.Equal([false], s2.DisconnectCalls);
        Assert.DoesNotContain("room1", adapter.Rooms.Keys);
        Assert.Null(await adapter.SocketRooms("s2"));

        await adapter.DisconnectSockets(new BroadcastOptions(["missing"]), close: true);
        Assert.Empty(s3.DisconnectCalls);
        AssertSetEquals(["s3", "other"], await adapter.SocketRooms("s3") ?? EmptyRooms);
    }

    [Fact]
    public async Task ServerCount_AllRooms_InitClose_TimeProvider_AndServerSideEmit()
    {
        var nsp = new FakeNamespace();
        var socket = nsp.AddSocket("s1");
        var timeProvider = new FixedTimeProvider();
        var adapter = new InMemoryAdapter(nsp, timeProvider);

        Assert.Same(timeProvider, adapter.TimeProvider);
        await adapter.InitAsync();
        Assert.Equal(1, await adapter.ServerCountAsync());
        Assert.Equal(1, await adapter.ServerCountAsync());

        await adapter.AddAll("s1", ["room1"]);
        var allBefore = await adapter.AllRooms();
        await adapter.AddAll("s1", ["room2"]);
        AssertSetEquals(["s1", "room1"], allBefore);
        AssertSetEquals(["s1", "room1", "room2"], await adapter.AllRooms());

        await adapter.ServerSideEmit(new ServerSideEmitPacket("ping", ["no-ack", 1]));
        var results = new List<SocketIoServerSideEmitResult>();
        await adapter.ServerSideEmit(new ServerSideEmitPacket("ping", ["with-ack"], result =>
        {
            results.Add(result);
            return Task.CompletedTask;
        }));
        var result = Assert.Single(results);
        Assert.True(result.IsSuccess);
        Assert.Null(result.Error);
        Assert.Empty(result.Responses);
        Assert.Empty(socket.Deliveries);
        Assert.Empty(socket.AckDeliveries);

        await adapter.CloseAsync();
        await adapter.CloseAsync();
        Assert.Equal(1, await adapter.ServerCountAsync());
    }

    [Fact]
    public async Task UnknownSocketAndRoomOperations_AreSafeNoOps()
    {
        var nsp = new FakeNamespace();
        var socket = nsp.AddSocket("s1");
        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s1", ["room1"]);

        Assert.Null(await adapter.SocketRooms("missing"));
        await adapter.Del("missing", "room1");
        await adapter.Del("s1", "missing");
        await adapter.DelAll("missing");
        await adapter.AddSockets(new BroadcastOptions(["missing"]), ["room2"]);
        await adapter.DelSockets(new BroadcastOptions(["missing"]), ["room1"]);
        await adapter.DisconnectSockets(new BroadcastOptions(["missing"]), true);
        await adapter.Broadcast(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", ["evt"]),
            new BroadcastOptions(["missing"]));
        var counts = new List<int>();
        await adapter.BroadcastWithAck(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", ["evt"]),
            new BroadcastOptions(["missing"]),
            count => counts.Add(count),
            _ => Task.CompletedTask);

        Assert.Equal([0], counts);
        Assert.Empty(await adapter.Sockets(["missing"]));
        Assert.Empty(await adapter.FetchSockets(new BroadcastOptions(["missing"])));
        AssertSetEquals(["s1", "room1"], await adapter.AllRooms());
        AssertSetEquals(["s1", "room1"], await adapter.SocketRooms("s1") ?? EmptyRooms);
        Assert.Empty(socket.Deliveries);
        Assert.Empty(socket.AckDeliveries);
        Assert.Empty(socket.DisconnectCalls);
        Assert.Empty(socket.JoinCalls);
        Assert.Empty(socket.LeaveCalls);
    }

    [Fact]
    public async Task Operations_HonorPreCanceledCancellationToken()
    {
        var nsp = new FakeNamespace();
        nsp.AddSocket("s1");
        var adapter = new InMemoryAdapter(nsp);
        using var cts = new CancellationTokenSource();
        cts.Cancel();
        var token = cts.Token;
        var packet = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", ["evt"]);
        var options = new BroadcastOptions();

        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.InitAsync(token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.CloseAsync(token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.AddAll("s1", ["room1"], token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.Del("s1", "room1", token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.DelAll("s1", token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.Broadcast(packet, options, token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.BroadcastWithAck(packet, options, null, _ => Task.CompletedTask, token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.Sockets([], token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.SocketRooms("s1", token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.FetchSockets(options, token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.AddSockets(options, ["room1"], token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.DelSockets(options, ["room1"], token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.DisconnectSockets(options, true, token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.ServerSideEmit(new ServerSideEmitPacket("ping", []), token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.ServerCountAsync(token));
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => adapter.AllRooms(token));
    }

    [Fact]
    public async Task Snapshots_CanBeEnumeratedWhileAdapterMutates()
    {
        var nsp = new FakeNamespace();
        for (var i = 0; i < 8; i++)
        {
            nsp.AddSocket($"s{i}");
        }

        var adapter = new InMemoryAdapter(nsp);
        await adapter.AddAll("s0", ["base"]);
        var capturedRooms = adapter.Rooms;
        var capturedSids = adapter.Sids;

        var writer = Task.Run(async () =>
        {
            for (var iteration = 0; iteration < 250; iteration++)
            {
                for (var i = 0; i < 8; i++)
                {
                    var id = $"s{i}";
                    await adapter.AddAll(id, ["shared", $"own-{i}", $"iter-{iteration % 5}"]);
                    if (iteration % 2 == 0)
                    {
                        await adapter.Del(id, "shared");
                    }

                    if (iteration % 3 == 0)
                    {
                        await adapter.DelAll(id);
                    }

                    if (iteration % 7 == 0)
                    {
                        await adapter.Sockets(["shared", $"own-{i}"]);
                        await adapter.FetchSockets(new BroadcastOptions(["shared"]));
                        await adapter.AllRooms();
                    }
                }
            }
        });

        var reader = Task.Run(async () =>
        {
            for (var iteration = 0; iteration < 300; iteration++)
            {
                foreach (var (room, ids) in capturedRooms)
                {
                    _ = room;
                    foreach (var id in ids)
                    {
                        Assert.False(string.IsNullOrEmpty(id));
                    }
                }

                foreach (var (id, rooms) in capturedSids)
                {
                    _ = id;
                    foreach (var room in rooms)
                    {
                        Assert.False(string.IsNullOrEmpty(room));
                    }
                }

                foreach (var (room, ids) in adapter.Rooms)
                {
                    _ = room;
                    foreach (var id in ids)
                    {
                        Assert.False(string.IsNullOrEmpty(id));
                    }
                }

                foreach (var (id, rooms) in adapter.Sids)
                {
                    _ = id;
                    foreach (var room in rooms)
                    {
                        Assert.False(string.IsNullOrEmpty(room));
                    }
                }

                foreach (var room in await adapter.AllRooms())
                {
                    Assert.False(string.IsNullOrEmpty(room));
                }

                await Task.Yield();
            }
        });

        await Task.WhenAll(writer, reader);

        AssertSetEquals(["s0"], capturedRooms["base"]);
        AssertSetEquals(["s0", "base"], capturedSids["s0"]);
    }

    [Fact]
    public async Task ConcurrentJoinLeaveBroadcastFetch_LeavesConsistentFinalState()
    {
        var nsp = new FakeNamespace();
        const int socketCount = 8;
        for (var i = 0; i < socketCount; i++)
        {
            nsp.AddSocket($"s{i}");
        }

        var adapter = new InMemoryAdapter(nsp);
        var packet = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", ["concurrent"]);

        var tasks = Enumerable.Range(0, socketCount).Select(index => Task.Run(async () =>
        {
            var id = $"s{index}";
            for (var iteration = 0; iteration < 40; iteration++)
            {
                await adapter.AddAll(id, ["room-a", "room-b", $"own-{index}"]);
                await adapter.FetchSockets(new BroadcastOptions(["room-a"]));
                _ = await adapter.Sockets(["room-a", "room-b"]);
                await adapter.Broadcast(
                    packet,
                    new BroadcastOptions(["room-a", "room-b"], except: [id], flags: new BroadcastFlags { Local = true }));
                if (iteration % 2 == 0)
                {
                    await adapter.Del(id, "room-a");
                }

                if (iteration % 5 == 0)
                {
                    await adapter.DelAll(id);
                }
            }

            await adapter.DelAll(id);
            await adapter.AddAll(id, ["final"]);
        })).ToArray();

        var observer = Task.Run(async () =>
        {
            for (var iteration = 0; iteration < 200; iteration++)
            {
                _ = adapter.Rooms.Count;
                _ = adapter.Sids.Count;
                _ = await adapter.AllRooms();
                _ = await adapter.FetchSockets(new BroadcastOptions(["room-a"]));
                await Task.Yield();
            }
        });

        await Task.WhenAll(tasks.Append(observer));

        for (var i = 0; i < socketCount; i++)
        {
            var id = $"s{i}";
            AssertSetEquals([id, "final"], await adapter.SocketRooms(id) ?? EmptyRooms);
            AssertSetEquals([id], adapter.Rooms[id]);
            AssertSetEquals([id, "final"], adapter.Sids[id]);
        }

        AssertSetEquals(Enumerable.Range(0, socketCount).Select(i => $"s{i}"), adapter.Rooms["final"]);
        AssertSetEquals(
            Enumerable.Range(0, socketCount).Select(i => $"s{i}").Append("final"),
            await adapter.AllRooms());
        Assert.Equal(socketCount, (await adapter.Sockets(["final"])).Count);
        Assert.Equal(socketCount, (await adapter.FetchSockets(new BroadcastOptions(["final"]))).Count);

        var before = new int[socketCount];
        for (var i = 0; i < socketCount; i++)
        {
            before[i] = ((FakeLocalSocket)nsp.Sockets[$"s{i}"]).Deliveries.Count;
        }

        await adapter.Broadcast(packet, new BroadcastOptions(["final"], except: ["s0"]));

        for (var i = 0; i < socketCount; i++)
        {
            var socket = (FakeLocalSocket)nsp.Sockets[$"s{i}"];
            Assert.Equal(before[i] + (i == 0 ? 0 : 1), socket.Deliveries.Count);
        }
    }

    private static readonly IReadOnlySet<string> EmptyRooms = new HashSet<string>(StringComparer.Ordinal);

    private static void AssertSetEquals(IEnumerable<string> expected, IEnumerable<string> actual)
    {
        var expectedSorted = expected.OrderBy(x => x, StringComparer.Ordinal).ToArray();
        var actualSorted = actual.OrderBy(x => x, StringComparer.Ordinal).ToArray();
        Assert.Equal(expectedSorted, actualSorted);
    }

    private sealed class FixedTimeProvider : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => new(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
    }

    private sealed class FakeNamespace : IAdapterNamespace
    {
        private readonly ConcurrentDictionary<string, IAdapterLocalSocket> _sockets = new(StringComparer.Ordinal);

        public string Name { get; init; } = "/";

        public IReadOnlyDictionary<string, IAdapterLocalSocket> Sockets => _sockets;

        public FakeLocalSocket AddSocket(string id)
        {
            var socket = new FakeLocalSocket(id);
            _sockets[id] = socket;
            return socket;
        }

        public void RemoveSocket(string id) => _sockets.TryRemove(id, out _);
    }

    private sealed class FakeLocalSocket : IAdapterLocalSocket
    {
        private readonly object _gate = new();
        private readonly HashSet<string> _rooms = new(StringComparer.Ordinal);
        private readonly List<AdapterBroadcastPacket> _deliveries = new();
        private readonly List<AckDelivery> _ackDeliveries = new();
        private readonly List<IReadOnlyCollection<string>> _joinCalls = new();
        private readonly List<IReadOnlyCollection<string>> _leaveCalls = new();
        private readonly List<bool> _disconnectCalls = new();
        private volatile bool _connected = true;

        public FakeLocalSocket(string id)
        {
            Id = id;
            Handshake = new SocketIoHandshake
            {
                Address = "127.0.0.1",
                Issued = 1_700_000_000_000,
                Url = $"/socket.io/?id={id}",
                Secure = false,
                Xdomain = false,
                Auth = new JsonObject { ["token"] = "abc" },
                Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase) { ["host"] = "localhost" },
                Query = new Dictionary<string, string>(StringComparer.Ordinal) { ["EIO"] = "4" },
            };
            Data = new JsonObject { ["id"] = id };
        }

        public string Id { get; }

        public SocketIoHandshake Handshake { get; }

        public IReadOnlySet<string> Rooms
        {
            get
            {
                lock (_gate)
                {
                    return new HashSet<string>(_rooms, StringComparer.Ordinal);
                }
            }
        }

        public JsonObject Data { get; }

        public bool Connected => _connected;

        public bool AutoAck { get; set; } = true;

        public IReadOnlyList<AdapterBroadcastPacket> Deliveries
        {
            get
            {
                lock (_gate)
                {
                    return _deliveries.ToArray();
                }
            }
        }

        public IReadOnlyList<AckDelivery> AckDeliveries
        {
            get
            {
                lock (_gate)
                {
                    return _ackDeliveries.ToArray();
                }
            }
        }

        public IReadOnlyList<IReadOnlyCollection<string>> JoinCalls
        {
            get
            {
                lock (_gate)
                {
                    return _joinCalls.ToArray();
                }
            }
        }

        public IReadOnlyList<IReadOnlyCollection<string>> LeaveCalls
        {
            get
            {
                lock (_gate)
                {
                    return _leaveCalls.ToArray();
                }
            }
        }

        public IReadOnlyList<bool> DisconnectCalls
        {
            get
            {
                lock (_gate)
                {
                    return _disconnectCalls.ToArray();
                }
            }
        }

        public Task DeliverAsync(AdapterBroadcastPacket packet, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _deliveries.Add(packet);
            }

            return Task.CompletedTask;
        }

        public Task DeliverWithAckAsync(
            AdapterBroadcastPacket packet,
            Func<object?[], Task> ack,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _ackDeliveries.Add(new AckDelivery(packet, ack));
            }

            return AutoAck ? ack(new object?[] { $"ack:{Id}" }) : Task.CompletedTask;
        }

        public Task DisconnectAsync(bool close, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _disconnectCalls.Add(close);
            }

            _connected = false;
            return Task.CompletedTask;
        }

        public Task JoinAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _joinCalls.Add(rooms.ToArray());
                foreach (var room in rooms)
                {
                    _rooms.Add(room);
                }
            }

            return Task.CompletedTask;
        }

        public Task LeaveAsync(IReadOnlyCollection<string> rooms, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _leaveCalls.Add(rooms.ToArray());
                foreach (var room in rooms)
                {
                    _rooms.Remove(room);
                }
            }

            return Task.CompletedTask;
        }

        public void ClearDeliveries()
        {
            lock (_gate)
            {
                _deliveries.Clear();
                _ackDeliveries.Clear();
            }
        }
    }

    private sealed record AckDelivery(AdapterBroadcastPacket Packet, Func<object?[], Task> Ack);
}
