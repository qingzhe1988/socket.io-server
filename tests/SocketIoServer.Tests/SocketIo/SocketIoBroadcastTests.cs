using System.Collections;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoBroadcast")]
public sealed class SocketIoBroadcastTests
{
    [Fact]
    public async Task Broadcast_RoomExceptAndDedupe_TargetOverlappingSocketsExactlyOnce()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        var s3 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync(new[] { "r1", "r2" });
        await s2.Socket.JoinAsync("r1");
        await s3.Socket.JoinAsync("r2");

        var nsp = cluster.Server.Sockets;

        Assert.True(await nsp.To("r1").To("r2").EmitAsync("ev", new object?[] { "x" }));
        AssertReceived(s1, "2[\"ev\",\"x\"]");
        AssertReceived(s2, "2[\"ev\",\"x\"]");
        AssertReceived(s3, "2[\"ev\",\"x\"]");
        ClearMessages(s1, s2, s3);

        Assert.True(await nsp.In("r1").Except(s2.Socket.Id).EmitAsync("r1-only", new object?[] { 1 }));
        AssertReceived(s1, "2[\"r1-only\",1]");
        AssertNone(s2, s3);
        ClearMessages(s1, s2, s3);

        Assert.True(await nsp.Except("r2").EmitAsync("no-r2", new object?[] { 2 }));
        AssertReceived(s2, "2[\"no-r2\",2]");
        AssertNone(s1, s3);
        ClearMessages(s1, s2, s3);

        Assert.True(await nsp.In("r2").To("r2").EmitAsync("dedupe", new object?[] { 3 }));
        AssertReceived(s1, "2[\"dedupe\",3]");
        AssertReceived(s3, "2[\"dedupe\",3]");
        AssertNone(s2);
    }

    [Fact]
    public async Task Broadcast_EmitReturnsTrueEvenWithZeroRecipients_AndReservedNamesThrow()
    {
        await using var cluster = Cluster.Create();
        var nsp = cluster.Server.Sockets;

        Assert.True(await nsp.To("nobody").EmitAsync("ret-broadcast", new object?[] { "x" }));
        Assert.True(await nsp.To("nobody").Local().EmitAsync("ret-local", Array.Empty<object?>()));

        var s1 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("room-x");
        Assert.True(await nsp.To("room-x").EmitAsync("ret", new object?[] { "y" }));
        AssertReceived(s1, "2[\"ret\",\"y\"]");
        ClearMessages(s1);

        var error = await Assert.ThrowsAsync<ArgumentException>(
            () => nsp.To("room-x").EmitAsync("connect", Array.Empty<object?>()));
        Assert.Equal("\"connect\" is a reserved event name", error.Message);
        Assert.Empty(MessagePackets(s1));
    }

    [Fact]
    public async Task BroadcastAck_AllRecipientsRespond_CollectsResponsesAndCleansTimersAndPending()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        var s3 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync(new[] { "r1", "r2" });
        await s2.Socket.JoinAsync("r1");
        await s3.Socket.JoinAsync("r2");
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var task = cluster.Server.Sockets
            .To("r1")
            .To("r2")
            .Timeout(300)
            .EmitWithAckAsync("broadcast-all", new object?[] { "q" });

        Assert.False(task.IsCompleted);
        Assert.Equal(baselineTimers + 1, cluster.Time.ActiveTimerCount);

        var id1 = EventAckId(s1);
        var id2 = EventAckId(s2);
        var id3 = EventAckId(s3);
        Assert.Equal(id1, id2);
        Assert.Equal(id2, id3);
        Assert.Equal(1, PendingAckCount(s1.Socket));
        Assert.Equal(1, PendingAckCount(s2.Socket));
        Assert.Equal(1, PendingAckCount(s3.Socket));
        ClearMessages(s1, s2, s3);

        await s1.Connection.ReceivePacketAsync(Message($"3{id1}[\"ok\"]"));
        Assert.False(task.IsCompleted);
        Assert.Equal(0, PendingAckCount(s1.Socket));
        await s2.Connection.ReceivePacketAsync(Message($"3{id2}[\"ok\"]"));
        Assert.False(task.IsCompleted);
        await s3.Connection.ReceivePacketAsync(Message($"3{id3}[\"ok\"]"));

        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.IsSuccess);
        Assert.False(result.TimedOut);
        Assert.Null(result.Error);
        Assert.Equal(3, result.ResponseCount);
        Assert.All(result.Responses, response => Assert.Equal(new object?[] { "ok" }, response));
        Assert.Equal(0, PendingAckCount(s1.Socket));
        Assert.Equal(0, PendingAckCount(s2.Socket));
        Assert.Equal(0, PendingAckCount(s3.Socket));
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);

        // Late/duplicate ACK after resolution is ignored.
        await s1.Connection.ReceivePacketAsync(Message($"3{id1}[\"late\"]"));
        Assert.Empty(MessagePackets(s1));
        Assert.Equal(0, PendingAckCount(s1.Socket));
    }

    [Fact]
    public async Task BroadcastAck_PartialTimeout_UsesFakeClock_ReturnsPartialAndCleansPending()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("r1");
        await s2.Socket.JoinAsync("r1");
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var task = cluster.Server.Sockets
            .To("r1")
            .Timeout(100)
            .EmitWithAckAsync("broadcast-partial", Array.Empty<object?>());

        var id = EventAckId(s1);
        Assert.Equal(id, EventAckId(s2));
        Assert.Equal(baselineTimers + 1, cluster.Time.ActiveTimerCount);
        ClearMessages(s1, s2);

        await s1.Connection.ReceivePacketAsync(Message($"3{id}[\"yes\"]"));
        Assert.Equal(0, PendingAckCount(s1.Socket));
        Assert.Equal(1, PendingAckCount(s2.Socket));

        cluster.Time.AdvanceMilliseconds(99);
        Assert.False(task.IsCompleted);
        Assert.Equal(baselineTimers + 1, cluster.Time.ActiveTimerCount);

        cluster.Time.AdvanceMilliseconds(1);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.TimedOut);
        Assert.False(result.IsSuccess);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Equal(1, result.ResponseCount);
        Assert.Equal(new object?[] { "yes" }, result.Responses[0]);
        Assert.Equal(0, PendingAckCount(s1.Socket));
        Assert.Equal(0, PendingAckCount(s2.Socket));
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);

        // Late ACK after timeout is ignored and does not revive pending state.
        await s2.Connection.ReceivePacketAsync(Message($"3{id}[\"late\"]"));
        Assert.Empty(MessagePackets(s2));
        Assert.Equal(0, PendingAckCount(s2.Socket));
    }

    [Fact]
    public async Task BroadcastAck_ZeroRecipients_CompletesSuccessImmediatelyWithoutLeakingTimer()
    {
        await using var cluster = Cluster.Create();
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var result = await cluster.Server.Sockets
            .To("nobody")
            .Timeout(150)
            .EmitWithAckAsync("zero-event", Array.Empty<object?>())
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(result.IsSuccess);
        Assert.False(result.TimedOut);
        Assert.Null(result.Error);
        Assert.Empty(result.Responses);
        Assert.Equal(0, result.ResponseCount);
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task BroadcastAck_RecipientDisconnectMidAck_CleansPendingAndTimesOutWithPartial()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("r1");
        await s2.Socket.JoinAsync("r1");
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var task = cluster.Server.Sockets
            .To("r1")
            .Timeout(100)
            .EmitWithAckAsync("broadcast-disconnect", Array.Empty<object?>());

        var id = EventAckId(s1);
        ClearMessages(s1, s2);
        await s1.Connection.ReceivePacketAsync(Message($"3{id}[\"first\"]"));
        Assert.Equal(1, PendingAckCount(s2.Socket));

        await s2.Socket.DisconnectAsync(false);
        Assert.Equal(0, PendingAckCount(s2.Socket));
        Assert.False(s2.Socket.Connected);
        Assert.False(s2.Connection.IsClosed);

        cluster.Time.AdvanceMilliseconds(100);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.TimedOut);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Equal(1, result.ResponseCount);
        Assert.Equal(new object?[] { "first" }, result.Responses[0]);
        Assert.Equal(0, PendingAckCount(s1.Socket));
        Assert.Equal(0, PendingAckCount(s2.Socket));
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task BroadcastAck_AllRecipientsDisconnect_CleansPendingAndTimesOut()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("r1");
        await s2.Socket.JoinAsync("r1");
        var baselineTimers = cluster.Time.ActiveTimerCount;

        var task = cluster.Server.Sockets
            .To("r1")
            .Timeout(80)
            .EmitWithAckAsync("broadcast-all-gone", Array.Empty<object?>());
        Assert.Equal(1, PendingAckCount(s1.Socket));
        Assert.Equal(1, PendingAckCount(s2.Socket));

        await s1.Socket.DisconnectAsync(false);
        await s2.Socket.DisconnectAsync(false);
        Assert.Equal(0, PendingAckCount(s1.Socket));
        Assert.Equal(0, PendingAckCount(s2.Socket));

        cluster.Time.AdvanceMilliseconds(80);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(result.TimedOut);
        Assert.Equal("operation has timed out", result.Error);
        Assert.Empty(result.Responses);
        Assert.Equal(baselineTimers, cluster.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task FetchSockets_Local_ReturnsLiveSocketInstancesWithFiltersAndFields()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync(connectPayload: "{\"token\":\"abc\"}");
        var s2 = await cluster.ConnectAsync(connectPayload: "{\"token\":\"def\"}");
        await s1.Socket.JoinAsync("roomLocal");
        s1.Socket.Data = new JsonObject { ["role"] = "local", ["n"] = 1 };

        var fetched = await cluster.Server.Sockets.FetchSocketsAsync();
        Assert.Equal(2, fetched.Count);
        var local = Assert.Single(fetched, entry => entry.Id == s1.Socket.Id);
        Assert.IsType<SocketIoSocket>(local);
        Assert.Same(s1.Socket, local);
        Assert.True(local.IsLocal);
        Assert.Same(s1.Socket.Handshake, local.Handshake);
        Assert.Equal("abc", local.Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal("127.0.0.1", local.Handshake.Address);
        AssertSetEquals(new[] { s1.Socket.Id, "roomLocal" }, local.Rooms);
        Assert.Equal("local", local.Data["role"]!.GetValue<string>());
        Assert.Equal(1, local.Data["n"]!.GetValue<int>());

        var roomOnly = await cluster.Server.Sockets.To("roomLocal").FetchSocketsAsync();
        var roomEntry = Assert.Single(roomOnly);
        Assert.Equal(s1.Socket.Id, roomEntry.Id);

        var excluded = await cluster.Server.Sockets
            .To("roomLocal")
            .Except(s1.Socket.Id)
            .FetchSocketsAsync();
        Assert.Empty(excluded);

        var missing = await cluster.Server.Sockets.To("missing-room").FetchSocketsAsync();
        Assert.Empty(missing);
        Assert.Equal(s2.Socket.Id, fetched.Single(entry => entry.Id == s2.Socket.Id).Id);
    }

    [Fact]
    public async Task FetchSockets_Remote_WrapsRemoteSocketFieldsAndDisconnectFlags()
    {
        var time = new ManualTimeProvider();
        SpyAdapter? spy = null;
        await using var cluster = Cluster.Create(time, ns =>
        {
            spy = new SpyAdapter(ns, time);
            return spy;
        });
        var handshake = new SocketIoHandshake
        {
            Address = "127.0.0.1",
            Issued = 1_700_000_000_000,
            Url = "/socket.io/?q=2&EIO=4&transport=websocket",
            Secure = false,
            Xdomain = false,
            Auth = new JsonObject { ["token"] = "remote" },
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["host"] = "localhost",
            },
            Query = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["EIO"] = "4",
                ["q"] = "2",
                ["transport"] = "websocket",
            },
        };
        var data = new JsonObject { ["role"] = "worker", ["n"] = 2 };
        var descriptor = new SocketIoAdapterSocket
        {
            Id = "remote-1",
            IsLocal = false,
            Handshake = handshake,
            Rooms = new HashSet<string>(StringComparer.Ordinal) { "remote-1", "roomRemote" },
            Data = data,
        };
        spy!.FetchSocketsOverride = (_, _) => Task.FromResult<IReadOnlyList<SocketIoAdapterSocket>>(
            new[] { descriptor });

        var fetched = await cluster.Server.Sockets.To("roomRemote").FetchSocketsAsync();
        var remote = Assert.Single(fetched);
        Assert.IsNotType<SocketIoSocket>(remote);
        Assert.False(remote.IsLocal);
        Assert.Equal("remote-1", remote.Id);
        Assert.Same(handshake, remote.Handshake);
        Assert.Equal("remote", remote.Handshake.Auth["token"]!.GetValue<string>());
        AssertSetEquals(new[] { "remote-1", "roomRemote" }, remote.Rooms);
        Assert.Same(data, remote.Data);
        Assert.Equal("worker", remote.Data["role"]!.GetValue<string>());

        var fetchCall = Assert.Single(spy.Calls, call => call.Operation == "FetchSockets");
        AssertSetEquals(new[] { "roomRemote" }, fetchCall.Options.Rooms);

        await remote.DisconnectAsync(close: false);
        await remote.DisconnectAsync(close: true);
        var disconnectCalls = spy.Calls.Where(call => call.Operation == "DisconnectSockets").ToArray();
        Assert.Equal(2, disconnectCalls.Length);
        Assert.Equal(false, disconnectCalls[0].Close);
        Assert.Equal(true, disconnectCalls[1].Close);
        Assert.All(disconnectCalls, call => AssertSetEquals(new[] { "remote-1" }, call.Options.Rooms));
        Assert.All(disconnectCalls, call => Assert.Empty(call.Options.Except));
    }

    [Fact]
    public async Task DisconnectSockets_PassesCloseFlag_MatchesRoomsAndExcept_AndCleansRooms()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        var s3 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync(new[] { "r1", "r2" });
        await s2.Socket.JoinAsync("r1");
        await s3.Socket.JoinAsync("r2");
        var adapter = cluster.Server.Sockets.Adapter;
        var nsp = cluster.Server.Sockets;

        await nsp.To("r1").Except(s2.Socket.Id).DisconnectSocketsAsync(close: true);

        Assert.False(s1.Socket.Connected);
        Assert.True(s1.Connection.IsClosed);
        Assert.True(s2.Socket.Connected);
        Assert.False(s2.Connection.IsClosed);
        Assert.True(s3.Socket.Connected);
        Assert.DoesNotContain(s1.Socket.Id, adapter.Sids.Keys);
        Assert.DoesNotContain(s1.Socket.Id, adapter.Rooms.Keys);
        AssertSetEquals(new[] { s2.Socket.Id }, adapter.Rooms["r1"]);
        Assert.DoesNotContain(s1.Socket.Id, s3.Socket.Rooms);
        Assert.Contains(s3.Socket.Id, s3.Socket.Rooms);

        await nsp.To("r2").DisconnectSocketsAsync(close: false);

        Assert.False(s3.Socket.Connected);
        Assert.False(s3.Connection.IsClosed);
        Assert.DoesNotContain("r2", adapter.Rooms.Keys);
        Assert.True(s2.Socket.Connected);

        await nsp.DisconnectSocketsAsync(close: false);

        Assert.False(s2.Socket.Connected);
        Assert.False(s2.Connection.IsClosed);
        Assert.Empty(adapter.Sids);
        Assert.Empty(adapter.Rooms);
    }

    [Fact]
    public async Task Rooms_JoinLeaveDisconnectAndAdapterViews_StayConsistentAndSnapshotSafe()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        var adapter = cluster.Server.Sockets.Adapter;

        AssertSetEquals(new[] { s1.Socket.Id }, s1.Socket.Rooms);
        AssertSetEquals(new[] { s2.Socket.Id }, s2.Socket.Rooms);
        await s1.Socket.JoinAsync(new[] { "r1", "r2", "r1", "r2" });
        await s2.Socket.JoinAsync("r1");

        AssertConsistent(adapter, cluster.Server.Sockets);
        var roomsSnapshot = adapter.Rooms;
        var sidsSnapshot = adapter.Sids;
        AssertSetEquals(new[] { s1.Socket.Id, s2.Socket.Id, "r1", "r2" }, roomsSnapshot.Keys);

        await s1.Socket.LeaveAsync(new[] { "r2", "missing" });
        AssertSetEquals(new[] { s1.Socket.Id, "r1" }, s1.Socket.Rooms);
        Assert.DoesNotContain("r2", adapter.Rooms.Keys);
        AssertSetEquals(new[] { s1.Socket.Id, s2.Socket.Id, "r1" }, adapter.Rooms.Keys);
        AssertConsistent(adapter, cluster.Server.Sockets);

        AssertSetEquals(new[] { s1.Socket.Id, s2.Socket.Id, "r1", "r2" }, roomsSnapshot.Keys);
        Assert.Contains("r2", roomsSnapshot.Keys);
        AssertSetEquals(new[] { s1.Socket.Id, "r1", "r2" }, sidsSnapshot[s1.Socket.Id]);

        await s2.Socket.DisconnectAsync(false);
        Assert.DoesNotContain(s2.Socket.Id, adapter.Sids.Keys);
        Assert.DoesNotContain(s2.Socket.Id, adapter.Rooms.Keys);
        AssertSetEquals(new[] { s1.Socket.Id }, adapter.Rooms["r1"]);
        AssertConsistent(adapter, cluster.Server.Sockets);

        await s1.Socket.DisconnectAsync(false);
        Assert.Empty(adapter.Rooms);
        Assert.Empty(adapter.Sids);
        Assert.Empty(s1.Socket.Rooms);
        AssertSetEquals(new[] { s1.Socket.Id, s2.Socket.Id, "r1", "r2" }, roomsSnapshot.Keys);
        Assert.Contains(s2.Socket.Id, sidsSnapshot.Keys);
    }

    [Fact]
    public async Task BroadcastFlags_LocalAndTimeout_PassThroughToAllAdapterOperations()
    {
        var time = new ManualTimeProvider();
        SpyAdapter? spy = null;
        await using var cluster = Cluster.Create(time, ns =>
        {
            spy = new SpyAdapter(ns, time);
            return spy;
        });
        var s1 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("r");
        var nsp = cluster.Server.Sockets;

        Assert.True(await nsp.To("r").Except("excluded").Local().Timeout(123).EmitAsync("ev", new object?[] { "x" }));
        var broadcastCall = Assert.Single(spy!.Calls, call => call.Operation == "Broadcast");
        AssertSetEquals(new[] { "r" }, broadcastCall.Options.Rooms);
        AssertSetEquals(new[] { "excluded" }, broadcastCall.Options.Except);
        Assert.NotNull(broadcastCall.Options.Flags);
        Assert.True(broadcastCall.Options.IsLocal);
        Assert.Equal(123, broadcastCall.Options.TimeoutMs);
        Assert.True(broadcastCall.Options.Flags!.Local);
        Assert.Equal(123, broadcastCall.Options.Flags.Timeout);
        AssertReceived(s1, "2[\"ev\",\"x\"]");

        spy.ClearCalls();
        var ackResult = await nsp
            .To("nobody")
            .Local()
            .Timeout(45)
            .EmitWithAckAsync("ev-ack", Array.Empty<object?>());
        Assert.True(ackResult.IsSuccess);
        Assert.Empty(ackResult.Responses);
        var ackCall = Assert.Single(spy.Calls, call => call.Operation == "BroadcastWithAck");
        Assert.True(ackCall.Options.IsLocal);
        Assert.Equal(45, ackCall.Options.TimeoutMs);
        Assert.True(ackCall.Options.Flags!.Local);
        Assert.Equal(45, ackCall.Options.Flags.Timeout);

        spy.ClearCalls();
        await nsp.To("r").Local().Timeout(77).DisconnectSocketsAsync(close: true);
        var disconnectCall = Assert.Single(spy.Calls, call => call.Operation == "DisconnectSockets");
        Assert.Equal(true, disconnectCall.Close);
        Assert.True(disconnectCall.Options.IsLocal);
        Assert.Equal(77, disconnectCall.Options.TimeoutMs);
        AssertSetEquals(new[] { "r" }, disconnectCall.Options.Rooms);

        spy.ClearCalls();
        spy.FetchSocketsOverride = (_, _) => Task.FromResult<IReadOnlyList<SocketIoAdapterSocket>>(
            Array.Empty<SocketIoAdapterSocket>());
        var fetched = await nsp.To("r").Local().Timeout(88).FetchSocketsAsync();
        Assert.Empty(fetched);
        var fetchCall = Assert.Single(spy.Calls, call => call.Operation == "FetchSockets");
        Assert.True(fetchCall.Options.IsLocal);
        Assert.Equal(88, fetchCall.Options.TimeoutMs);
        AssertSetEquals(new[] { "r" }, fetchCall.Options.Rooms);
    }

    [Fact]
    public async Task FetchSockets_WithTimeout_UsesFakeClock_ThrowsTimeoutAndCleansTimer()
    {
        var time = new ManualTimeProvider();
        SpyAdapter? spy = null;
        await using var cluster = Cluster.Create(time, ns =>
        {
            spy = new SpyAdapter(ns, time);
            return spy;
        });
        spy!.FetchSocketsOverride = (_, _) =>
            new TaskCompletionSource<IReadOnlyList<SocketIoAdapterSocket>>(
                TaskCreationOptions.RunContinuationsAsynchronously).Task;
        var baselineTimers = time.ActiveTimerCount;

        var task = cluster.Server.Sockets.FetchSocketsAsync(50);
        Assert.False(task.IsCompleted);
        Assert.Equal(baselineTimers + 1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(49);
        Assert.False(task.IsCompleted);
        Assert.Equal(baselineTimers + 1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(1);
        var error = await Assert.ThrowsAsync<TimeoutException>(
            () => task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("timeout reached while waiting for fetchSockets response", error.Message);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);

        var operatorTask = cluster.Server.Sockets.To("r").Timeout(30).FetchSocketsAsync();
        Assert.Equal(baselineTimers + 1, time.ActiveTimerCount);
        time.AdvanceMilliseconds(30);
        await Assert.ThrowsAsync<TimeoutException>(
            () => operatorTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task NamespaceSocketsMap_SnapshotIteration_IsSafeWhileMutating()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("r1");
        await s2.Socket.JoinAsync("r1");
        var nsp = cluster.Server.Sockets;
        var snapshot = nsp.Sockets;
        Assert.Equal(2, snapshot.Count);

        var visited = new List<string>();
        foreach (var pair in snapshot)
        {
            visited.Add(pair.Key);
            await pair.Value.DisconnectAsync(false);
        }

        Assert.Equal(2, visited.Count);
        Assert.Empty(nsp.Sockets);
        Assert.Equal(2, snapshot.Count);
        Assert.Contains(s1.Socket.Id, snapshot.Keys);
        Assert.Contains(s2.Socket.Id, snapshot.Keys);
        Assert.Empty(cluster.Server.Sockets.Adapter.Rooms);
    }

    [Fact]
    public async Task Broadcast_BinaryEvent_DeliversOrderedHeaderAndAttachmentFramesOncePerSocket()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync("bin-room");

        Assert.True(await cluster.Server.Sockets
            .To("bin-room")
            .EmitAsync("bin", new object?[] { new byte[] { 1, 2 }, "tail" }));

        var frames = MessagePackets(s1);
        Assert.Equal(2, frames.Length);
        Assert.False(frames[0].IsBinary);
        Assert.Equal(
            "51-[\"bin\",{\"_placeholder\":true,\"num\":0},\"tail\"]",
            frames[0].Data);
        Assert.True(frames[1].IsBinary);
        Assert.Equal(new byte[] { 1, 2 }, frames[1].BinaryData);
    }

    [Fact]
    public async Task Server_ToInExceptLocalTimeoutAndArrayOverloads_DelegateToRootNamespace()
    {
        await using var cluster = Cluster.Create();
        var s1 = await cluster.ConnectAsync();
        var s2 = await cluster.ConnectAsync();
        var s3 = await cluster.ConnectAsync();
        await s1.Socket.JoinAsync(new[] { "r1", "r2" });
        await s2.Socket.JoinAsync("r1");
        await s3.Socket.JoinAsync("r2");

        Assert.True(await cluster.Server
            .To("r1")
            .To(new[] { "r2" })
            .EmitAsync("server-ev", new object?[] { 1 }));
        AssertReceived(s1, "2[\"server-ev\",1]");
        AssertReceived(s2, "2[\"server-ev\",1]");
        AssertReceived(s3, "2[\"server-ev\",1]");
        ClearMessages(s1, s2, s3);

        Assert.True(await cluster.Server
            .In(new[] { "r1", "r2" })
            .Except(new[] { s2.Socket.Id })
            .Local()
            .Timeout(50)
            .EmitAsync("server-ev2", new object?[] { 2 }));
        AssertReceived(s1, "2[\"server-ev2\",2]");
        AssertNone(s2);
        AssertReceived(s3, "2[\"server-ev2\",2]");
        ClearMessages(s1, s2, s3);

        var all = await cluster.Server.FetchSocketsAsync();
        Assert.Equal(3, all.Count);
        var timed = await cluster.Server.FetchSocketsAsync(100);
        Assert.Equal(3, timed.Count);
        var roomOnly = await cluster.Server.To("r1").FetchSocketsAsync();
        AssertSetEquals(new[] { s1.Socket.Id, s2.Socket.Id }, roomOnly.Select(entry => entry.Id));

        await cluster.Server.To("r1").DisconnectSocketsAsync(close: true);
        Assert.False(s1.Socket.Connected);
        Assert.False(s2.Socket.Connected);
        Assert.True(s1.Connection.IsClosed);
        Assert.True(s2.Connection.IsClosed);
        Assert.True(s3.Socket.Connected);
        Assert.False(s3.Connection.IsClosed);

        await cluster.Server.DisconnectSocketsAsync(close: false);
        Assert.False(s3.Socket.Connected);
        Assert.False(s3.Connection.IsClosed);
        Assert.Empty(cluster.Server.Sockets.Adapter.Rooms);
    }

    [Fact]
    public async Task FetchSockets_Remote_ReturnsConcreteRemoteSocketWithRoomsSnapshot()
    {
        var time = new ManualTimeProvider();
        SpyAdapter? spy = null;
        await using var cluster = Cluster.Create(time, ns =>
        {
            spy = new SpyAdapter(ns, time);
            return spy;
        });
        var sourceRooms = new HashSet<string>(StringComparer.Ordinal) { "remote-2", "roomRemote" };
        var descriptor = new SocketIoAdapterSocket
        {
            Id = "remote-2",
            IsLocal = false,
            Handshake = new SocketIoHandshake { Address = "10.0.0.2" },
            Rooms = sourceRooms,
            Data = new JsonObject { ["role"] = "worker" },
        };
        spy!.FetchSocketsOverride = (_, _) => Task.FromResult<IReadOnlyList<SocketIoAdapterSocket>>(
            new[] { descriptor });

        var remote = Assert.Single(await cluster.Server.FetchSocketsAsync());
        var concrete = Assert.IsType<RemoteSocket>(remote);
        Assert.False(concrete.IsLocal);
        Assert.Equal("remote-2", concrete.Id);
        Assert.Equal("10.0.0.2", concrete.Handshake.Address);
        AssertSetEquals(new[] { "remote-2", "roomRemote" }, concrete.Rooms);
        Assert.Equal("worker", concrete.Data["role"]!.GetValue<string>());

        sourceRooms.Add("later");
        Assert.DoesNotContain("later", concrete.Rooms);

        await concrete.DisconnectAsync();
        var disconnectCall = Assert.Single(spy.Calls, call => call.Operation == "DisconnectSockets");
        Assert.Equal(false, disconnectCall.Close);
        AssertSetEquals(new[] { "remote-2" }, disconnectCall.Options.Rooms);
    }

    [Fact]
    public async Task BroadcastOperator_PublicConstructor_PreservesAndClonesAllFlags()
    {
        var time = new ManualTimeProvider();
        SpyAdapter? spy = null;
        await using var cluster = Cluster.Create(time, ns =>
        {
            var adapter = new SpyAdapter(ns, time);
            spy = adapter;
            return adapter;
        });
        var adapter = spy!;

        var flags = new BroadcastFlags
        {
            Volatile = true,
            Compress = true,
            Local = true,
            Broadcast = true,
            Binary = true,
            Timeout = 999,
        };
        var op = new BroadcastOperator(
            adapter,
            new[] { "a", "b", "a" },
            new[] { "x" },
            flags);

        Assert.True(await op.EmitAsync("custom-op", new object?[] { "payload" }));
        var first = Assert.Single(adapter.Calls, call => call.Operation == "Broadcast");
        AssertSetEquals(new[] { "a", "b" }, first.Options.Rooms);
        AssertSetEquals(new[] { "x" }, first.Options.Except);
        Assert.NotNull(first.Options.Flags);
        Assert.True(first.Options.Flags!.Volatile);
        Assert.True(first.Options.Flags.Compress);
        Assert.True(first.Options.Flags.Local);
        Assert.True(first.Options.Flags.Broadcast);
        Assert.True(first.Options.Flags.Binary);
        Assert.Equal(999, first.Options.Flags.Timeout);

        adapter.ClearCalls();
        var changed = op.Timeout(12).Local();
        Assert.True(await changed.EmitAsync("custom-op-2", Array.Empty<object?>()));
        var second = Assert.Single(adapter.Calls, call => call.Operation == "Broadcast");
        Assert.Equal(12, second.Options.Flags!.Timeout);
        Assert.True(second.Options.Flags.Volatile);
        Assert.True(second.Options.Flags.Compress);
        Assert.True(second.Options.Flags.Broadcast);
        Assert.True(second.Options.Flags.Binary);
        Assert.Equal(999, flags.Timeout);

        var timeoutError = Assert.Throws<ArgumentOutOfRangeException>(() => op.Timeout(-1));
        Assert.Equal("timeoutMs", timeoutError.ParamName);
    }

    [Fact]
    public async Task Namespace_Of_BroadcastIsolation_KeepsRoomNamespacesSeparate()
    {
        await using var cluster = Cluster.Create();
        var sdtus = cluster.Server.Of("/sdtus");
        var rootSocket = await cluster.ConnectAsync();
        var sdtusSocket = await cluster.ConnectAsync("/sdtus");
        await rootSocket.Socket.JoinAsync("shared-room");
        await sdtusSocket.Socket.JoinAsync("shared-room");

        Assert.True(await cluster.Server.Sockets
            .To("shared-room")
            .EmitAsync("root-event", new object?[] { "root" }));
        AssertReceived(rootSocket, "2[\"root-event\",\"root\"]");
        AssertNone(sdtusSocket);
        ClearMessages(rootSocket, sdtusSocket);

        Assert.True(await sdtus
            .To("shared-room")
            .EmitAsync("sdtus-event", new object?[] { "sdtus" }));
        AssertReceived(sdtusSocket, "2/sdtus,[\"sdtus-event\",\"sdtus\"]");
        AssertNone(rootSocket);
    }

    [Fact]
    public async Task AdapterRoomsViews_ConcurrentJoinLeave_RemainConsistent()
    {
        await using var cluster = Cluster.Create();
        var sockets = new List<TestSocket>();
        for (var i = 0; i < 4; i++)
        {
            sockets.Add(await cluster.ConnectAsync());
        }

        var adapter = cluster.Server.Sockets.Adapter;
        var nsp = cluster.Server.Sockets;

        var writers = sockets.Select((socket, index) => Task.Run(async () =>
        {
            for (var iteration = 0; iteration < 30; iteration++)
            {
                await socket.Socket.JoinAsync(new[] { "shared", $"own-{index}" });
                await socket.Socket.LeaveAsync("shared");
                if (iteration % 3 == 0)
                {
                    await socket.Socket.JoinAsync(new[] { $"iter-{iteration % 4}" });
                    await socket.Socket.LeaveAsync($"iter-{iteration % 4}");
                }
            }

            await socket.Socket.JoinAsync("final");
        })).ToArray();

        var observer = Task.Run(async () =>
        {
            for (var iteration = 0; iteration < 150; iteration++)
            {
                foreach (var (room, ids) in adapter.Rooms)
                {
                    Assert.False(string.IsNullOrEmpty(room));
                    foreach (var id in ids)
                    {
                        Assert.False(string.IsNullOrEmpty(id));
                    }
                }

                foreach (var (id, rooms) in adapter.Sids)
                {
                    Assert.False(string.IsNullOrEmpty(id));
                    foreach (var room in rooms)
                    {
                        Assert.False(string.IsNullOrEmpty(room));
                    }
                }

                foreach (var pair in nsp.Sockets)
                {
                    Assert.False(string.IsNullOrEmpty(pair.Key));
                }

                _ = await adapter.AllRooms();
                await Task.Yield();
            }
        });

        await Task.WhenAll(writers.Append(observer));
        AssertConsistent(adapter, nsp);
        foreach (var socket in sockets)
        {
            Assert.Contains("final", socket.Socket.Rooms);
            Assert.Contains(socket.Socket.Id, adapter.Rooms["final"]);
        }

        foreach (var socket in sockets)
        {
            await socket.Socket.DisconnectAsync(false);
        }

        Assert.Empty(adapter.Rooms);
        Assert.Empty(adapter.Sids);
    }

    private static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    private static EngineIoPacket[] MessagePackets(TestSocket socket) =>
        socket.Transport.Sent
            .Where(packet => packet.Type == EngineIoPacketType.Message)
            .ToArray();

    private static void ClearMessages(params TestSocket[] sockets)
    {
        foreach (var socket in sockets)
        {
            socket.Transport.Sent.Clear();
        }
    }

    private static void AssertReceived(TestSocket socket, string expectedWire)
    {
        var packet = Assert.Single(MessagePackets(socket));
        Assert.False(packet.IsBinary);
        Assert.Equal(expectedWire, packet.Data);
    }

    private static void AssertNone(params TestSocket[] sockets)
    {
        foreach (var socket in sockets)
        {
            Assert.Empty(MessagePackets(socket));
        }
    }

    private static int EventAckId(TestSocket socket)
    {
        var packet = Assert.Single(MessagePackets(socket));
        var decoded = SocketIoParser.Decode(packet.Data);
        Assert.Equal(SocketIoPacketType.Event, decoded.Type);
        Assert.NotNull(decoded.Id);
        return decoded.Id!.Value;
    }

    private static int PendingAckCount(SocketIoSocket socket)
    {
        var field = typeof(SocketIoSocket).GetField(
            "_pendingAcks",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
        Assert.NotNull(field);
        var value = field!.GetValue(socket);
        Assert.NotNull(value);
        return ((IDictionary)value!).Count;
    }

    private static void AssertConsistent(IAdapter adapter, SocketIoNamespace nsp)
    {
        foreach (var (room, ids) in adapter.Rooms)
        {
            Assert.False(string.IsNullOrEmpty(room));
            Assert.NotEmpty(ids);
            foreach (var id in ids)
            {
                Assert.True(adapter.Sids.TryGetValue(id, out var rooms), $"missing sid {id}");
                Assert.Contains(room, rooms!);
                Assert.True(nsp.Sockets.ContainsKey(id), $"missing namespace socket {id}");
            }
        }

        foreach (var (id, rooms) in adapter.Sids)
        {
            Assert.False(string.IsNullOrEmpty(id));
            foreach (var room in rooms)
            {
                Assert.True(adapter.Rooms.TryGetValue(room, out var ids), $"missing room {room}");
                Assert.Contains(id, ids!);
            }
        }
    }

    private static void AssertSetEquals(IEnumerable<string> expected, IEnumerable<string> actual)
    {
        var expectedSorted = expected.OrderBy(value => value, StringComparer.Ordinal).ToArray();
        var actualSorted = actual.OrderBy(value => value, StringComparer.Ordinal).ToArray();
        Assert.Equal(expectedSorted, actualSorted);
    }

    internal sealed class TestSocket
    {
        public TestSocket(
            RecordingConnectionTransport transport,
            EngineIoConnection connection,
            SocketIoClient client,
            SocketIoSocket socket)
        {
            Transport = transport;
            Connection = connection;
            Client = client;
            Socket = socket;
        }

        public RecordingConnectionTransport Transport { get; }

        public EngineIoConnection Connection { get; }

        public SocketIoClient Client { get; }

        public SocketIoSocket Socket { get; }
    }

    private sealed class Cluster : IAsyncDisposable
    {
        private int _connectionIndex;

        private Cluster(
            ManualTimeProvider time,
            SocketIoServerOptions options,
            SocketIoServer server)
        {
            Time = time;
            Options = options;
            Server = server;
        }

        public ManualTimeProvider Time { get; }

        public SocketIoServerOptions Options { get; }

        public SocketIoServer Server { get; }

        public List<TestSocket> Sockets { get; } = new();

        public static Cluster Create(
            ManualTimeProvider? time = null,
            Func<SocketIoNamespace, IAdapter>? adapterFactory = null)
        {
            time ??= new ManualTimeProvider();
            var options = new SocketIoServerOptions
            {
                TimeProvider = time,
                ConnectTimeout = 70,
                AdapterFactory = adapterFactory,
            };
            var server = new SocketIoServer(options);
            return new Cluster(time, options, server);
        }

        public async Task<TestSocket> ConnectAsync(
            string @namespace = "/",
            string connectPayload = "{}")
        {
            var transport = new RecordingConnectionTransport("websocket");
            var connection = new EngineIoConnection(
                $"engine-sid-broadcast-{++_connectionIndex:000}",
                transport,
                Options,
                "127.0.0.1");
            transport.Connection = connection;
            await connection.OpenAsync();
            var client = new SocketIoClient(connection, Options, Server);
            var prefix = string.Equals(@namespace, "/", StringComparison.Ordinal)
                ? string.Empty
                : @namespace + ",";
            await connection.ReceivePacketAsync(Message($"0{prefix}{connectPayload}"));
            var socket = client.GetSocket(@namespace);
            Assert.NotNull(socket);
            transport.Sent.Clear();
            var testSocket = new TestSocket(transport, connection, client, socket!);
            Sockets.Add(testSocket);
            return testSocket;
        }

        public async ValueTask DisposeAsync()
        {
            foreach (var socket in Sockets)
            {
                try
                {
                    await socket.Client.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                }

                try
                {
                    await socket.Connection.DisposeAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }
        }
    }

    private sealed class SpyAdapter : InMemoryAdapter
    {
        private readonly object _callsGate = new();
        private readonly List<AdapterCall> _calls = new();

        public SpyAdapter(IAdapterNamespace @namespace, TimeProvider timeProvider)
            : base(@namespace, timeProvider)
        {
        }

        public Func<BroadcastOptions, CancellationToken, Task<IReadOnlyList<SocketIoAdapterSocket>>>?
            FetchSocketsOverride { get; set; }

        public void ClearCalls()
        {
            lock (_callsGate)
            {
                _calls.Clear();
            }
        }

        public IReadOnlyList<AdapterCall> Calls
        {
            get
            {
                lock (_callsGate)
                {
                    return _calls.ToArray();
                }
            }
        }

        public override Task Broadcast(
            AdapterBroadcastPacket packet,
            BroadcastOptions options,
            CancellationToken cancellationToken = default)
        {
            Record("Broadcast", options, null);
            return base.Broadcast(packet, options, cancellationToken);
        }

        public override Task BroadcastWithAck(
            AdapterBroadcastPacket packet,
            BroadcastOptions options,
            Action<int>? clientCountCallback,
            Func<object?[], Task> ack,
            CancellationToken cancellationToken = default)
        {
            Record("BroadcastWithAck", options, null);
            return base.BroadcastWithAck(packet, options, clientCountCallback, ack, cancellationToken);
        }

        public override Task<IReadOnlyList<SocketIoAdapterSocket>> FetchSockets(
            BroadcastOptions options,
            CancellationToken cancellationToken = default)
        {
            Record("FetchSockets", options, null);
            var overrideHandler = FetchSocketsOverride;
            if (overrideHandler is not null)
            {
                return overrideHandler(options, cancellationToken);
            }

            return base.FetchSockets(options, cancellationToken);
        }

        public override Task DisconnectSockets(
            BroadcastOptions options,
            bool close,
            CancellationToken cancellationToken = default)
        {
            Record("DisconnectSockets", options, close);
            return base.DisconnectSockets(options, close, cancellationToken);
        }

        private void Record(string operation, BroadcastOptions options, bool? close)
        {
            lock (_callsGate)
            {
                _calls.Add(new AdapterCall(operation, options, close));
            }
        }
    }

    private sealed record AdapterCall(string Operation, BroadcastOptions Options, bool? Close);
}
