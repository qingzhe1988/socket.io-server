using System.Collections.Concurrent;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EdgeCases;

/// <summary>
/// Concurrency edge cases (IS-3 / GAP-4): immutable adapter rooms/sids snapshots while adapters mutate,
/// and safe iteration of <c>server.sockets.sockets</c> snapshots during connect/disconnect mutation.
/// All interleavings use Task.Run/Task.Yield only; no real delays or network I/O.
/// </summary>
[Trait("Category", "EdgeCases")]
[Trait("IS", "IS-3")]
[Trait("GAP", "GAP-4")]
public sealed class ConcurrencyEdgeTests
{
    [Fact]
    public async Task EdgeCases_AdapterRoomsSidsSnapshots_ConcurrentJoinLeaveBroadcastFetch_IS3_GAP4()
    {
        var namespaceView = new EdgeAdapterNamespace();
        const int socketCount = 8;
        var sockets = new List<EdgeAdapterSocket>(socketCount);
        for (var index = 0; index < socketCount; index++)
        {
            var socket = new EdgeAdapterSocket($"s{index}");
            namespaceView.AddSocket(socket);
            sockets.Add(socket);
        }

        var adapter = new InMemoryAdapter(namespaceView);

        // Explicit snapshot isolation: a captured Rooms/Sids view does not change after mutation.
        await adapter.AddAll("s0", new[] { "snapshot-room" });
        var roomsSnapshot = adapter.Rooms;
        var sidsSnapshot = adapter.Sids;
        await adapter.DelAll("s0");
        Assert.Contains("snapshot-room", roomsSnapshot.Keys);
        Assert.Contains(roomsSnapshot["snapshot-room"], id => id == "s0");
        Assert.Contains("s0", sidsSnapshot.Keys);
        Assert.DoesNotContain("snapshot-room", adapter.Rooms.Keys);

        var packet = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "concurrent" });
        var errors = new ConcurrentQueue<Exception>();

        var writers = sockets.Select((socket, index) => Task.Run(async () =>
        {
            try
            {
                var id = socket.Id;
                for (var iteration = 0; iteration < 40; iteration++)
                {
                    await adapter.AddAll(id, new[] { "shared", $"own-{index}" });
                    await adapter.FetchSockets(new BroadcastOptions(new[] { "shared" }));
                    _ = await adapter.Sockets(new[] { "shared" });
                    await adapter.Broadcast(
                        packet,
                        new BroadcastOptions(
                            new[] { "shared" },
                            except: new[] { id },
                            flags: new BroadcastFlags { Local = true }));
                    if (iteration % 2 == 0)
                    {
                        await adapter.Del(id, "shared");
                    }

                    if (iteration % 5 == 0)
                    {
                        await adapter.DelAll(id);
                    }

                    await Task.Yield();
                }

                await adapter.DelAll(id);
                await adapter.AddAll(id, new[] { "final" });
            }
            catch (Exception exception)
            {
                errors.Enqueue(exception);
            }
        })).ToArray();

        var observer = Task.Run(async () =>
        {
            try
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

                    foreach (var (id, socket) in namespaceView.Sockets)
                    {
                        Assert.False(string.IsNullOrEmpty(id));
                        Assert.Same(socket, namespaceView.Sockets[id]);
                    }

                    foreach (var room in await adapter.AllRooms())
                    {
                        Assert.False(string.IsNullOrEmpty(room));
                    }

                    foreach (var descriptor in await adapter.FetchSockets(
                                 new BroadcastOptions(new[] { "shared" })))
                    {
                        Assert.False(string.IsNullOrEmpty(descriptor.Id));
                        Assert.True(descriptor.IsLocal);
                    }

                    await Task.Yield();
                }
            }
            catch (Exception exception)
            {
                errors.Enqueue(exception);
            }
        });

        await Task.WhenAll(writers.Append(observer).ToArray());
        Assert.Empty(errors);

        foreach (var socket in sockets)
        {
            var id = socket.Id;
            var socketRooms = await adapter.SocketRooms(id);
            Assert.NotNull(socketRooms);
            EdgeTestHelpers.AssertSetEquals(new[] { id, "final" }, socketRooms!);
            Assert.Contains(id, adapter.Rooms["final"]);
            EdgeTestHelpers.AssertSetEquals(new[] { id, "final" }, adapter.Sids[id]);
        }

        var allIds = sockets.Select(socket => socket.Id).ToArray();
        EdgeTestHelpers.AssertSetEquals(allIds, adapter.Rooms["final"]);
        EdgeTestHelpers.AssertSetEquals(allIds.Append("final"), await adapter.AllRooms());
        Assert.Equal(socketCount, (await adapter.Sockets(new[] { "final" })).Count);
        Assert.Equal(
            socketCount,
            (await adapter.FetchSockets(new BroadcastOptions(new[] { "final" }))).Count);

        var before = sockets.ToDictionary(socket => socket.Id, socket => socket.DeliveryCount);
        await adapter.Broadcast(packet, new BroadcastOptions(new[] { "final" }, except: new[] { "s0" }));
        foreach (var socket in sockets)
        {
            Assert.Equal(
                before[socket.Id] + (string.Equals(socket.Id, "s0", StringComparison.Ordinal) ? 0 : 1),
                socket.DeliveryCount);
        }

        foreach (var id in allIds)
        {
            await adapter.DelAll(id);
        }

        Assert.Empty(adapter.Rooms);
        Assert.Empty(adapter.Sids);
        Assert.Empty(await adapter.AllRooms());
    }

    [Fact]
    public async Task EdgeCases_ServerSockets_MutationDuringIteration_SnapshotSafe_IS3_GAP4()
    {
        await using var cluster = EdgeCluster.Create();
        var first = await cluster.ConnectAsync();
        var second = await cluster.ConnectAsync();
        var namespaceLayer = cluster.Server.Sockets;
        var snapshot = namespaceLayer.Sockets;

        Assert.Equal(2, snapshot.Count);
        foreach (var pair in snapshot)
        {
            Assert.False(string.IsNullOrEmpty(pair.Key));
            Assert.NotNull(pair.Value);
        }

        await first.Socket.DisconnectAsync(false);
        await second.Socket.DisconnectAsync(false);
        Assert.Equal(2, snapshot.Count);
        Assert.Empty(namespaceLayer.Sockets);

        var errors = new ConcurrentQueue<Exception>();
        var writer = Task.Run(async () =>
        {
            try
            {
                for (var iteration = 0; iteration < 20; iteration++)
                {
                    var connected = await cluster.ConnectAsync();
                    await connected.Socket.JoinAsync("iter-room");
                    await connected.Socket.DisconnectAsync(false);
                    await Task.Yield();
                }
            }
            catch (Exception exception)
            {
                errors.Enqueue(exception);
            }
        });

        var reader = Task.Run(async () =>
        {
            try
            {
                for (var iteration = 0; iteration < 80; iteration++)
                {
                    var current = namespaceLayer.Sockets;
                    foreach (var pair in current)
                    {
                        Assert.False(string.IsNullOrEmpty(pair.Key));
                        Assert.NotNull(pair.Value);
                    }

                    foreach (var (room, ids) in namespaceLayer.Adapter.Rooms)
                    {
                        Assert.False(string.IsNullOrEmpty(room));
                        foreach (var id in ids)
                        {
                            Assert.False(string.IsNullOrEmpty(id));
                        }
                    }

                    await Task.Yield();
                }
            }
            catch (Exception exception)
            {
                errors.Enqueue(exception);
            }
        });

        await Task.WhenAll(writer, reader);
        Assert.Empty(errors);
        Assert.Empty(namespaceLayer.Sockets);

        // Mutating membership while directly iterating a previously captured snapshot is safe.
        _ = await cluster.ConnectAsync();
        _ = await cluster.ConnectAsync();
        var captured = namespaceLayer.Sockets;
        var visited = 0;
        foreach (var pair in captured)
        {
            visited++;
            await pair.Value.DisconnectAsync(false);
        }

        Assert.Equal(2, visited);
        Assert.Equal(2, captured.Count);
        Assert.Empty(namespaceLayer.Sockets);
        Assert.Empty(namespaceLayer.Adapter.Rooms);
    }
}
