using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoLifecycle")]
public sealed class SocketIoLifecycleTests
{
    [Fact]
    public async Task Middleware_RunsInOrder_SupportsNextAndNextNull_AndConnectionFiresAfter()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var order = new List<string>();
        var connected = new TaskCompletionSource<SocketIoSocket>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        fixture.Server.Use(async (socket, next) =>
        {
            Assert.False(socket.Connected);
            Assert.Empty(socket.Rooms);
            order.Add("server-use");
            await Task.Yield();
            await next();
        });
        fixture.Server.Sockets.Use((socket, next) =>
        {
            order.Add("mw-1");
            return next();
        });
        fixture.Server.Sockets.Use((socket, next) =>
        {
            order.Add("mw-2");
            return next(null);
        });
        fixture.Server.Sockets.OnConnection(socket =>
        {
            order.Add("connection");
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));

        var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new[] { "server-use", "mw-1", "mw-2", "connection" }, order);
        Assert.True(socket.Connected);
        Assert.Contains(socket.Id, socket.Rooms);
        Assert.Same(socket, Assert.Single(fixture.Server.Sockets.Sockets).Value);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Equal($"40{{\"sid\":\"{socket.Id}\"}}", Assert.Single(MessagePackets(fixture)).Encode());
        Assert.False(client.IsClosed);
    }

    [Fact]
    public async Task Server_OfAndRootSockets_AreStaticRegistry_AndServerUseIsRootOnly()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var root = fixture.Server.Sockets;
        Assert.Equal("/", root.Name);
        Assert.Same(root, fixture.Server.Of("/"));
        Assert.Same(root, fixture.Server.Of(string.Empty));

        var sdtus = fixture.Server.Of("sdtus");
        Assert.Equal("/sdtus", sdtus.Name);
        Assert.Same(sdtus, fixture.Server.Of("/sdtus"));
        Assert.NotSame(root, sdtus);
        Assert.Throws<ArgumentException>(() => fixture.Server.Of("/bad,name"));
        Assert.True(fixture.Server.TryGetNamespace("sdtus", out var handler));
        Assert.Same(sdtus, handler);
        Assert.False(fixture.Server.TryGetNamespace("/missing", out _));

        var rootMiddlewareCalls = 0;
        var sdtusMiddlewareCalls = 0;
        var rootConnected = new TaskCompletionSource<SocketIoSocket>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var sdtusConnected = new TaskCompletionSource<SocketIoSocket>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        fixture.Server.Use((socket, next) =>
        {
            Interlocked.Increment(ref rootMiddlewareCalls);
            return next();
        });
        sdtus.Use((socket, next) =>
        {
            Interlocked.Increment(ref sdtusMiddlewareCalls);
            return next();
        });
        root.OnConnection(socket =>
        {
            rootConnected.TrySetResult(socket);
            return Task.CompletedTask;
        });
        sdtus.OnConnection(socket =>
        {
            sdtusConnected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{}"));
        var sdtusSocket = await sdtusConnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, Volatile.Read(ref rootMiddlewareCalls));
        Assert.Equal(1, Volatile.Read(ref sdtusMiddlewareCalls));
        Assert.Same(sdtusSocket, client.GetSocket("/sdtus"));
        Assert.Null(client.GetSocket("/"));

        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        await rootConnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, Volatile.Read(ref rootMiddlewareCalls));
        Assert.Equal(1, Volatile.Read(ref sdtusMiddlewareCalls));
        Assert.Equal(2, client.Sockets.Count);
    }

    [Fact]
    public async Task Connect_UnknownNamespace_WithServerRegistry_SendsInvalidNamespace_AndCreatesNoDynamicNamespace()
    {
        await using var fixture = await TestFixture.CreateAsync();
        fixture.Server.Of("/sdtus");
        var client = await fixture.ConnectClientAsync();

        await fixture.Connection.ReceivePacketAsync(Message("0/dynamic-1,{}"));

        var error = Assert.Single(MessagePackets(fixture));
        Assert.Equal("44/dynamic-1,{\"message\":\"Invalid namespace\"}", error.Encode());
        Assert.False(client.IsClosed);
        Assert.False(fixture.Server.TryGetNamespace("/dynamic-1", out _));
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Equal(2, fixture.Time.ActiveTimerCount); // Engine.IO ping + client connect timeout

        fixture.Time.AdvanceMilliseconds(70);
        Assert.True(client.IsClosed);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task Middleware_ErrorsAndRejections_SendConnectErrorPayload_AndCleanPreConnectSocket()
    {
        var cases = new (SocketIoMiddleware Middleware, string ExpectedWire)[]
        {
            (
                (socket, next) => next(new SocketIoMiddlewareException(
                    "denied",
                    new JsonObject { ["code"] = 7 })),
                "44{\"message\":\"denied\",\"data\":{\"code\":7}}"
            ),
            (
                (socket, next) => next(new SocketIoMiddlewareException("plain")),
                "44{\"message\":\"plain\"}"
            ),
            (
                (socket, next) => throw new InvalidOperationException("sync boom"),
                "44{\"message\":\"sync boom\"}"
            ),
            (
                async (socket, next) =>
                {
                    await Task.Yield();
                    throw new InvalidOperationException("async boom");
                },
                "44{\"message\":\"async boom\"}"
            ),
            (
                async (socket, next) =>
                {
                    await Task.Yield();
                    throw new SocketIoMiddlewareException(
                        "async denied",
                        new JsonObject { ["retry"] = false });
                },
                "44{\"message\":\"async denied\",\"data\":{\"retry\":false}}"
            ),
            (
                async (socket, next) =>
                {
                    await Task.Yield();
                    await next(new SocketIoMiddlewareException(
                        "async next denied",
                        new JsonObject { ["async"] = true }));
                },
                "44{\"message\":\"async next denied\",\"data\":{\"async\":true}}"
            ),
            (
                (socket, next) => Task.FromException(new InvalidOperationException("task fault")),
                "44{\"message\":\"task fault\"}"
            ),
        };

        foreach (var testCase in cases)
        {
            await using var fixture = await TestFixture.CreateAsync();
            var secondCalled = false;
            var connectionCalled = false;
            fixture.Server.Use(testCase.Middleware);
            fixture.Server.Use((socket, next) =>
            {
                secondCalled = true;
                return next();
            });
            fixture.Server.Sockets.OnConnection(socket =>
            {
                connectionCalled = true;
                return Task.CompletedTask;
            });

            var client = await fixture.ConnectClientAsync();
            await fixture.Connection.ReceivePacketAsync(Message("0{\"token\":\"bad\"}"));

            var error = Assert.Single(MessagePackets(fixture));
            Assert.Equal(testCase.ExpectedWire, error.Encode());
            Assert.False(secondCalled);
            Assert.False(connectionCalled);
            Assert.Empty(fixture.Server.Sockets.Sockets);
            Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
            Assert.False(client.IsClosed);

            fixture.Time.AdvanceMilliseconds(70);
            Assert.True(client.IsClosed);
            Assert.Equal(0, fixture.Time.ActiveTimerCount);
        }
    }

    [Fact]
    public async Task Middleware_WaitsForNextAfterDelegateReturns_AndSnapshotsMiddlewareList()
    {
        await using var fixture = await TestFixture.CreateAsync();
        SocketIoMiddlewareNext? capturedNext = null;
        var addedDuringRunCalled = false;
        var connected = new TaskCompletionSource<SocketIoSocket>(
            TaskCreationOptions.RunContinuationsAsynchronously);

        fixture.Server.Use((socket, next) =>
        {
            capturedNext = next;
            fixture.Server.Sockets.Use((innerSocket, innerNext) =>
            {
                addedDuringRunCalled = true;
                return innerNext();
            });
            return Task.CompletedTask;
        });
        fixture.Server.Sockets.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        var receiveTask = fixture.Connection.ReceivePacketAsync(Message("0{}"));
        Assert.False(receiveTask.IsCompleted);
        Assert.NotNull(capturedNext);
        Assert.Equal(1, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Empty(MessagePackets(fixture));

        await capturedNext!(null);
        await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));

        var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(socket.Connected);
        Assert.False(addedDuringRunCalled);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Single(fixture.Server.Sockets.Sockets);
    }

    [Fact]
    public async Task Middleware_AsyncDelay_PendingConnectClosedAtTimeout_CleansPreConnectWithoutLeakingTimers()
    {
        await using var fixture = await TestFixture.CreateAsync(connectTimeout: 70);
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
        var receiveTask = fixture.Connection.ReceivePacketAsync(Message("0{\"slow\":true}"));
        Assert.False(receiveTask.IsCompleted);
        Assert.Equal(1, fixture.Server.Sockets.PreConnectSocketCount);

        fixture.Time.AdvanceMilliseconds(69);
        Assert.False(client.IsClosed);
        Assert.Equal(1, fixture.Server.Sockets.PreConnectSocketCount);

        fixture.Time.AdvanceMilliseconds(1);
        Assert.True(client.IsClosed);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.DoesNotContain(MessagePackets(fixture), packet => packet.Data.StartsWith('0'));

        // Timeout cleanup must release the middleware wait without releasing the gate.
        await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        gate.SetResult();
        await Task.Yield();

        Assert.False(connectionCalled);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.DoesNotContain(MessagePackets(fixture), packet => packet.Data.StartsWith('0'));
    }

    [Fact]
    public async Task Handshake_HydratesFromEngineIoRequestAndConnectAuth_WithLowercaseHeaders()
    {
        await using var fixture = await TestFixture.CreateAsync(remoteAddress: "10.0.0.5");
        var request = new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = "?q=1&EIO=4&transport=websocket&name=hello%20world",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Host"] = "example.test",
                ["Authorization"] = "Bearer header-token",
                ["X-Custom"] = "custom-value",
                ["Origin"] = "https://client.example",
            },
            RemoteAddress = "10.0.0.5",
            Secure = true,
        };
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });

        fixture.Time.AdvanceMilliseconds(25);
        await using var client = new SocketIoClient(
            fixture.Connection,
            fixture.Options,
            fixture.Server,
            request);

        await fixture.Connection.ReceivePacketAsync(
            Message("0{\"token\":\"abc\",\"nested\":{\"n\":1}}"));

        var handshake = socket!.Handshake;
        Assert.Equal("abc", handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal(1L, handshake.Auth["nested"]!["n"]!.GetValue<long>());
        Assert.Equal("Bearer header-token", handshake.Headers["authorization"]);
        Assert.Equal("Bearer header-token", handshake.Headers["Authorization"]);
        Assert.Equal("custom-value", handshake.Headers["x-custom"]);
        Assert.Equal("example.test", handshake.Headers["host"]);
        Assert.Equal("https://client.example", handshake.Headers["origin"]);
        Assert.All(handshake.Headers.Keys, key => Assert.Equal(key.ToLowerInvariant(), key));
        Assert.Equal("1", handshake.Query["q"]);
        Assert.Equal("4", handshake.Query["EIO"]);
        Assert.Equal("websocket", handshake.Query["transport"]);
        Assert.Equal("hello world", handshake.Query["name"]);
        Assert.Equal("10.0.0.5", handshake.Address);
        Assert.Equal(fixture.Time.Start.AddMilliseconds(25).ToUnixTimeMilliseconds(), handshake.Issued);
        Assert.Equal("/socket.io/?q=1&EIO=4&transport=websocket&name=hello%20world", handshake.Url);
        Assert.True(handshake.Secure);
        Assert.True(handshake.Xdomain);
        Assert.Equal("10.0.0.5", socket.Conn.RemoteAddress);
        Assert.False(client.IsClosed);
    }

    [Fact]
    public async Task Handshake_TemplateNormalizesHeaderNames_AndConnectAuthOverridesTemplateAuth()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var template = new SocketIoHandshake
        {
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Authorization"] = "Bearer template-token",
                ["X-Trace-Id"] = "trace-1",
            },
            Query = new Dictionary<string, string>(StringComparer.Ordinal) { ["Q"] = "One" },
            Address = "192.0.2.9",
            Url = "/custom?Q=One",
            Secure = true,
            Xdomain = false,
            Auth = new JsonObject { ["template"] = "ignored" },
        };
        SocketIoSocket? socket = null;
        fixture.Server.Of("/custom").OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });

        await using var client = new SocketIoClient(
            fixture.Connection,
            fixture.Options,
            fixture.Server,
            template);
        await fixture.Connection.ReceivePacketAsync(Message("0/custom,{\"token\":\"connect\"}"));

        Assert.NotNull(socket);
        var handshake = socket!.Handshake;
        Assert.All(handshake.Headers.Keys, key => Assert.Equal(key.ToLowerInvariant(), key));
        Assert.Equal("Bearer template-token", handshake.Headers["authorization"]);
        Assert.Equal("trace-1", handshake.Headers["x-trace-id"]);
        Assert.Equal("One", handshake.Query["Q"]);
        Assert.Equal("192.0.2.9", handshake.Address);
        Assert.Equal("/custom?Q=One", handshake.Url);
        Assert.True(handshake.Secure);
        Assert.False(handshake.Xdomain);
        Assert.Equal("connect", handshake.Auth["token"]!.GetValue<string>());
        Assert.False(handshake.Auth.ContainsKey("template"));
    }

    [Fact]
    public async Task Lifecycle_ClientNamespaceDisconnect_EmitsDisconnectingThenDisconnect_WithRoomsAndCleanupTiming()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var events = new List<string>();
        var disconnectingRooms = new HashSet<string>(StringComparer.Ordinal);
        var disconnectRooms = new HashSet<string>(StringComparer.Ordinal);
        var connectedDuringDisconnecting = false;
        var connectedDuringDisconnect = true;
        var namespaceContainsDuringDisconnecting = false;
        var namespaceContainsDuringDisconnect = true;
        var nsp = fixture.Server.Sockets;

        nsp.OnConnection(async socket =>
        {
            socket.On("disconnecting", context =>
            {
                events.Add($"disconnecting:{context.Args[0]}");
                disconnectingRooms = socket.Rooms.ToHashSet(StringComparer.Ordinal);
                connectedDuringDisconnecting = socket.Connected;
                namespaceContainsDuringDisconnecting = nsp.Sockets.ContainsKey(socket.Id);
                return Task.CompletedTask;
            });
            socket.On("disconnect", context =>
            {
                events.Add($"disconnect:{context.Args[0]}");
                disconnectRooms = socket.Rooms.ToHashSet(StringComparer.Ordinal);
                connectedDuringDisconnect = socket.Connected;
                namespaceContainsDuringDisconnect = nsp.Sockets.ContainsKey(socket.Id);
                return Task.CompletedTask;
            });
            await socket.JoinAsync(new[] { "room-a", "room-b" });
        });

        var client = await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        var socket = Assert.Single(nsp.Sockets).Value;
        Assert.True(socket.Connected);
        Assert.True(socket.Rooms.SetEquals(new[] { socket.Id, "room-a", "room-b" }));
        Assert.True(nsp.Adapter.Sids[socket.Id].SetEquals(new[] { socket.Id, "room-a", "room-b" }));
        Assert.True(nsp.Adapter.Rooms["room-a"].SetEquals(new[] { socket.Id }));

        await fixture.Connection.ReceivePacketAsync(Message("1"));

        Assert.Equal(
            new[]
            {
                "disconnecting:client namespace disconnect",
                "disconnect:client namespace disconnect",
            },
            events);
        Assert.True(connectedDuringDisconnecting);
        Assert.True(namespaceContainsDuringDisconnecting);
        Assert.True(disconnectingRooms.SetEquals(new[] { socket.Id, "room-a", "room-b" }));
        Assert.False(connectedDuringDisconnect);
        Assert.False(namespaceContainsDuringDisconnect);
        Assert.Empty(disconnectRooms);
        Assert.Empty(socket.Rooms);
        Assert.False(socket.Connected);
        Assert.Empty(nsp.Sockets);
        Assert.Empty(nsp.Adapter.Sids);
        Assert.Empty(nsp.Adapter.Rooms);
        Assert.Null(client.GetSocket("/"));
        Assert.False(client.IsClosed);
        Assert.Equal(1, fixture.Time.ActiveTimerCount); // Engine.IO ping timer only

        await socket.JoinAsync("after-disconnect");
        Assert.Empty(socket.Rooms);
        Assert.DoesNotContain("after-disconnect", nsp.Adapter.Rooms.Keys);
    }

    [Fact]
    public async Task Lifecycle_TransportCloseAndTransportError_MapNodeReasonStringsAndDescription()
    {
        await using (var closeFixture = await TestFixture.CreateAsync())
        {
            var events = new List<string>();
            closeFixture.Server.Sockets.OnConnection(socket =>
            {
                socket.On("disconnecting", context =>
                {
                    events.Add($"disconnecting:{context.Args[0]}");
                    return Task.CompletedTask;
                });
                socket.On("disconnect", context =>
                {
                    events.Add($"disconnect:{context.Args[0]}");
                    return Task.CompletedTask;
                });
                return Task.CompletedTask;
            });
            var closeClient = await closeFixture.ConnectClientAsync();
            await closeFixture.Connection.ReceivePacketAsync(Message("0{}"));

            await closeFixture.Connection.HandleTransportCloseAsync();
            await closeClient.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(
                new[]
                {
                    "disconnecting:transport close",
                    "disconnect:transport close",
                },
                events);
            Assert.Empty(closeFixture.Server.Sockets.Sockets);
            Assert.Empty(closeFixture.Server.Sockets.Adapter.Rooms);
            Assert.Equal(0, closeFixture.Time.ActiveTimerCount);
        }

        await using (var errorFixture = await TestFixture.CreateAsync())
        {
            var observedDescription = new List<string?>();
            errorFixture.Server.Sockets.OnConnection(socket =>
            {
                socket.On("disconnecting", context =>
                {
                    observedDescription.Add(context.Args.Length > 1 ? context.Args[1] as string : null);
                    return Task.CompletedTask;
                });
                return Task.CompletedTask;
            });
            var errorClient = await errorFixture.ConnectClientAsync();
            await errorFixture.Connection.ReceivePacketAsync(Message("0{}"));

            await errorFixture.Connection.HandleTransportErrorAsync("socket hang up");
            await errorClient.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(new string?[] { "socket hang up" }, observedDescription);
            Assert.Empty(errorFixture.Server.Sockets.Sockets);
            Assert.Equal(0, errorFixture.Time.ActiveTimerCount);
        }
    }

    [Fact]
    public async Task Lifecycle_SlowMiddlewareBeyondTimeout_WithSocketNamespace_CleansPreConnectAndDoesNotConnect()
    {
        await using var fixture = await TestFixture.CreateAsync(connectTimeout: 70);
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
        var receiveTask = fixture.Connection.ReceivePacketAsync(Message("0{\"slow\":true}"));
        fixture.Time.AdvanceMilliseconds(70);
        Assert.True(client.IsClosed);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);

        // Timeout cleanup must release the middleware wait without releasing the gate.
        await receiveTask.WaitAsync(TimeSpan.FromSeconds(5));
        gate.SetResult();
        await Task.Yield();
        Assert.False(connectionCalled);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.DoesNotContain(MessagePackets(fixture), packet => packet.Data.StartsWith('0'));
    }

    [Fact]
    public async Task Lifecycle_MalformedPacket_ClosesWithParseError_AndCleansSocketAndRooms()
    {
        await using var fixture = await TestFixture.CreateAsync();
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
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        Assert.Single(fixture.Server.Sockets.Sockets);

        await fixture.Connection.ReceivePacketAsync(Message("not-a-valid-socketio-packet"));
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(client.IsClosed);
        Assert.Equal("parse error", Assert.Single(reasons));
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Empty(fixture.Server.Sockets.Adapter.Rooms);
        Assert.Empty(fixture.Server.Sockets.Adapter.Sids);
        Assert.Equal(0, fixture.Server.Sockets.PreConnectSocketCount);
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task SocketData_IsMutableReplaceableAndJsonSerializable()
    {
        await using var fixture = await TestFixture.CreateAsync();
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));

        Assert.NotNull(socket);
        Assert.Empty(socket!.Data);

        socket.Data["role"] = "local";
        socket.Data["n"] = 1;
        Assert.Equal("{\"role\":\"local\",\"n\":1}", socket.Data.ToJsonString());

        var replacement = new JsonObject
        {
            ["role"] = "worker",
            ["nested"] = new JsonObject { ["ok"] = true },
        };
        socket.Data = replacement;

        Assert.Same(replacement, socket.Data);
        Assert.Equal("{\"role\":\"worker\",\"nested\":{\"ok\":true}}", socket.Data.ToJsonString());

        var fetched = await fixture.Server.Sockets.Adapter.FetchSockets(new BroadcastOptions());
        var entry = Assert.Single(fetched);
        Assert.Same(replacement, entry.Data);
        Assert.Equal("worker", entry.Data["role"]!.GetValue<string>());
        Assert.Throws<ArgumentNullException>(() => socket.Data = null!);
    }

    [Fact]
    public async Task Rooms_AutoJoinIdRoom_JoinLeaveCollections_AndRejectNullRooms()
    {
        await using var fixture = await TestFixture.CreateAsync();
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        var connectedSocket = socket!;
        var adapter = fixture.Server.Sockets.Adapter;

        Assert.True(connectedSocket.Rooms.SetEquals(new[] { connectedSocket.Id }));
        Assert.True(adapter.Sids[connectedSocket.Id].SetEquals(new[] { connectedSocket.Id }));

        await connectedSocket.JoinAsync("room-1");
        await connectedSocket.JoinAsync(new[] { "room-1", "room-2", "room-2" });

        Assert.True(connectedSocket.Rooms.SetEquals(new[] { connectedSocket.Id, "room-1", "room-2" }));
        Assert.True(adapter.Rooms["room-1"].SetEquals(new[] { connectedSocket.Id }));
        Assert.True(adapter.Rooms["room-2"].SetEquals(new[] { connectedSocket.Id }));

        await connectedSocket.LeaveAsync("room-1");
        Assert.True(connectedSocket.Rooms.SetEquals(new[] { connectedSocket.Id, "room-2" }));
        Assert.DoesNotContain("room-1", adapter.Rooms.Keys);

        await connectedSocket.LeaveAsync(new[] { "room-2" });
        Assert.True(connectedSocket.Rooms.SetEquals(new[] { connectedSocket.Id }));

        string? nullRoom = null;
        await Assert.ThrowsAsync<ArgumentNullException>(() => connectedSocket.JoinAsync(nullRoom!));
        await Assert.ThrowsAsync<ArgumentNullException>(() => connectedSocket.LeaveAsync(nullRoom!));
    }

    [Fact]
    public async Task Listeners_OnOnceOffListenersCountRemoveAll_AndOnAnyRegistration()
    {
        await using var fixture = await TestFixture.CreateAsync();
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        var connectedSocket = socket!;

        // Node Socket constructor registers a no-op error listener to avoid crashes.
        Assert.Equal(1, connectedSocket.ListenerCount("error"));
        Assert.Single(connectedSocket.Listeners("error"));

        SocketIoEventHandler listener1 = context => Task.CompletedTask;
        SocketIoEventHandler listener2 = context => Task.CompletedTask;
        SocketIoEventHandler onceListener = context => Task.CompletedTask;

        connectedSocket.On("ev", listener1);
        connectedSocket.On("ev", listener2);
        Assert.Equal(2, connectedSocket.ListenerCount("ev"));
        var listeners = connectedSocket.Listeners("ev");
        Assert.Equal(new[] { listener1, listener2 }, listeners);
        Assert.Same(listener1, listeners[0]);
        Assert.Same(listener2, listeners[1]);

        connectedSocket.Once("once-ev", onceListener);
        Assert.Equal(1, connectedSocket.ListenerCount("once-ev"));
        Assert.Same(onceListener, Assert.Single(connectedSocket.Listeners("once-ev")));

        connectedSocket.Off("ev", listener2);
        Assert.Equal(1, connectedSocket.ListenerCount("ev"));
        Assert.Same(listener1, Assert.Single(connectedSocket.Listeners("ev")));

        connectedSocket.Off("ev", null);
        Assert.Equal(0, connectedSocket.ListenerCount("ev"));

        connectedSocket.On("ev2", listener2);
        connectedSocket.RemoveAllListeners("ev2");
        Assert.Equal(0, connectedSocket.ListenerCount("ev2"));

        connectedSocket.On("ev3", listener1);
        connectedSocket.On("ev4", listener2);
        connectedSocket.RemoveAllListeners();
        Assert.Equal(0, connectedSocket.ListenerCount("ev3"));
        Assert.Equal(0, connectedSocket.ListenerCount("ev4"));
        Assert.Equal(0, connectedSocket.ListenerCount("error"));

        SocketIoEventHandler anyListener = context => Task.CompletedTask;
        connectedSocket.OnAny(anyListener);
        Assert.Equal(1, connectedSocket.AnyListenerCount);
        connectedSocket.OnAny(anyListener);
        Assert.Equal(2, connectedSocket.AnyListenerCount);
        connectedSocket.On("ev", listener1);
        Assert.Equal(1, connectedSocket.ListenerCount("ev"));

        // Node parity: removeAllListeners() does not clear the separate onAny listener list.
        connectedSocket.RemoveAllListeners();
        Assert.Equal(0, connectedSocket.ListenerCount("ev"));
        Assert.Equal(2, connectedSocket.AnyListenerCount);
    }

    [Fact]
    public async Task Listeners_OnceDisconnectHandler_IsInvokedOnceAndRemoved()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var calls = 0;
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            connected.Once("disconnect", context =>
            {
                calls++;
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));

        await fixture.Connection.ReceivePacketAsync(Message("1"));

        Assert.Equal(1, calls);
        Assert.Equal(0, socket!.ListenerCount("disconnect"));
        Assert.Empty(socket.Listeners("disconnect"));
    }

    [Fact]
    public async Task ReservedEvents_EmitThrowsNodeMessage_WithoutSendingPackets()
    {
        await using var fixture = await TestFixture.CreateAsync();
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        fixture.Transport.Sent.Clear();

        foreach (var eventName in new[]
                 {
                     "connect", "connect_error", "disconnect", "disconnecting", "newListener", "removeListener",
                 })
        {
            var emitError = await Assert.ThrowsAsync<ArgumentException>(
                () => socket!.EmitAsync(eventName, Array.Empty<object?>()));
            Assert.Equal($"\"{eventName}\" is a reserved event name", emitError.Message);

            var ackError = await Assert.ThrowsAsync<ArgumentException>(
                () => socket!.EmitWithAckAsync(eventName, Array.Empty<object?>(), 100));
            Assert.Equal($"\"{eventName}\" is a reserved event name", ackError.Message);
        }

        Assert.Empty(MessagePackets(fixture));
    }

    [Fact]
    public async Task SocketError_DefaultNoopListener_AndRegisteredErrorListenerReceiveException()
    {
        await using var fixture = await TestFixture.CreateAsync();
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        var connectedSocket = socket!;

        Assert.Equal(1, connectedSocket.ListenerCount("error"));
        await connectedSocket.RaiseErrorAsync(new InvalidOperationException("unobserved"));

        var received = new List<SocketIoEventContext>();
        connectedSocket.On("error", context =>
        {
            received.Add(context);
            return Task.CompletedTask;
        });
        var expected = new InvalidOperationException("boom");
        await connectedSocket.RaiseErrorAsync(expected);

        var context = Assert.Single(received);
        Assert.Equal("error", context.EventName);
        Assert.Same(expected, Assert.Single(context.Args));
        Assert.Null(context.Ack);
        Assert.Equal(2, connectedSocket.ListenerCount("error"));
    }

    [Fact]
    public async Task SocketConn_ExposesRemoteAddressAndInboundPacketEvents_ExcludesServerPing()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var observed = new List<EngineIoPacket>();
        SocketIoSocket? socket = null;
        fixture.Server.Sockets.OnConnection(connected =>
        {
            socket = connected;
            connected.Conn.Packet += observed.Add;
            return Task.CompletedTask;
        });
        await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        var connectedSocket = socket!;

        Assert.Equal("127.0.0.1", connectedSocket.Conn.RemoteAddress);

        await fixture.Connection.ReceivePacketAsync(Message("2[\"probe\",\"hi\"]"));
        await fixture.Connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Pong, string.Empty));

        Assert.Equal(2, observed.Count);
        Assert.Equal(EngineIoPacketType.Message, observed[0].Type);
        Assert.Equal("2[\"probe\",\"hi\"]", observed[0].Data);
        Assert.Equal(EngineIoPacketType.Pong, observed[1].Type);

        var beforePing = observed.Count;
        fixture.Time.AdvanceMilliseconds(25_000);
        Assert.Equal(beforePing, observed.Count);
    }

    [Fact]
    public async Task DisconnectAsync_False_SendsDisconnectForNamespaceOnly_KeepsConnectionAndOtherNamespaces()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var rootEvents = new List<string>();
        var sdtusEvents = new List<string>();
        SocketIoSocket? rootSocket = null;
        SocketIoSocket? sdtusSocket = null;

        fixture.Server.Sockets.OnConnection(socket =>
        {
            rootSocket = socket;
            socket.On("disconnecting", context =>
            {
                rootEvents.Add($"disconnecting:{context.Args[0]}");
                return Task.CompletedTask;
            });
            socket.On("disconnect", context =>
            {
                rootEvents.Add($"disconnect:{context.Args[0]}");
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });
        var sdtus = fixture.Server.Of("/sdtus");
        sdtus.OnConnection(socket =>
        {
            sdtusSocket = socket;
            socket.On("disconnect", context =>
            {
                sdtusEvents.Add($"disconnect:{context.Args[0]}");
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{}"));
        Assert.NotNull(rootSocket);
        Assert.NotNull(sdtusSocket);
        fixture.Transport.Sent.Clear();

        await rootSocket!.DisconnectAsync(false);

        Assert.Equal(
            new[]
            {
                "disconnecting:server namespace disconnect",
                "disconnect:server namespace disconnect",
            },
            rootEvents);
        Assert.Empty(sdtusEvents);
        Assert.Equal("1", Assert.Single(MessagePackets(fixture)).Data);
        Assert.Null(client.GetSocket("/"));
        Assert.Same(sdtusSocket, client.GetSocket("/sdtus"));
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Single(sdtus.Sockets);
        Assert.False(rootSocket.Connected);
        Assert.True(sdtusSocket!.Connected);
        Assert.False(client.IsClosed);
        Assert.False(fixture.Connection.IsClosed);

        fixture.Transport.Sent.Clear();
        await rootSocket.DisconnectAsync(false);
        Assert.Empty(fixture.Transport.Sent);
        Assert.Empty(MessagePackets(fixture));
    }

    [Fact]
    public async Task DisconnectAsync_True_DisconnectsAllNamespacesWithServerReason_AndClosesConnection()
    {
        await using var fixture = await TestFixture.CreateAsync();
        var events = new List<string>();
        SocketIoSocket? rootSocket = null;
        SocketIoSocket? sdtusSocket = null;

        fixture.Server.Sockets.OnConnection(socket =>
        {
            rootSocket = socket;
            socket.On("disconnecting", context =>
            {
                events.Add($"/:disconnecting:{context.Args[0]}");
                return Task.CompletedTask;
            });
            socket.On("disconnect", context =>
            {
                events.Add($"/:disconnect:{context.Args[0]}");
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });
        fixture.Server.Of("/sdtus").OnConnection(socket =>
        {
            sdtusSocket = socket;
            socket.On("disconnecting", context =>
            {
                events.Add($"/sdtus:disconnecting:{context.Args[0]}");
                return Task.CompletedTask;
            });
            socket.On("disconnect", context =>
            {
                events.Add($"/sdtus:disconnect:{context.Args[0]}");
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });

        var client = await fixture.ConnectClientAsync();
        await fixture.Connection.ReceivePacketAsync(Message("0{}"));
        await fixture.Connection.ReceivePacketAsync(Message("0/sdtus,{}"));
        fixture.Transport.Sent.Clear();

        await rootSocket!.DisconnectAsync(true);

        Assert.Equal(
            new[]
            {
                "/:disconnecting:server namespace disconnect",
                "/:disconnect:server namespace disconnect",
                "/sdtus:disconnecting:server namespace disconnect",
                "/sdtus:disconnect:server namespace disconnect",
            },
            events);
        Assert.True(client.IsClosed);
        Assert.Equal("forced server close", client.CloseReason);
        Assert.True(fixture.Connection.IsClosed);
        Assert.Equal("forced close", fixture.Connection.CloseReason);
        Assert.Equal(1, fixture.Transport.CloseCount);
        Assert.Empty(client.Sockets);
        Assert.Empty(fixture.Server.Sockets.Sockets);
        Assert.Empty(fixture.Server.Of("/sdtus").Sockets);
        Assert.False(rootSocket.Connected);
        Assert.False(sdtusSocket!.Connected);
        var messages = MessagePackets(fixture);
        Assert.Contains(messages, packet => packet.Data == "1");
        Assert.Contains(messages, packet => packet.Data == "1/sdtus,");
        await client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, fixture.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task AdapterFactory_IsUsedPerNamespace_AndNamespaceExposesAdapterViews()
    {
        var time = new ManualTimeProvider();
        var created = new List<string>();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            AdapterFactory = ns =>
            {
                created.Add(ns.Name);
                return new InMemoryAdapter(ns, time);
            },
        };

        var server = new SocketIoServer(options);
        Assert.Equal(new[] { "/" }, created);
        var sdtus = server.Of("/sdtus");
        Assert.Equal(new[] { "/", "/sdtus" }, created);
        Assert.NotSame(server.Sockets.Adapter, sdtus.Adapter);
        Assert.IsType<InMemoryAdapter>(server.Sockets.Adapter);
        Assert.IsType<InMemoryAdapter>(sdtus.Adapter);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    private static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    private static EngineIoPacket[] MessagePackets(TestFixture fixture) =>
        fixture.Transport.Sent
            .Where(packet => packet.Type == EngineIoPacketType.Message)
            .ToArray();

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

        public static async Task<TestFixture> CreateAsync(
            int connectTimeout = 70,
            string remoteAddress = "127.0.0.1")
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
                "engine-sid-lifecycle-001",
                transport,
                options,
                remoteAddress);
            transport.Connection = connection;
            await connection.OpenAsync();
            return new TestFixture(time, transport, connection, options, server);
        }

        public Task<SocketIoClient> ConnectClientAsync()
        {
            Client = new SocketIoClient(Connection, Options, Server);
            return Task.FromResult(Client);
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
