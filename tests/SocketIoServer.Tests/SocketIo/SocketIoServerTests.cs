using System.Reflection;
using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.Redis;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;
using RedisFakePubSub = Queeny.Registry.Protocol.Tests.Redis.FakeRedisClassicPubSub;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoServer")]
public sealed class SocketIoServerTests
{
    [Fact]
    public void PublicSurface_ImplementsContract_ExposesConcreteEngineAndAccessors()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var server = new SocketIoServer(options);

        var contract = Assert.IsAssignableFrom<ISocketIoServer>(server);
        Assert.Same(options, server.Options);
        Assert.Equal(options.NormalizedPath, server.Path);
        Assert.Same(time, server.TimeProvider);
        Assert.Same(options.Diagnostics, server.Diagnostics);
        Assert.Same(server.Sockets, contract.Sockets);
        Assert.Equal("/", server.Sockets.Name);
        Assert.Same(server.Sockets, server.Of("/"));
        Assert.Same(server.Sockets, server.Of(string.Empty));
        Assert.IsType<EngineIoServer>(server.Engine);
        Assert.IsType<InMemoryAdapter>(server.Sockets.Adapter);
        Assert.Equal(0, server.Engine.ClientsCount);

        Assert.NotNull(typeof(SocketIoServer).GetConstructor(Type.EmptyTypes));
        Assert.NotNull(typeof(SocketIoServer).GetConstructor(new[] { typeof(SocketIoServerOptions) }));
        Assert.NotNull(typeof(SocketIoServer).GetConstructor(new[] { typeof(SocketIoServerOptions), typeof(TimeProvider) }));
        Assert.NotNull(typeof(SocketIoServer).GetConstructor(new[] { typeof(SocketIoServerOptions), typeof(EngineIoServer) }));
        Assert.NotNull(typeof(SocketIoServer).GetConstructor(new[] { typeof(SocketIoServerOptions), typeof(TimeProvider), typeof(EngineIoServer) }));
        Assert.Equal(typeof(EngineIoServer), typeof(SocketIoServer).GetProperty("Engine")!.PropertyType);
        Assert.Equal(typeof(SocketIoNamespace), typeof(SocketIoServer).GetProperty("Sockets")!.PropertyType);
        Assert.Equal(typeof(SocketIoServerOptions), typeof(SocketIoServer).GetProperty("Options")!.PropertyType);
        Assert.Equal(typeof(string), typeof(SocketIoServer).GetProperty("Path")!.PropertyType);

        foreach (var eventName in new[] { "ConnectionOpened", "PacketReceived", "ConnectionClosed", "ConnectionError" })
        {
            Assert.NotNull(typeof(EngineIoServer).GetEvent(eventName));
        }

        var source = File.ReadAllText(Path.Combine(FindRepoRoot(), "src", "SocketIoServer", "SocketIo", "SocketIoServer.cs"));
        Assert.DoesNotContain("TODO", source);
        Assert.DoesNotContain("FIXME", source);
    }

    [Fact]
    public async Task EndToEnd_EngineIoServer_WebSocket_FullStack_ConnectAuthMiddlewareEmitRoomsBroadcastFetchAndClose()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
        };
        var server = new SocketIoServer(options);
        var openEvents = new List<string>();
        var packetEvents = new List<EngineIoPacket>();
        var closeEvents = new List<(string Sid, string Reason)>();
        var errorEvents = new List<EngineIoConnectionErrorEventArgs>();
        server.Engine.ConnectionOpened += connection => openEvents.Add(connection.Sid);
        server.Engine.PacketReceived += (connection, packet) => packetEvents.Add(packet);
        server.Engine.ConnectionClosed += (connection, reason, _) => closeEvents.Add((connection.Sid, reason));
        server.Engine.ConnectionError += errorEvents.Add;

        var rootMiddlewareOrder = new List<string>();
        var rootConnected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        var sdtusConnected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        var receivedEvents = new List<object?[]>();
        var disconnectReasons = new List<object?>();

        server.Use(async (socket, next) =>
        {
            rootMiddlewareOrder.Add("server-use");
            Assert.Equal("abc", socket.Handshake.Auth["token"]!.GetValue<string>());
            await next();
        });
        server.Sockets.Use((socket, next) =>
        {
            rootMiddlewareOrder.Add("root-use");
            return next();
        });
        server.OnConnection(socket =>
        {
            rootMiddlewareOrder.Add("root-connection");
            rootConnected.TrySetResult(socket);
            socket.On("clientEv", context =>
            {
                lock (receivedEvents)
                {
                    receivedEvents.Add(context.Args);
                }

                return context.Ack is null ? Task.CompletedTask : context.Ack(new object?[] { "pong" });
            });
            socket.On("disconnect", context =>
            {
                lock (disconnectReasons)
                {
                    disconnectReasons.Add(context.Args[0]);
                }

                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });

        var sdtusNamespace = server.Of("/sdtus");
        sdtusNamespace.Use((socket, next) =>
        {
            Assert.Equal("d1", socket.Handshake.Auth["device"]!.GetValue<string>());
            return next();
        });
        sdtusNamespace.OnConnection(socket =>
        {
            sdtusConnected.TrySetResult(socket);
            socket.On("disconnect", context =>
            {
                lock (disconnectReasons)
                {
                    disconnectReasons.Add(context.Args[0]);
                }

                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });

        var request = new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = "?EIO=4&transport=websocket&q=1",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Upgrade"] = "websocket",
                ["Connection"] = "Upgrade",
                ["Origin"] = "https://client.example",
                ["X-Custom"] = "custom-value",
            },
            Body = Stream.Null,
            ContentLength = 0,
            RemoteAddress = "10.1.2.3",
            Secure = true,
        };

        var ws = new TestWebSocket();
        var serverTask = server.Engine.ProcessWebSocketAsync(request, ws);
        await ws.WaitForTextAsync(text => text.StartsWith('0')).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(1, server.Engine.ClientsCount);
        Assert.Single(openEvents);

        await ws.EnqueueTextAsync("40{\"token\":\"abc\"}");
        await ws.WaitForTextAsync(text => text.StartsWith("40{", StringComparison.Ordinal)).WaitAsync(TimeSpan.FromSeconds(5));
        var rootSocket = await rootConnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(new[] { "server-use", "root-use", "root-connection" }, rootMiddlewareOrder);
        Assert.Equal("abc", rootSocket.Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal("custom-value", rootSocket.Handshake.Headers["x-custom"]);
        Assert.Equal("1", rootSocket.Handshake.Query["q"]);
        Assert.Equal("4", rootSocket.Handshake.Query["EIO"]);
        Assert.Equal("websocket", rootSocket.Handshake.Query["transport"]);
        Assert.Equal("10.1.2.3", rootSocket.Handshake.Address);
        Assert.Equal("/socket.io/?EIO=4&transport=websocket&q=1", rootSocket.Handshake.Url);
        Assert.True(rootSocket.Handshake.Secure);
        Assert.True(rootSocket.Handshake.Xdomain);
        Assert.Equal(time.Start.ToUnixTimeMilliseconds(), rootSocket.Handshake.Issued);
        Assert.True(rootSocket.Connected);
        Assert.Same(rootSocket.Conn, (ISocketIoConnection)rootSocket.Conn);
        Assert.Equal("10.1.2.3", rootSocket.Conn.RemoteAddress);
        Assert.Single(server.Sockets.Sockets);
        Assert.Same(rootSocket, server.Sockets.Sockets[rootSocket.Id]);

        await ws.EnqueueTextAsync("40/sdtus,{\"token\":\"abc\",\"device\":\"d1\"}");
        await ws.WaitForTextAsync(text => text.StartsWith("40/sdtus,{", StringComparison.Ordinal)).WaitAsync(TimeSpan.FromSeconds(5));
        var sdtusSocket = await sdtusConnected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotEqual(rootSocket.Id, sdtusSocket.Id);
        Assert.Equal("/sdtus", sdtusNamespace.Name);
        Assert.Equal("d1", sdtusSocket.Handshake.Auth["device"]!.GetValue<string>());
        Assert.Same(server.Of("/sdtus").Sockets[sdtusSocket.Id], sdtusSocket);

        await rootSocket.JoinAsync("room-1");
        Assert.Contains(rootSocket.Id, rootSocket.Rooms);
        Assert.Contains("room-1", rootSocket.Rooms);
        var adapter = server.Sockets.Adapter;
        Assert.Contains("room-1", adapter.Rooms.Keys);
        Assert.Contains(rootSocket.Id, adapter.Rooms["room-1"]);
        Assert.Contains(rootSocket.Id, adapter.Sids.Keys);
        Assert.Equal(1, await adapter.ServerCountAsync());

        // Inbound client EVENT with ack -> handler ack response.
        await ws.EnqueueTextAsync("421[\"clientEv\",\"hi\"]");
        await ws.WaitForTextAsync(text => text.StartsWith("431[", StringComparison.Ordinal)).WaitAsync(TimeSpan.FromSeconds(5));
        var inbound = Assert.Single(receivedEvents);
        Assert.Equal(new object?[] { "hi" }, inbound);

        // Server emits with ack to the socket.
        var socketAckTask = rootSocket.EmitWithAckAsync("ask", new object?[] { "x" }, 1_000);
        var askFrame = await ws.WaitForTextAsync(text => text.StartsWith("42", StringComparison.Ordinal) && text.Contains("\"ask\"", StringComparison.Ordinal))
            .WaitAsync(TimeSpan.FromSeconds(5));
        var askId = ParseSioAckId(askFrame);
        await ws.EnqueueTextAsync($"43{askId}[\"ok\"]");
        var socketAck = await socketAckTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(socketAck.IsSuccess);
        Assert.Equal(new object?[] { "ok" }, socketAck.Args);

        // Broadcast with ack targeting the room.
        var broadcastTask = server.Sockets.To("room-1").Timeout(1_000).EmitWithAckAsync("bcast", new object?[] { "y" });
        var broadcastFrame = await ws.WaitForTextAsync(text => text.StartsWith("42", StringComparison.Ordinal) && text.Contains("\"bcast\"", StringComparison.Ordinal))
            .WaitAsync(TimeSpan.FromSeconds(5));
        var broadcastId = ParseSioAckId(broadcastFrame);
        await ws.EnqueueTextAsync($"43{broadcastId}[\"yes\"]");
        var broadcastResult = await broadcastTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.True(broadcastResult.IsSuccess);
        Assert.Equal(1, broadcastResult.ResponseCount);
        Assert.Equal(new object?[] { "yes" }, broadcastResult.Responses[0]);

        // Fetch sockets with local shape.
        var fetched = await server.FetchSocketsAsync();
        var fetchedSocket = Assert.Single(fetched);
        Assert.True(fetchedSocket.IsLocal);
        Assert.Equal(rootSocket.Id, fetchedSocket.Id);
        Assert.Contains("room-1", fetchedSocket.Rooms);
        Assert.Equal(rootSocket.Handshake.Url, fetchedSocket.Handshake.Url);

        // Server-side emit with the default in-memory adapter (zero peers, no local delivery).
        var localServerSideCalls = 0;
        server.OnServerSideEvent("peer-event", _ =>
        {
            localServerSideCalls++;
            return Task.CompletedTask;
        });
        var serverSideResult = await server.ServerSideEmitWithAckAsync("peer-event", new object?[] { "a" });
        Assert.True(serverSideResult.IsSuccess);
        Assert.Empty(serverSideResult.Responses);
        Assert.Equal(0, localServerSideCalls);

        // Engine connection_error event remains observable while sessions are open.
        var badResponse = await server.Engine.ProcessHttpRequestAsync(new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = "?EIO=4&transport=foo",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = Stream.Null,
            ContentLength = 0,
            RemoteAddress = "10.9.9.9",
        });
        Assert.Equal(400, badResponse.StatusCode);
        Assert.Single(errorEvents);
        Assert.Equal(1, server.Engine.ClientsCount);
        Assert.Contains(packetEvents, packet => packet.Type == EngineIoPacketType.Message && packet.Data == "0{\"token\":\"abc\"}");

        await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, server.Engine.ClientsCount);
        Assert.Empty(server.Sockets.Sockets);
        Assert.Empty(server.Of("/sdtus").Sockets);
        Assert.False(rootSocket.Connected);
        Assert.False(sdtusSocket.Connected);
        Assert.Equal(2, disconnectReasons.Count(reason => Equals(reason, "server shutting down")));
        Assert.Single(closeEvents);
        Assert.Equal("forced close", closeEvents[0].Reason);
        await serverTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, time.ActiveTimerCount);

        await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(2, disconnectReasons.Count);
    }

    [Fact]
    public async Task EndToEnd_EngineIoServer_Polling_ConnectsWithHandshakeMetadata()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time, ConnectTimeout = 5_000 };
        var server = new SocketIoServer(options);
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var openResponse = await server.Engine.ProcessHttpRequestAsync(new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = "?EIO=4&transport=polling",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["X-Header"] = "poll-value",
            },
            Body = Stream.Null,
            ContentLength = 0,
            RemoteAddress = "192.0.2.5",
        });
        Assert.Equal(200, openResponse.StatusCode);
        var openBody = Encoding.UTF8.GetString(openResponse.Body);
        Assert.StartsWith("0", openBody);
        using var openDocument = JsonDocument.Parse(openBody[1..]);
        var sid = openDocument.RootElement.GetProperty("sid").GetString()!;

        var postResponse = await server.Engine.ProcessHttpRequestAsync(PollingPost(sid, "40{\"token\":\"poll\"}"));
        Assert.Equal(200, postResponse.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(postResponse.Body));
        var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("poll", socket.Handshake.Auth["token"]!.GetValue<string>());
        Assert.Equal("poll-value", socket.Handshake.Headers["x-header"]);
        Assert.Equal("192.0.2.5", socket.Handshake.Address);
        Assert.Equal("192.0.2.5", socket.Conn.RemoteAddress);

        var pollResponse = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid));
        var pollBody = Encoding.UTF8.GetString(pollResponse.Body);
        Assert.StartsWith("40{", pollBody);
        Assert.Contains(socket.Id, pollBody);

        await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(socket.Connected);
        Assert.Equal(0, server.Engine.ClientsCount);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task CloseAsync_IsolatesAdapterCloseFailure_AndStillClosesEngine()
    {
        var time = new ManualTimeProvider();
        var server = new SocketIoServer(new SocketIoServerOptions
        {
            TimeProvider = time,
            AdapterFactory = ns => new ThrowingCloseAdapter(ns),
        });

        await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(0, server.Engine.ClientsCount);
        Assert.True(((ISocketIoServer)server).Engine is EngineIoServer);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task CloseAsync_ClosesSocketsAdaptersAndEngine_IsIdempotent_AndSurfacesEngineCloseErrors()
    {
        var time = new ManualTimeProvider();
        var log = new List<string>();
        var adapters = new Dictionary<string, LoggingAdapter>(StringComparer.Ordinal);
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
            AdapterFactory = ns =>
            {
                var adapter = new LoggingAdapter(ns, time, log);
                adapters[ns.Name] = adapter;
                return adapter;
            },
        };
        var server = new SocketIoServer(options);
        log.Clear();
        server.Engine.ConnectionClosed += (connection, reason, _) => log.Add($"engine-closed:{reason}");
        server.OnConnection(socket =>
        {
            socket.On("disconnect", context =>
            {
                log.Add($"socket-disconnect:{context.Args[0]}");
                return Task.CompletedTask;
            });
            return Task.CompletedTask;
        });

        var client = await ConnectRootAsync(server);
        Assert.Equal(1, server.Engine.ClientsCount);

        await Task.WhenAll(server.CloseAsync(), server.CloseAsync()).WaitAsync(TimeSpan.FromSeconds(5));
        await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));

        var disconnectIndex = log.FindIndex(entry => entry == "socket-disconnect:server shutting down");
        var adapterIndex = log.FindIndex(entry => entry == "adapter-close:/");
        var engineIndex = log.FindIndex(entry => entry.StartsWith("engine-closed:", StringComparison.Ordinal));
        Assert.True(disconnectIndex >= 0, "socket disconnect with server shutting down was not logged");
        Assert.True(adapterIndex > disconnectIndex, "adapter must close after sockets disconnect");
        Assert.True(engineIndex > adapterIndex, "engine must close after adapters");
        Assert.Equal(1, log.Count(entry => entry == "socket-disconnect:server shutting down"));
        Assert.Equal(1, log.Count(entry => entry == "adapter-close:/"));
        Assert.Equal(1, adapters["/"].CloseCount);
        Assert.Equal(0, server.Engine.ClientsCount);
        await client.ServerTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal(0, time.ActiveTimerCount);

        // Adapter close failures are isolated; engine close still runs and its errors surface.
        var fakeEngine = new ThrowingCloseEngine();
        var failingServer = new SocketIoServer(options, (IEngineIoServer)fakeEngine);
        var error = await Assert.ThrowsAsync<InvalidOperationException>(() => failingServer.CloseAsync());
        Assert.Equal("engine close failed", error.Message);
        Assert.Equal(1, fakeEngine.CloseCalls);
    }

    [Fact]
    public async Task SetAdapter_ReinitializesNamespaces_NewNamespacesUseNewFactory_AndRejectsInvalidFactories()
    {
        var time = new ManualTimeProvider();
        var initial = new List<TrackingAdapter>();
        var replacement = new List<TrackingAdapter>();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            AdapterFactory = ns =>
            {
                var adapter = new TrackingAdapter(ns, time);
                initial.Add(adapter);
                return adapter;
            },
        };
        var server = new SocketIoServer(options);
        var alpha = server.Of("/alpha");
        Assert.Equal(2, initial.Count);
        var originalRoot = server.Sockets.Adapter;
        var originalAlpha = alpha.Adapter;
        foreach (var adapter in initial)
        {
            adapter.ResetCounts();
        }

        Func<SocketIoNamespace, IAdapter> replacementFactory = ns =>
        {
            var adapter = new TrackingAdapter(ns, time);
            replacement.Add(adapter);
            return adapter;
        };

        server.SetAdapter(replacementFactory);

        Assert.Equal(2, replacement.Count);
        Assert.Equal(new[] { "/", "/alpha" }, replacement.Select(adapter => adapter.NamespaceName).OrderBy(name => name, StringComparer.Ordinal).ToArray());
        Assert.All(replacement, adapter => Assert.Equal(1, adapter.InitCount));
        Assert.IsType<TrackingAdapter>(server.Sockets.Adapter);
        Assert.IsType<TrackingAdapter>(alpha.Adapter);
        Assert.NotSame(originalRoot, server.Sockets.Adapter);
        Assert.NotSame(originalAlpha, alpha.Adapter);
        Assert.All(initial, adapter => Assert.Equal(0, adapter.InitCount));

        var beta = server.Of("/beta");
        Assert.Equal(3, replacement.Count);
        Assert.Equal("/beta", replacement[^1].NamespaceName);
        Assert.Equal(1, replacement[^1].InitCount);
        Assert.Same(beta.Adapter, beta.Adapter); // no-op reference check

        var beforeNull = server.Sockets.Adapter;
        var beforeAlpha = alpha.Adapter;
        Assert.Throws<ArgumentNullException>(() => server.SetAdapter(null!));
        Assert.Same(beforeNull, server.Sockets.Adapter);
        Assert.Same(beforeAlpha, alpha.Adapter);

        Assert.Throws<InvalidOperationException>(() => server.SetAdapter(_ => null!));
        Assert.Same(beforeNull, server.Sockets.Adapter);
        Assert.Same(beforeAlpha, alpha.Adapter);
        Assert.Equal(beforeNull, server.Of("/").Adapter);

        var afterThrowingFactory = server.Sockets.Adapter;
        Assert.Throws<InvalidOperationException>(() => server.SetAdapter(ns =>
        {
            if (string.Equals(ns.Name, "/alpha", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("bad adapter factory");
            }

            return new TrackingAdapter(ns, time);
        }));
        Assert.Same(afterThrowingFactory, server.Sockets.Adapter);
        Assert.Same(beforeAlpha, alpha.Adapter);

        await server.CloseAsync();
    }

    [Fact]
    public async Task SetAdapter_ClosesPartiallyCreatedAdaptersOnFailure_AndClosesReplacedAdaptersOnSwap()
    {
        var time = new ManualTimeProvider();
        var initial = new List<TrackingAdapter>();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            AdapterFactory = ns =>
            {
                var adapter = new TrackingAdapter(ns, time);
                initial.Add(adapter);
                return adapter;
            },
        };
        var server = new SocketIoServer(options);
        var alpha = server.Of("/alpha");
        Assert.Equal(2, initial.Count);
        foreach (var adapter in initial)
        {
            adapter.ResetCounts();
        }

        var partialThrow = new List<TrackingAdapter>();
        var throwError = Assert.Throws<InvalidOperationException>(() => server.SetAdapter(ns =>
        {
            if (string.Equals(ns.Name, "/alpha", StringComparison.Ordinal))
            {
                throw new InvalidOperationException("factory failed");
            }

            var adapter = new TrackingAdapter(ns, time);
            partialThrow.Add(adapter);
            return adapter;
        }));
        Assert.Equal("factory failed", throwError.Message);
        var createdBeforeThrow = Assert.Single(partialThrow);
        Assert.Equal("/", createdBeforeThrow.NamespaceName);
        Assert.Equal(1, createdBeforeThrow.CloseCount);
        Assert.All(initial, adapter => Assert.Equal(0, adapter.CloseCount));
        Assert.Same(initial[0], server.Sockets.Adapter);
        Assert.Same(initial[1], alpha.Adapter);

        var partialNull = new List<TrackingAdapter>();
        var nullError = Assert.Throws<InvalidOperationException>(() => server.SetAdapter(ns =>
        {
            if (string.Equals(ns.Name, "/alpha", StringComparison.Ordinal))
            {
                return null!;
            }

            var adapter = new TrackingAdapter(ns, time);
            partialNull.Add(adapter);
            return adapter;
        }));
        Assert.Equal("AdapterFactory returned null.", nullError.Message);
        var createdBeforeNull = Assert.Single(partialNull);
        Assert.Equal(1, createdBeforeNull.CloseCount);
        Assert.All(initial, adapter => Assert.Equal(0, adapter.CloseCount));

        var replacement = new List<TrackingAdapter>();
        server.SetAdapter(ns =>
        {
            var adapter = new TrackingAdapter(ns, time);
            replacement.Add(adapter);
            return adapter;
        });

        Assert.Equal(2, replacement.Count);
        Assert.All(replacement, adapter => Assert.Equal(0, adapter.CloseCount));
        Assert.All(replacement, adapter => Assert.Equal(1, adapter.InitCount));
        Assert.All(initial, adapter => Assert.Equal(1, adapter.CloseCount));
        Assert.All(initial, adapter => Assert.Equal(0, adapter.InitCount));
        Assert.Same(replacement[0], server.Sockets.Adapter);
        Assert.Same(replacement[1], alpha.Adapter);

        await server.CloseAsync();
        Assert.All(initial, adapter => Assert.Equal(1, adapter.CloseCount));
        Assert.All(replacement, adapter => Assert.Equal(1, adapter.CloseCount));
    }

    [Fact]
    public async Task SetAdapter_WhenServerClosesDuringCreation_ClosesCreatedAdaptersAndRejects()
    {
        var time = new ManualTimeProvider();
        var server = new SocketIoServer(new SocketIoServerOptions { TimeProvider = time });
        var alpha = server.Of("/alpha");
        var created = new List<TrackingAdapter>();
        Task? closeTask = null;
        var error = Assert.Throws<InvalidOperationException>(() => server.SetAdapter(ns =>
        {
            var adapter = new TrackingAdapter(ns, time);
            created.Add(adapter);
            closeTask ??= server.CloseAsync();
            return adapter;
        }));

        Assert.Equal("SocketIoServer is closed.", error.Message);
        Assert.Equal(2, created.Count);
        Assert.All(created, adapter => Assert.Equal(1, adapter.CloseCount));
        Assert.IsType<InMemoryAdapter>(server.Sockets.Adapter);
        Assert.IsType<InMemoryAdapter>(alpha.Adapter);
        Assert.NotNull(closeTask);
        await closeTask!.WaitAsync(TimeSpan.FromSeconds(5));

        var invoked = 0;
        Assert.Throws<InvalidOperationException>(() => server.SetAdapter(ns =>
        {
            invoked++;
            return new TrackingAdapter(ns, time);
        }));
        Assert.Equal(0, invoked);
    }

    [Fact]
    public async Task SetAdapter_SwapsRedisAdapters_ClosesReplacedSubscriptionsAndDetachesHandlers()
    {
        var time = new ManualTimeProvider();
        var oldBroker = new RedisFakePubSub();
        var newBroker = new RedisFakePubSub();
        var redisOptions = new RedisClassicAdapterOptions { TimeProvider = time };
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            AdapterFactory = ns => new RedisClassicAdapter(ns, oldBroker, redisOptions),
        };
        var server = new SocketIoServer(options);
        var alpha = server.Of("/alpha");

        Assert.Equal(8, oldBroker.ActiveSubscriptionCount);
        Assert.Equal(2, EventSubscriberCount(oldBroker, nameof(RedisFakePubSub.ConnectionFailed)));
        Assert.Equal(2, EventSubscriberCount(oldBroker, nameof(RedisFakePubSub.ConnectionRestored)));

        server.SetAdapter(ns => new RedisClassicAdapter(ns, newBroker, redisOptions));

        Assert.Equal(0, oldBroker.ActiveSubscriptionCount);
        Assert.True(oldBroker.DisposeCalled);
        Assert.Equal(2, oldBroker.DisposeCallCount);
        Assert.Equal(0, EventSubscriberCount(oldBroker, nameof(RedisFakePubSub.ConnectionFailed)));
        Assert.Equal(0, EventSubscriberCount(oldBroker, nameof(RedisFakePubSub.ConnectionRestored)));
        Assert.Equal(8, newBroker.ActiveSubscriptionCount);
        Assert.Equal(2, EventSubscriberCount(newBroker, nameof(RedisFakePubSub.ConnectionFailed)));
        Assert.Equal(2, EventSubscriberCount(newBroker, nameof(RedisFakePubSub.ConnectionRestored)));
        Assert.IsType<RedisClassicAdapter>(server.Sockets.Adapter);
        Assert.IsType<RedisClassicAdapter>(alpha.Adapter);

        await server.CloseAsync();

        Assert.Equal(0, newBroker.ActiveSubscriptionCount);
        Assert.True(newBroker.DisposeCalled);
        Assert.Equal(2, newBroker.DisposeCallCount);
        Assert.Equal(0, EventSubscriberCount(newBroker, nameof(RedisFakePubSub.ConnectionFailed)));
        Assert.Equal(0, EventSubscriberCount(newBroker, nameof(RedisFakePubSub.ConnectionRestored)));
    }

    private static int EventSubscriberCount(object target, string eventName)
    {
        var field = target.GetType().GetField(eventName, BindingFlags.Instance | BindingFlags.NonPublic);
        Assert.NotNull(field);
        return field!.GetValue(target) is Delegate handlers ? handlers.GetInvocationList().Length : 0;
    }

    [Fact]
    public async Task Views_AreReadOnlySnapshots_SafeToIterateDuringMutation_AndExposeAdapterViews()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time, ConnectTimeout = 5_000 };
        var server = new SocketIoServer(options);
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });
        var client = await ConnectRootAsync(server);
        var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await socket.JoinAsync("seed");

        var socketsSnapshot = server.Sockets.Sockets;
        var roomsSnapshot = server.Sockets.Adapter.Rooms;
        var sidsSnapshot = server.Sockets.Adapter.Sids;
        var socketRoomsSnapshot = socket.Rooms;
        Assert.Single(socketsSnapshot);
        Assert.Contains("seed", roomsSnapshot.Keys);
        Assert.Contains(socket.Id, sidsSnapshot.Keys);
        Assert.Contains("seed", socketRoomsSnapshot);
        Assert.Equal(1, await server.Sockets.Adapter.ServerCountAsync());

        await socket.JoinAsync("after-snapshot");
        Assert.DoesNotContain("after-snapshot", socketRoomsSnapshot);
        Assert.DoesNotContain("after-snapshot", roomsSnapshot.Keys);
        Assert.Contains("after-snapshot", socket.Rooms);
        Assert.Contains("after-snapshot", server.Sockets.Adapter.Rooms.Keys);

        var mutation = Task.Run(async () =>
        {
            for (var index = 0; index < 100; index++)
            {
                var room = $"room-{index}";
                await socket.JoinAsync(room);
                await socket.LeaveAsync(room);
            }
        });
        var iteration = Task.Run(() =>
        {
            for (var index = 0; index < 100; index++)
            {
                foreach (var pair in server.Sockets.Sockets)
                {
                    Assert.Equal(socket.Id, pair.Key);
                    foreach (var room in pair.Value.Rooms)
                    {
                        Assert.NotNull(room);
                    }
                }

                foreach (var pair in server.Sockets.Adapter.Rooms)
                {
                    foreach (var sid in pair.Value)
                    {
                        Assert.False(string.IsNullOrEmpty(sid));
                    }
                }

                foreach (var pair in server.Sockets.Adapter.Sids)
                {
                    foreach (var room in pair.Value)
                    {
                        Assert.False(string.IsNullOrEmpty(room));
                    }
                }

                foreach (var room in socket.Rooms)
                {
                    Assert.False(string.IsNullOrEmpty(room));
                }
            }
        });
        await Task.WhenAll(mutation, iteration).WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Contains("seed", socket.Rooms);
        Assert.Contains("after-snapshot", socket.Rooms);
        Assert.Contains(socket.Id, server.Sockets.Adapter.Rooms.Keys);
        Assert.Contains(socket.Id, server.Sockets.Adapter.Sids.Keys);

        await server.CloseAsync();
        Assert.Empty(server.Sockets.Sockets);
        Assert.Empty(server.Sockets.Adapter.Rooms);
        Assert.Empty(server.Sockets.Adapter.Sids);
        Assert.False(socket.Connected);
    }

    [Fact]
    public async Task CloseAsync_DuringPendingAckServerSideEmitAndFetch_ClearsAndReleasesWithoutDeadlock()
    {
        var time = new ManualTimeProvider();
        BlockingAdapter? adapter = null;
        var server = new SocketIoServer(new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
            AdapterFactory = ns =>
            {
                adapter = new BlockingAdapter(ns, time);
                return adapter;
            },
        });
        var blockingAdapter = adapter!;
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var client = await ConnectRootAsync(server);
        var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5));
        await socket.JoinAsync("pending-room");

        var pendingAck = socket.EmitWithAckAsync("ask", new object?[] { "x" }, 10_000);
        Assert.Equal(1, socket.PendingAckCount);

        var pendingServerSide = server.ServerSideEmitWithAckAsync("peer", new object?[] { "a" }, 10_000);
        Assert.Equal(1, server.Sockets.PendingServerSideEmitRequestCount);

        var pendingFetch = server.Sockets.To("pending-room").FetchSocketsAsync();
        await blockingAdapter.FetchStarted.Task.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(pendingAck.IsCompleted);
        Assert.False(pendingServerSide.IsCompleted);
        Assert.False(pendingFetch.IsCompleted);

        await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        var ackResult = await pendingAck.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(ackResult.IsSuccess);
        Assert.Equal("socket disconnected", ackResult.Error);
        var serverSideResult = await pendingServerSide.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(serverSideResult.IsSuccess);
        Assert.Equal("server shutting down", serverSideResult.Error);
        Assert.Empty(await pendingFetch.WaitAsync(TimeSpan.FromSeconds(5)));
        await client.ServerTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(1, blockingAdapter.CloseCalls);
        Assert.Equal(0, socket.PendingAckCount);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Equal(0, server.Engine.ClientsCount);
    }

    private static async Task<E2EConnection> ConnectRootAsync(SocketIoServer server)
    {
        var ws = new TestWebSocket();
        var serverTask = server.Engine.ProcessWebSocketAsync(WebSocketRequest(), ws);
        await ws.WaitForTextAsync(text => text.StartsWith('0')).WaitAsync(TimeSpan.FromSeconds(5));
        await ws.EnqueueTextAsync("40{\"token\":\"ok\"}");
        await ws.WaitForTextAsync(text => text.StartsWith("40{", StringComparison.Ordinal)).WaitAsync(TimeSpan.FromSeconds(5));
        return new E2EConnection(ws, serverTask);
    }

    private static EngineIoHttpRequest PollingGet(string sid)
    {
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = $"?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = Stream.Null,
            ContentLength = 0,
            RemoteAddress = "192.0.2.5",
        };
    }

    private static EngineIoHttpRequest PollingPost(string sid, string body)
    {
        var bytes = Encoding.UTF8.GetBytes(body);
        return new EngineIoHttpRequest
        {
            Method = "POST",
            Path = "/socket.io/",
            QueryString = $"?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = new MemoryStream(bytes),
            ContentLength = bytes.Length,
            RemoteAddress = "192.0.2.5",
        };
    }

    private static EngineIoHttpRequest WebSocketRequest()
    {
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = "?EIO=4&transport=websocket",
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["Upgrade"] = "websocket",
                ["Connection"] = "Upgrade",
            },
            Body = Stream.Null,
            ContentLength = 0,
            RemoteAddress = "127.0.0.1",
        };
    }

    private static int ParseSioAckId(string engineText)
    {
        // Engine.IO message prefix "4" + Socket.IO EVENT type "2" (root namespace).
        var index = 2;
        var start = index;
        while (index < engineText.Length && char.IsDigit(engineText[index]))
        {
            index++;
        }

        Assert.True(index > start, $"Expected ack id in frame '{engineText}'.");
        return int.Parse(engineText.AsSpan(start, index - start), System.Globalization.CultureInfo.InvariantCulture);
    }

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "SocketIoServer.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new InvalidOperationException($"Could not locate SocketIoServer.slnx above {AppContext.BaseDirectory}");
    }

    private sealed class E2EConnection : IAsyncDisposable
    {
        public E2EConnection(TestWebSocket webSocket, Task serverTask)
        {
            WebSocket = webSocket;
            ServerTask = serverTask;
        }

        public TestWebSocket WebSocket { get; }

        public Task ServerTask { get; }

        public ValueTask DisposeAsync() => ValueTask.CompletedTask;
    }

    private sealed class TestWebSocket : IEngineIoWebSocket
    {
        private readonly object _gate = new();
        private readonly Queue<EngineIoWebSocketMessage> _inbound = new();
        private readonly List<(Func<string, bool> Match, TaskCompletionSource<string> Completion)> _waiters = new();
        private TaskCompletionSource<EngineIoWebSocketMessage?>? _pendingReceive;
        private bool _isOpen = true;

        public List<string> TextSent { get; } = new();

        public List<byte[]> BinarySent { get; } = new();

        public List<(int StatusCode, string? Reason)> CloseCalls { get; } = new();

        public bool IsOpen
        {
            get
            {
                lock (_gate)
                {
                    return _isOpen;
                }
            }
        }

        public Task EnqueueTextAsync(string text)
        {
            Enqueue(EngineIoWebSocketMessage.FromText(text));
            return Task.CompletedTask;
        }

        public void Enqueue(EngineIoWebSocketMessage message)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter;
            lock (_gate)
            {
                if (_pendingReceive is not null)
                {
                    waiter = _pendingReceive;
                    _pendingReceive = null;
                }
                else
                {
                    waiter = null;
                    _inbound.Enqueue(message);
                }
            }

            waiter?.TrySetResult(message);
        }

        public Task<string> WaitForTextAsync(Func<string, bool> match)
        {
            TaskCompletionSource<string> waiter;
            lock (_gate)
            {
                foreach (var existing in TextSent)
                {
                    if (match(existing))
                    {
                        return Task.FromResult(existing);
                    }
                }

                waiter = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                _waiters.Add((match, waiter));
            }

            return waiter.Task;
        }

        public async Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?> waiter;
            lock (_gate)
            {
                if (_inbound.Count > 0)
                {
                    return _inbound.Dequeue();
                }

                if (!_isOpen)
                {
                    return null;
                }

                waiter = new TaskCompletionSource<EngineIoWebSocketMessage?>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                _pendingReceive = waiter;
            }

            using var registration = cancellationToken.Register(() =>
            {
                lock (_gate)
                {
                    if (ReferenceEquals(_pendingReceive, waiter))
                    {
                        _pendingReceive = null;
                    }
                }

                waiter.TrySetCanceled(cancellationToken);
            });

            return await waiter.Task.ConfigureAwait(false);
        }

        public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
        {
            List<TaskCompletionSource<string>> completed = new();
            lock (_gate)
            {
                TextSent.Add(text);
                for (var index = _waiters.Count - 1; index >= 0; index--)
                {
                    if (_waiters[index].Match(text))
                    {
                        completed.Add(_waiters[index].Completion);
                        _waiters.RemoveAt(index);
                    }
                }
            }

            foreach (var waiter in completed)
            {
                waiter.TrySetResult(text);
            }

            return Task.CompletedTask;
        }

        public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            lock (_gate)
            {
                BinarySent.Add(data.ToArray());
            }

            return Task.CompletedTask;
        }

        public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter;
            lock (_gate)
            {
                CloseCalls.Add((statusCode, reason));
                _isOpen = false;
                waiter = _pendingReceive;
                _pendingReceive = null;
            }

            waiter?.TrySetResult(null);
            return Task.CompletedTask;
        }
    }

    private sealed class TrackingAdapter : InMemoryAdapter
    {
        public TrackingAdapter(IAdapterNamespace @namespace, TimeProvider timeProvider)
            : base(@namespace, timeProvider)
        {
            NamespaceName = @namespace.Name;
        }

        public string NamespaceName { get; }

        public int InitCount { get; private set; }

        public int CloseCount { get; private set; }

        public void ResetCounts()
        {
            InitCount = 0;
            CloseCount = 0;
        }

        public override Task InitAsync(CancellationToken cancellationToken = default)
        {
            InitCount++;
            return base.InitAsync(cancellationToken);
        }

        public override Task CloseAsync(CancellationToken cancellationToken = default)
        {
            CloseCount++;
            return base.CloseAsync(cancellationToken);
        }
    }

    private sealed class LoggingAdapter : InMemoryAdapter
    {
        private readonly List<string> _log;

        public LoggingAdapter(IAdapterNamespace @namespace, TimeProvider timeProvider, List<string> log)
            : base(@namespace, timeProvider)
        {
            _log = log;
            NamespaceName = @namespace.Name;
        }

        public string NamespaceName { get; }

        public int CloseCount { get; private set; }

        public override Task CloseAsync(CancellationToken cancellationToken = default)
        {
            CloseCount++;
            _log.Add($"adapter-close:{NamespaceName}");
            return base.CloseAsync(cancellationToken);
        }
    }


    private sealed class ThrowingCloseAdapter : InMemoryAdapter
    {
        public ThrowingCloseAdapter(IAdapterNamespace @namespace)
            : base(@namespace)
        {
        }

        public override Task CloseAsync(CancellationToken cancellationToken = default) =>
            Task.FromException(new InvalidOperationException("adapter close failed"));
    }

    private sealed class BlockingAdapter : InMemoryAdapter
    {
        private readonly TaskCompletionSource _releaseFetch = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly TaskCompletionSource _fetchStarted = new(TaskCreationOptions.RunContinuationsAsynchronously);
        private readonly object _gate = new();
        private ServerSideEmitPacket? _pendingServerSideEmit;

        public BlockingAdapter(IAdapterNamespace @namespace, TimeProvider timeProvider)
            : base(@namespace, timeProvider)
        {
        }

        public TaskCompletionSource FetchStarted => _fetchStarted;

        public int CloseCalls { get; private set; }

        public override async Task<IReadOnlyList<SocketIoAdapterSocket>> FetchSockets(
            BroadcastOptions options,
            CancellationToken cancellationToken = default)
        {
            _fetchStarted.TrySetResult();
            await _releaseFetch.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
            return await base.FetchSockets(options, cancellationToken).ConfigureAwait(false);
        }

        public override Task<int> ServerCountAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(2);
        }

        public override Task ServerSideEmit(ServerSideEmitPacket packet, CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            lock (_gate)
            {
                _pendingServerSideEmit = packet;
            }

            return Task.CompletedTask;
        }

        public override Task CloseAsync(CancellationToken cancellationToken = default)
        {
            CloseCalls++;
            _releaseFetch.TrySetResult();
            return base.CloseAsync(cancellationToken);
        }
    }


    private sealed class ThrowingCloseEngine : IEngineIoServer
    {
        public int CloseCalls { get; private set; }

        public int ClientsCount => 0;

        public TimeProvider TimeProvider => TimeProvider.System;

        public Task<EngineIoHttpResponse> ProcessHttpRequestAsync(
            EngineIoHttpRequest request,
            CancellationToken cancellationToken = default) =>
            Task.FromResult(new EngineIoHttpResponse());

        public Task ProcessWebSocketAsync(
            EngineIoHttpRequest request,
            IEngineIoWebSocket webSocket,
            CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task CloseAsync(CancellationToken cancellationToken = default)
        {
            CloseCalls++;
            return Task.FromException(new InvalidOperationException("engine close failed"));
        }
    }
}
