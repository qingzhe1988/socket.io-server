using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;
using SocketIo.Protocol.Tests.EngineIo;
using Xunit;

namespace SocketIo.Protocol.Tests.SocketIo;

[Trait("Category", "SocketIoEvents")]
public sealed class AdvancedFeaturesTests
{
    [Fact]
    public async Task SessionAwareAdapter_PersistsRestoresFiltersAndExpires()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectionStateRecovery = new ConnectionStateRecoveryOptions
            {
                MaxDisconnectionDuration = 1_000,
            },
        };
        var server = new SocketIoServer(options);
        var adapter = Assert.IsType<SessionAwareAdapter>(server.Sockets.Adapter);

        var first = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "first", 1 });
        await adapter.Broadcast(first, new BroadcastOptions());
        var firstOffset = GetLastArgument(adapter, "first");

        var second = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "second", 2 });
        await adapter.Broadcast(second, new BroadcastOptions(new[] { "room-a" }));
        var secondOffset = GetLastArgument(adapter, "second");

        var third = new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "third", 3 });
        await adapter.Broadcast(third, new BroadcastOptions(new[] { "room-b" }));

        await adapter.PersistSessionAsync(new SocketIoPersistedSession
        {
            SocketId = "sid-1",
            PrivateSessionId = "pid-1",
            Rooms = new HashSet<string>(StringComparer.Ordinal) { "sid-1", "room-a" },
            Data = new JsonObject { ["user"] = "alice" },
        });

        var restored = await adapter.RestoreSessionAsync("pid-1", firstOffset);
        Assert.NotNull(restored);
        Assert.Equal("sid-1", restored!.SocketId);
        Assert.Equal("pid-1", restored.PrivateSessionId);
        Assert.Equal("alice", restored.Data["user"]!.GetValue<string>());
        Assert.Contains("room-a", restored.Rooms);
        var missed = Assert.Single(restored.MissedPackets);
        Assert.Equal(new object?[] { "second", 2, secondOffset }, missed.Data);

        Assert.Null(await adapter.RestoreSessionAsync("pid-1", "missing-offset"));

        time.Advance(TimeSpan.FromMilliseconds(1_001));
        Assert.Null(await adapter.RestoreSessionAsync("pid-1", firstOffset));
    }

    [Fact]
    public async Task SessionAwareAdapter_EvictsOldestPacketsAndSessionsWithinLimits()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectionStateRecovery = new ConnectionStateRecoveryOptions
            {
                MaxDisconnectionDuration = 10_000,
                MaxRetainedPackets = 2,
                MaxRetainedBytes = 1_000,
                MaxRetainedSessions = 2,
            },
        };
        var server = new SocketIoServer(options);
        var adapter = Assert.IsType<SessionAwareAdapter>(server.Sockets.Adapter);

        await adapter.Broadcast(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "first", "a" }),
            new BroadcastOptions());
        var firstOffset = GetLastArgument(adapter, "first");
        await adapter.Broadcast(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "second", "b" }),
            new BroadcastOptions());
        var secondOffset = GetLastArgument(adapter, "second");
        await adapter.Broadcast(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "third", "c" }),
            new BroadcastOptions());

        Assert.Equal(2, RetainedPacketCount(adapter));
        await adapter.PersistSessionAsync(new SocketIoPersistedSession
        {
            SocketId = "sid-1",
            PrivateSessionId = "pid-1",
            Rooms = new HashSet<string>(StringComparer.Ordinal) { "sid-1" },
            Data = new JsonObject(),
        });
        time.Advance(TimeSpan.FromMilliseconds(10));
        await adapter.PersistSessionAsync(new SocketIoPersistedSession
        {
            SocketId = "sid-2",
            PrivateSessionId = "pid-2",
            Rooms = new HashSet<string>(StringComparer.Ordinal) { "sid-2" },
            Data = new JsonObject(),
        });
        time.Advance(TimeSpan.FromMilliseconds(10));
        await adapter.PersistSessionAsync(new SocketIoPersistedSession
        {
            SocketId = "sid-3",
            PrivateSessionId = "pid-3",
            Rooms = new HashSet<string>(StringComparer.Ordinal) { "sid-3" },
            Data = new JsonObject(),
        });

        Assert.Null(await adapter.RestoreSessionAsync("pid-1", secondOffset));
        var restored = await adapter.RestoreSessionAsync("pid-3", secondOffset);
        Assert.NotNull(restored);
        var missed = Assert.Single(restored!.MissedPackets);
        Assert.Equal("third", missed.Data[0]);
        Assert.Null(await adapter.RestoreSessionAsync("pid-3", firstOffset));

        var byteLimited = new SessionAwareAdapter(
            server.Sockets,
            time,
            new ConnectionStateRecoveryOptions { MaxRetainedBytes = 100 });
        await byteLimited.Broadcast(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "oversized", new string('x', 200) }),
            new BroadcastOptions());
        Assert.Equal(0, RetainedPacketCount(byteLimited));
        await byteLimited.Broadcast(
            new AdapterBroadcastPacket(SocketIoPacketType.Event, "/", new object?[] { "tiny", "a" }),
            new BroadcastOptions());
        Assert.Equal(1, RetainedPacketCount(byteLimited));

        Assert.Throws<ArgumentOutOfRangeException>(() => new ConnectionStateRecoveryOptions { MaxRetainedPackets = 0 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new ConnectionStateRecoveryOptions { MaxRetainedBytes = 0 }.Validate());
        Assert.Throws<ArgumentOutOfRangeException>(() => new ConnectionStateRecoveryOptions { MaxRetainedSessions = 0 }.Validate());
    }

    [Fact]
    public async Task ConnectionStateRecovery_RestoresRoomsDataMissedEventsAndSkipsMiddleware()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectionStateRecovery = new ConnectionStateRecoveryOptions
            {
                MaxDisconnectionDuration = 10_000,
            },
        };
        var server = new SocketIoServer(options);
        var middlewareCalls = 0;
        server.Use((socket, next) =>
        {
            middlewareCalls++;
            return next();
        });

        var fixture1 = await ConnectAsync(server, options, "recovery-engine-1", connectAuth: null);
        var original = fixture1.Socket;
        var originalId = original.Id;
        var pid = original.PrivateSessionId;
        Assert.NotNull(pid);
        Assert.False(original.Recovered);

        original.Data["user"] = "alice";
        await original.JoinAsync("room-a");
        fixture1.Transport.Sent.Clear();
        await original.EmitAsync("welcome", new object?[] { "hello" });
        var welcomeFrame = Assert.Single(MessagePackets(fixture1.Transport));
        var (welcomeEvent, welcomeArgs) = DecodeEvent(welcomeFrame.Data);
        Assert.Equal("welcome", welcomeEvent);
        Assert.Equal("hello", welcomeArgs[0]);
        var offset = Assert.IsType<string>(welcomeArgs[^1]);

        await CloseAsync(fixture1);

        await server.To("room-a").EmitAsync("missed", new object?[] { "m" });
        await server.To("room-b").EmitAsync("not-for-me", new object?[] { "x" });

        var connectAuth = new JsonObject
        {
            ["pid"] = pid,
            ["offset"] = offset,
        }.ToJsonString();
        var fixture2 = await ConnectAsync(server, options, "recovery-engine-2", connectAuth);
        var recovered = fixture2.Socket;

        Assert.True(recovered.Recovered);
        Assert.Equal(originalId, recovered.Id);
        Assert.Equal(pid, recovered.PrivateSessionId);
        Assert.Equal("alice", recovered.Data["user"]!.GetValue<string>());
        Assert.Contains("room-a", recovered.Rooms);
        Assert.Equal(1, middlewareCalls);

        var frames = MessagePackets(fixture2.Transport);
        Assert.Equal(2, frames.Length);
        var (missedEvent, missedArgs) = DecodeEvent(frames[0].Data);
        Assert.Equal("missed", missedEvent);
        Assert.Equal("m", missedArgs[0]);
        Assert.StartsWith("0", frames[1].Data, StringComparison.Ordinal);
        var connectData = ParseConnectAck(frames[1].Data);
        Assert.Equal(originalId, connectData.GetProperty("sid").GetString());
        Assert.Equal(pid, connectData.GetProperty("pid").GetString());

        await CloseAsync(fixture2);
    }

    [Fact]
    public async Task ConnectionStateRecovery_ExpiredSessionStartsFreshSocket()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectionStateRecovery = new ConnectionStateRecoveryOptions
            {
                MaxDisconnectionDuration = 1_000,
            },
        };
        var server = new SocketIoServer(options);
        var fixture1 = await ConnectAsync(server, options, "recovery-expiry-1", connectAuth: null);
        fixture1.Transport.Sent.Clear();
        await fixture1.Socket.EmitAsync("seed", new object?[] { 1 });
        var frame = Assert.Single(MessagePackets(fixture1.Transport));
        var (_, args) = DecodeEvent(frame.Data);
        var offset = Assert.IsType<string>(args[^1]);
        var pid = fixture1.Socket.PrivateSessionId!;
        var oldId = fixture1.Socket.Id;
        await CloseAsync(fixture1);

        time.Advance(TimeSpan.FromMilliseconds(1_001));
        var auth = new JsonObject { ["pid"] = pid, ["offset"] = offset }.ToJsonString();
        var fixture2 = await ConnectAsync(server, options, "recovery-expiry-2", auth);

        Assert.False(fixture2.Socket.Recovered);
        Assert.NotEqual(oldId, fixture2.Socket.Id);
        Assert.NotEqual(pid, fixture2.Socket.PrivateSessionId);
        await CloseAsync(fixture2);
    }

    [Fact]
    public async Task SocketMiddlewareAndAnyListeners_OrderFilterAndOutgoingHooks()
    {
        var options = new SocketIoServerOptions { ConnectTimeout = 100 };
        var server = new SocketIoServer(options);
        var transport = new RecordingConnectionTransport("websocket");
        var connection = new EngineIoConnection("adv-engine-1", transport, options, "127.0.0.1");
        transport.Connection = connection;
        await connection.OpenAsync();
        await using var client = new SocketIoClient(connection, options, server);
        await connection.ReceivePacketAsync(Message("0{}"));
        var socket = client.GetSocket("/")!;
        transport.Sent.Clear();

        var order = new List<string>();
        SocketIoEventHandler first = context =>
        {
            order.Add("any1:" + context.EventName);
            return Task.CompletedTask;
        };
        SocketIoEventHandler second = context =>
        {
            order.Add("any2:" + context.EventName);
            return Task.CompletedTask;
        };
        socket.OnAny(second);
        socket.PrependAny(first);
        Assert.Equal(new[] { first, second }, socket.ListenersAny().ToArray());
        socket.OffAny(first);
        Assert.Equal(new[] { second }, socket.ListenersAny().ToArray());
        socket.OnAny(first);

        var outgoingOrder = new List<string>();
        SocketIoEventHandler outgoing1 = context =>
        {
            outgoingOrder.Add("out1:" + context.EventName + ":" + context.Args[0]);
            return Task.CompletedTask;
        };
        SocketIoEventHandler outgoing2 = context =>
        {
            outgoingOrder.Add("out2:" + context.EventName);
            return Task.CompletedTask;
        };
        socket.OnAnyOutgoing(outgoing2);
        socket.PrependAnyOutgoing(outgoing1);
        Assert.Equal(new[] { outgoing1, outgoing2 }, socket.ListenersAnyOutgoing().ToArray());

        var namedCalls = 0;
        socket.On("allowed", context =>
        {
            namedCalls++;
            order.Add("named:" + context.EventName);
            return Task.CompletedTask;
        });
        socket.On("blocked", _ =>
        {
            namedCalls += 100;
            return Task.CompletedTask;
        });
        var errors = new List<string>();
        socket.On("error", context =>
        {
            errors.Add(context.Args[0] is Exception exception ? exception.Message : "error");
            return Task.CompletedTask;
        });
        socket.Use(async (context, next) =>
        {
            if (context.EventName == "blocked")
            {
                await next(new SocketIoMiddlewareException("rejected-event"));
                return;
            }

            await next();
        });

        await connection.ReceivePacketAsync(Message("2[\"allowed\",1]"));
        await connection.ReceivePacketAsync(Message("2[\"blocked\",2]"));
        Assert.Equal(1, namedCalls);
        Assert.Equal(new[] { "rejected-event" }, errors);
        Assert.Equal(
            new[] { "any2:allowed", "any1:allowed", "named:allowed" },
            order);

        await socket.EmitAsync("outgoing", new object?[] { 7 });
        Assert.Equal(new[] { "out1:outgoing:7", "out2:outgoing" }, outgoingOrder);
        socket.OffAnyOutgoing(outgoing1);
        Assert.Equal(new[] { outgoing2 }, socket.ListenersAnyOutgoing().ToArray());
        socket.OffAnyOutgoing();
        Assert.Empty(socket.ListenersAnyOutgoing());
        await socket.emitWithAck("ask", new object?[] { "q" }, 100).ContinueWith(_ => { }, TaskScheduler.Default);
    }

    [Fact]
    public async Task SocketBroadcastOperator_ExcludesSender_AndSocketsJoinLeaveWorks()
    {
        var options = new SocketIoServerOptions { ConnectTimeout = 100 };
        var server = new SocketIoServer(options);
        var first = await ConnectStandaloneAsync(server, options, "adv-broadcast-1");
        var second = await ConnectStandaloneAsync(server, options, "adv-broadcast-2");
        try
        {
            await first.Socket.JoinAsync("room");
            await second.Socket.JoinAsync("room");
            first.Transport.Sent.Clear();
            second.Transport.Sent.Clear();

            await first.Socket.To("room").EmitAsync("hello", new object?[] { "x" });
            Assert.Empty(MessagePackets(first.Transport));
            var delivered = Assert.Single(MessagePackets(second.Transport));
            Assert.Equal("hello", DecodeEvent(delivered.Data).EventName);

            await first.Socket.To("room").SocketsJoinAsync("joined");
            Assert.Contains("joined", second.Socket.Rooms);
            Assert.DoesNotContain("joined", first.Socket.Rooms);
            await first.Socket.To("room").SocketsLeaveAsync("joined");
            Assert.DoesNotContain("joined", second.Socket.Rooms);

            await server.SocketsJoinAsync("all");
            Assert.Contains("all", first.Socket.Rooms);
            Assert.Contains("all", second.Socket.Rooms);
            await server.SocketsLeaveAsync("all");
            Assert.DoesNotContain("all", first.Socket.Rooms);

            var matching = await first.Socket.FetchSocketsAsync();
            Assert.Equal(second.Socket.Id, Assert.Single(matching).Id);
        }
        finally
        {
            await CloseAsync(first);
            await CloseAsync(second);
        }
    }

    [Fact]
    public async Task EngineIo_AllowRequest_RejectsHandshakeOnce_AndAllowsWithCallback()
    {
        var calls = 0;
        var options = new SocketIoServerOptions
        {
            AllowRequest = request =>
            {
                calls++;
                return request.Headers.TryGetValue("X-Deny", out var deny) && deny == "1"
                    ? EngineIoHandshakeError.Forbidden("blocked-by-hook")
                    : null;
            },
        };
        var server = new EngineIoServer(options);
        try
        {
            var denied = await server.ProcessHttpRequestAsync(PollingRequest("GET", headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["X-Deny"] = "1",
            }));
            Assert.Equal(403, denied.StatusCode);
            Assert.Equal("application/json", denied.Headers["Content-Type"]);
            Assert.Contains("blocked-by-hook", Encoding.UTF8.GetString(denied.Body));
            Assert.Equal(1, calls);

            var allowed = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
            Assert.Equal(200, allowed.StatusCode);
            Assert.Equal(2, calls);
            var sid = ParseSid(Encoding.UTF8.GetString(allowed.Body));

            Assert.True(server.TryGetConnection(sid, out var connection));
            var longPoll = server.ProcessHttpRequestAsync(PollingRequest("GET", sid));
            await connection!.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "ping"));
            var existing = await longPoll;
            Assert.Equal(200, existing.StatusCode);
            Assert.Equal(2, calls);
        }
        finally
        {
            await server.CloseAsync();
        }
    }

    [Fact]
    public async Task EngineIo_InitialPacket_IsSentAfterOpenOnPollingAndWebSocket()
    {
        var options = new SocketIoServerOptions { InitialPacket = "hello-initial" };
        var server = new EngineIoServer(options);
        try
        {
            var open = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
            Assert.Equal(200, open.StatusCode);
            var body = Encoding.UTF8.GetString(open.Body);
            Assert.Contains("\u001e", body);
            Assert.Contains("4hello-initial", body);

            var socket = new TestEngineIoWebSocket();
            socket.Enqueue(EngineIoWebSocketMessage.Close());
            await server.ProcessWebSocketAsync(WebSocketRequest(), socket);
            Assert.Contains(socket.SentText, text => text.StartsWith("0", StringComparison.Ordinal));
            Assert.Contains("4hello-initial", socket.SentText);
        }
        finally
        {
            await server.CloseAsync();
        }
    }

    [Fact]
    public async Task EngineIo_AsyncAllowRequest_AndMiddleware_RunOnceInOrder()
    {
        var asyncCalls = 0;
        var middlewareCalls = 0;
        var options = new SocketIoServerOptions
        {
            AllowRequestAsync = async (request, cancellationToken) =>
            {
                await Task.Yield();
                cancellationToken.ThrowIfCancellationRequested();
                Interlocked.Increment(ref asyncCalls);
                return request.Query.TryGetValue("deny-async", out var deny) && deny == "1"
                    ? EngineIoHandshakeError.Forbidden("async-denied")
                    : null;
            },
        };
        var server = new EngineIoServer(options);
        server.Use((request, next) =>
        {
            Interlocked.Increment(ref middlewareCalls);
            return request.Query.TryGetValue("deny-middleware", out var deny) && deny == "1"
                ? next(EngineIoHandshakeError.Forbidden("middleware-denied"))
                : next();
        });
        try
        {
            var asyncDenied = await server.ProcessHttpRequestAsync(
                PollingRequest("GET", queryExtra: "deny-async=1"));
            Assert.Equal(403, asyncDenied.StatusCode);
            Assert.Contains("async-denied", Encoding.UTF8.GetString(asyncDenied.Body));
            Assert.Equal(1, Volatile.Read(ref asyncCalls));
            Assert.Equal(0, Volatile.Read(ref middlewareCalls));

            var middlewareDenied = await server.ProcessHttpRequestAsync(
                PollingRequest("GET", queryExtra: "deny-middleware=1"));
            Assert.Equal(403, middlewareDenied.StatusCode);
            Assert.Contains("middleware-denied", Encoding.UTF8.GetString(middlewareDenied.Body));
            Assert.Equal(2, Volatile.Read(ref asyncCalls));
            Assert.Equal(1, Volatile.Read(ref middlewareCalls));

            var allowed = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
            Assert.Equal(200, allowed.StatusCode);
            Assert.Equal(3, Volatile.Read(ref asyncCalls));
            Assert.Equal(2, Volatile.Read(ref middlewareCalls));
        }
        finally
        {
            await server.CloseAsync();
        }
    }

    [Fact]
    public async Task Socket_SendAndWrite_EmitMessageEventWithOutgoingHooks()
    {
        var options = new SocketIoServerOptions { ConnectTimeout = 100 };
        var server = new SocketIoServer(options);
        var fixture = await ConnectAsync(server, options, "send-engine", connectAuth: null);
        try
        {
            fixture.Transport.Sent.Clear();
            var outgoing = new List<string>();
            fixture.Socket.OnAnyOutgoing(context =>
            {
                outgoing.Add(context.EventName + ":" + context.Args[0]);
                return Task.CompletedTask;
            });
            await fixture.Socket.SendAsync(new object?[] { "one" });
            await fixture.Socket.WriteAsync(new object?[] { "two" });
            var frames = MessagePackets(fixture.Transport)
                .Select(packet => DecodeEvent(packet.Data))
                .ToArray();
            Assert.Equal(2, frames.Length);
            Assert.Equal("message", frames[0].EventName);
            Assert.Equal("one", frames[0].Args[0]);
            Assert.Equal("message", frames[1].EventName);
            Assert.Equal("two", frames[1].Args[0]);
            Assert.Equal(new[] { "message:one", "message:two" }, outgoing);
        }
        finally
        {
            await CloseAsync(fixture);
        }
    }

    private static async Task<ConnectionFixture> ConnectAsync(
        SocketIoServer server,
        SocketIoServerOptions options,
        string engineSid,
        string? connectAuth)
    {
        var transport = new RecordingConnectionTransport("websocket");
        var connection = new EngineIoConnection(engineSid, transport, options, "127.0.0.1");
        transport.Connection = connection;
        await connection.OpenAsync();
        var client = new SocketIoClient(connection, options, server);
        await connection.ReceivePacketAsync(Message("0" + (connectAuth ?? "{}")));
        var socket = client.GetSocket("/");
        Assert.NotNull(socket);
        return new ConnectionFixture(client, connection, transport, socket!);
    }

    private static async Task<ConnectionFixture> ConnectStandaloneAsync(
        SocketIoServer server,
        SocketIoServerOptions options,
        string engineSid)
    {
        var fixture = await ConnectAsync(server, options, engineSid, connectAuth: null);
        return fixture;
    }

    private static async Task CloseAsync(ConnectionFixture fixture)
    {
        await fixture.Connection.CloseAsync();
        await fixture.Client.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));
        await fixture.Client.DisposeAsync();
        await fixture.Connection.DisposeAsync();
    }

    private static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    private static EngineIoPacket[] MessagePackets(RecordingConnectionTransport transport) =>
        transport.Sent.Where(packet => packet.Type == EngineIoPacketType.Message).ToArray();

    private static (string EventName, object?[] Args) DecodeEvent(string data)
    {
        var decoded = SocketIoParser.Decode(data);
        using var document = JsonDocument.Parse(decoded.Data);
        var elements = document.RootElement.EnumerateArray().ToArray();
        return (elements[0].GetString()!, elements[1..].Select(ToObject).ToArray());
    }

    private static object? ToObject(JsonElement element) =>
        element.ValueKind switch
        {
            JsonValueKind.String => element.GetString(),
            JsonValueKind.Number => element.TryGetInt64(out var integer) ? integer : element.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Null => null,
            JsonValueKind.Array => element.EnumerateArray().Select(ToObject).ToArray(),
            JsonValueKind.Object => element.EnumerateObject().ToDictionary(
                property => property.Name,
                property => ToObject(property.Value),
                StringComparer.Ordinal),
            _ => element.GetRawText(),
        };

    private static JsonElement ParseConnectAck(string data)
    {
        var decoded = SocketIoParser.Decode(data);
        return JsonDocument.Parse(decoded.Data).RootElement.Clone();
    }

    private static string GetLastArgument(SessionAwareAdapter adapter, string eventName)
    {
        var field = typeof(SessionAwareAdapter).GetField(
            "_packets",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
        Assert.NotNull(field);
        var packets = Assert.IsAssignableFrom<System.Collections.IEnumerable>(field!.GetValue(adapter));
        foreach (var packet in packets)
        {
            var packetType = packet!.GetType();
            var data = Assert.IsAssignableFrom<object?[]>(packetType.GetProperty("Data")!.GetValue(packet));
            if (data.Length > 0 && string.Equals(data[0] as string, eventName, StringComparison.Ordinal))
            {
                return Assert.IsType<string>(data[^1]);
            }
        }

        throw new InvalidOperationException($"No stored packet for '{eventName}'.");
    }

    private static int RetainedPacketCount(SessionAwareAdapter adapter)
    {
        var field = typeof(SessionAwareAdapter).GetField(
            "_packets",
            System.Reflection.BindingFlags.Instance | System.Reflection.BindingFlags.NonPublic);
        Assert.NotNull(field);
        var queue = field!.GetValue(adapter)!;
        return (int)queue.GetType().GetProperty("Count")!.GetValue(queue)!;
    }

    private static string ParseSid(string body)
    {
        using var document = JsonDocument.Parse(body[1..]);
        return document.RootElement.GetProperty("sid").GetString()!;
    }

    private static EngineIoHttpRequest PollingRequest(
        string method,
        string? sid = null,
        IReadOnlyDictionary<string, string>? headers = null,
        string? queryExtra = null)
    {
        var query = sid is null ? "EIO=4&transport=polling" : $"EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}";
        if (!string.IsNullOrEmpty(queryExtra))
        {
            query += "&" + queryExtra;
        }
        var requestHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        if (headers is not null)
        {
            foreach (var pair in headers)
            {
                requestHeaders[pair.Key] = pair.Value;
            }
        }

        var queryDictionary = new Dictionary<string, string>(StringComparer.Ordinal)
        {
            ["EIO"] = "4",
            ["transport"] = "polling",
        };
        if (!string.IsNullOrEmpty(queryExtra))
        {
            foreach (var pair in queryExtra.Split('&', StringSplitOptions.RemoveEmptyEntries))
            {
                var equals = pair.IndexOf('=');
                if (equals > 0)
                {
                    queryDictionary[Uri.UnescapeDataString(pair[..equals])] = Uri.UnescapeDataString(pair[(equals + 1)..]);
                }
            }
        }

        return new EngineIoHttpRequest
        {
            Method = method,
            Path = "/socket.io/",
            QueryString = query,
            Query = queryDictionary,
            Headers = requestHeaders,
            ContentLength = 0,
            RemoteAddress = "127.0.0.1",
        };
    }

    private static EngineIoHttpRequest WebSocketRequest()
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["Connection"] = "Upgrade",
            ["Upgrade"] = "websocket",
        };
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = "EIO=4&transport=websocket",
            Query = new Dictionary<string, string>(StringComparer.Ordinal)
            {
                ["EIO"] = "4",
                ["transport"] = "websocket",
            },
            Headers = headers,
            ContentLength = 0,
            RemoteAddress = "127.0.0.1",
        };
    }

    private sealed record ConnectionFixture(
        SocketIoClient Client,
        EngineIoConnection Connection,
        RecordingConnectionTransport Transport,
        SocketIoSocket Socket);

    private sealed class TestEngineIoWebSocket : IEngineIoWebSocket
    {
        private readonly Queue<EngineIoWebSocketMessage?> _inbound = new();
        private readonly TaskCompletionSource _closed = new(TaskCreationOptions.RunContinuationsAsynchronously);

        public bool IsOpen { get; private set; } = true;

        public List<string> SentText { get; } = new();

        public List<byte[]> SentBinary { get; } = new();

        public void Enqueue(EngineIoWebSocketMessage? message) => _inbound.Enqueue(message);

        public Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (_inbound.Count > 0)
            {
                return Task.FromResult(_inbound.Dequeue());
            }

            return Task.FromResult<EngineIoWebSocketMessage?>(null);
        }

        public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
        {
            SentText.Add(text);
            return Task.CompletedTask;
        }

        public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
        {
            SentBinary.Add(data.ToArray());
            return Task.CompletedTask;
        }

        public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
        {
            IsOpen = false;
            _closed.TrySetResult();
            return Task.CompletedTask;
        }
    }
}
