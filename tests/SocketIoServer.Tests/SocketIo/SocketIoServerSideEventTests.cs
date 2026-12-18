using System.Diagnostics;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

[Trait("Category", "ServerSideEvents")]
public sealed class SocketIoServerSideEventTests
{
    [Fact]
    public async Task InMemoryAdapter_ServerSideEmit_WarnsNoOpsAndAckZeroResponses()
    {
        var listener = new CollectingTraceListener();
        Trace.Listeners.Add(listener);
        try
        {
            var adapter = new InMemoryAdapter(new EmptyAdapterNamespace());
            await adapter.ServerSideEmit(new ServerSideEmitPacket("ping", new object?[] { "x" }));

            var results = new List<SocketIoServerSideEmitResult>();
            await adapter.ServerSideEmit(new ServerSideEmitPacket(
                "ping",
                new object?[] { "x" },
                result =>
                {
                    results.Add(result);
                    return Task.CompletedTask;
                }));

            Assert.Contains(
                "this adapter does not support the serverSideEmit() functionality",
                listener.Messages);
            var result = Assert.Single(results);
            Assert.True(result.IsSuccess);
            Assert.Null(result.Error);
            Assert.Empty(result.Responses);
        }
        finally
        {
            Trace.Listeners.Remove(listener);
        }
    }

    [Fact]
    public async Task InMemoryAdapter_DefaultServer_ZeroPeers_AckReturnsEmptySuccess_AndNeverCallsLocalHandler()
    {
        var server = new SocketIoServer();
        var localCalls = 0;
        server.OnServerSideEvent("ping", _ =>
        {
            localCalls++;
            return Task.CompletedTask;
        });

        var result = await server.ServerSideEmitWithAckAsync("ping", new object?[] { "x" });

        Assert.True(result.IsSuccess);
        Assert.Null(result.Error);
        Assert.Empty(result.Responses);
        Assert.Equal(0, localCalls);

        await server.ServerSideEmitAsync("ping", new object?[] { "x" });
        Assert.Equal(0, localCalls);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
    }

    [Fact]
    public async Task OnePeer_Ack_ReturnsPeerResponse_AndExcludesLocalHandler()
    {
        await using var cluster = Cluster.Create(peerCount: 1);
        var localCalls = 0;
        var peerCalls = new List<string>();

        cluster.Server(0).OnServerSideEvent("ping", _ =>
        {
            localCalls++;
            return Task.CompletedTask;
        });
        cluster.Server(1).On("ping", context =>
        {
            peerCalls.Add((string)context.Args[0]!);
            return context.Ack(new object?[] { "pong:" + context.Args[0] });
        });

        var result = await cluster.Server(0).ServerSideEmitWithAckAsync("ping", new object?[] { "x" });

        Assert.True(result.IsSuccess);
        Assert.Null(result.Error);
        Assert.Equal(new object?[] { "pong:x" }, result.Responses);
        Assert.Equal(new[] { "x" }, peerCalls);
        Assert.Equal(0, localCalls);
        Assert.Equal(0, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
    }

    [Fact]
    public async Task NoAck_MultiPeers_DeliversArgsToEveryPeer_AndNeverLocal()
    {
        await using var cluster = Cluster.Create(peerCount: 2);
        var localCalls = 0;
        var peerCalls = new List<string>();

        cluster.Server(0).On("notify", _ =>
        {
            localCalls++;
            return Task.CompletedTask;
        });
        cluster.Server(1).OnServerSideEvent("notify", context =>
        {
            peerCalls.Add("peer1:" + context.Args[0]);
            return Task.CompletedTask;
        });
        cluster.Server(2).On("notify", context =>
        {
            peerCalls.Add("peer2:" + context.Args[0]);
            return ctxNoOp(context);
        });

        await cluster.Server(0).ServerSideEmitAsync("notify", new object?[] { "hello" });

        Assert.Equal(new[] { "peer1:hello", "peer2:hello" }, peerCalls.OrderBy(x => x, StringComparer.Ordinal).ToArray());
        Assert.Equal(0, localCalls);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
    }

    [Fact]
    public async Task MultiPeer_Ack_CollectsAllResponses_AndIgnoresDuplicateAck()
    {
        await using var cluster = Cluster.Create(peerCount: 2);
        var localCalls = 0;

        cluster.Server(0).On("multi", _ =>
        {
            localCalls++;
            return Task.CompletedTask;
        });
        cluster.Server(1).On("multi", async context =>
        {
            await context.Ack(new object?[] { "p2" });
            await context.Ack(new object?[] { "duplicate" });
        });
        cluster.Server(2).On("multi", context => context.Ack(new object?[] { "p3" }));

        var result = await cluster.Server(0).ServerSideEmitWithAckAsync("multi", new object?[] { "arg" });

        Assert.True(result.IsSuccess);
        Assert.Null(result.Error);
        Assert.Equal(2, result.Responses.Count);
        Assert.Equal(
            new[] { "p2", "p3" },
            result.Responses.Select(x => (string)x!).OrderBy(x => x, StringComparer.Ordinal).ToArray());
        Assert.Equal(0, localCalls);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
        Assert.Equal(0, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
    }

    [Fact]
    public async Task ReservedEventNames_ThrowPinnedError_WithoutCallingAdapter()
    {
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace()) { ServerCount = 3 };
        var server = CreateServerWithAdapter(adapter);

        foreach (var eventName in new[] { "connect", "connection", "new_namespace" })
        {
            var error = await Assert.ThrowsAsync<ArgumentException>(
                () => server.ServerSideEmitAsync(eventName, Array.Empty<object?>()));
            Assert.Equal($"\"{eventName}\" is a reserved event name", error.Message);

            var ackError = await Assert.ThrowsAsync<ArgumentException>(
                () => server.ServerSideEmitWithAckAsync(eventName, Array.Empty<object?>()));
            Assert.Equal($"\"{eventName}\" is a reserved event name", ackError.Message);
        }

        Assert.Empty(adapter.Packets);
    }

    [Fact]
    public async Task JsonOnlyArgs_RejectBinaryAndUnsupportedTypes_ClearlyWithoutCallingAdapter()
    {
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace());
        var server = CreateServerWithAdapter(adapter);

        var binaryError = await Assert.ThrowsAsync<NotSupportedException>(
            () => server.ServerSideEmitAsync("bin", new object?[] { new byte[] { 1, 2 } }));
        Assert.Contains("JSON", binaryError.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("binary", binaryError.Message, StringComparison.OrdinalIgnoreCase);

        var nestedBinaryError = await Assert.ThrowsAsync<NotSupportedException>(
            () => server.ServerSideEmitWithAckAsync(
                "nested-bin",
                new object?[] { new Dictionary<string, object?> { ["data"] = new byte[] { 3 } } }));
        Assert.Contains("JSON", nestedBinaryError.Message, StringComparison.OrdinalIgnoreCase);

        var unsupportedError = await Assert.ThrowsAsync<NotSupportedException>(
            () => server.ServerSideEmitAsync("poco", new object?[] { new UnsupportedPayload() }));
        Assert.Contains("JSON", unsupportedError.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Empty(adapter.Packets);
    }

    [Fact]
    public async Task JsonArgs_AreValidatedAndNormalizedBeforeReachingAdapter()
    {
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace());
        var server = CreateServerWithAdapter(adapter);
        var original = new Dictionary<string, object?>
        {
            ["n"] = 7,
            ["items"] = new object?[] { "a", true, null },
        };

        await server.ServerSideEmitAsync("data", new object?[] { original, "tail" });

        var packet = Assert.Single(adapter.Packets);
        Assert.Equal("data", packet.EventName);
        Assert.Equal(2, packet.Args.Length);
        var normalized = Assert.IsType<Dictionary<string, object?>>(packet.Args[0]);
        Assert.Equal(7, normalized["n"]);
        Assert.Equal(new object?[] { "a", true, null }, Assert.IsType<object?[]>(normalized["items"]));
        Assert.Equal("tail", packet.Args[1]);

        original["n"] = 99;
        Assert.Equal(7, normalized["n"]);
    }

    [Fact]
    public async Task Timeout_NoResponses_UsesFakeClock_ReturnsPinnedError_AndCleansPending()
    {
        var time = new ManualTimeProvider();
        await using var cluster = Cluster.Create(peerCount: 2, requestsTimeoutMs: 70, time: time);
        var peerCalls = new List<string>();
        cluster.Server(1).OnServerSideEvent("timeout-none", _ =>
        {
            peerCalls.Add("peer1");
            return Task.CompletedTask;
        });
        cluster.Server(2).On("timeout-none", _ =>
        {
            peerCalls.Add("peer2");
            return Task.CompletedTask;
        });
        var baselineTimers = time.ActiveTimerCount;

        var task = cluster.Server(0).ServerSideEmitWithAckAsync("timeout-none", new object?[] { "x" });
        Assert.False(task.IsCompleted);
        Assert.Equal(1, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(1, cluster.Adapter(0).PendingRequestCount);
        Assert.Equal(baselineTimers + 1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(69);
        Assert.False(task.IsCompleted);

        time.AdvanceMilliseconds(1);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(result.IsSuccess);
        Assert.Equal("timeout reached: only 0 responses received out of 2", result.Error);
        Assert.Empty(result.Responses);
        Assert.Equal(new[] { "peer1", "peer2" }, peerCalls.OrderBy(x => x, StringComparer.Ordinal).ToArray());
        Assert.Equal(0, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Timeout_PartialResponses_PreservesPartial_AndLateAckIsIgnored()
    {
        var time = new ManualTimeProvider();
        await using var cluster = Cluster.Create(peerCount: 2, requestsTimeoutMs: 70, time: time);
        ServerSideEventContext? silentPeerContext = null;

        cluster.Server(1).On("timeout-partial", context =>
            context.Ack(new object?[] { "ok" }));
        cluster.Server(2).On("timeout-partial", context =>
        {
            silentPeerContext = context;
            return Task.CompletedTask;
        });
        var baselineTimers = time.ActiveTimerCount;

        var task = cluster.Server(0).ServerSideEmitWithAckAsync("timeout-partial", new object?[] { "y" });
        Assert.Equal(1, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(1, cluster.Adapter(0).PendingRequestCount);

        time.AdvanceMilliseconds(70);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(result.IsSuccess);
        Assert.Equal("timeout reached: only 1 responses received out of 2", result.Error);
        Assert.Equal(new object?[] { "ok" }, result.Responses);
        Assert.Equal(0, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);

        Assert.NotNull(silentPeerContext);
        await silentPeerContext!.Ack(new object?[] { "late" });
        Assert.Equal(new object?[] { "ok" }, result.Responses);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
    }

    [Fact]
    public async Task ExplicitTimeout_UsesNamespaceClock_ReturnsPinnedError_AndCleansPending()
    {
        var time = new ManualTimeProvider();
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace()) { ServerCount = 3 };
        var server = CreateServerWithAdapter(adapter, time);
        var baselineTimers = time.ActiveTimerCount;

        var task = server.ServerSideEmitWithAckAsync("slow", new object?[] { "x" }, timeoutMs: 50);
        Assert.False(task.IsCompleted);
        Assert.Equal(1, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers + 1, time.ActiveTimerCount);
        var packet = Assert.Single(adapter.Packets);

        time.AdvanceMilliseconds(49);
        Assert.False(task.IsCompleted);
        time.AdvanceMilliseconds(1);
        var result = await task.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.False(result.IsSuccess);
        Assert.Equal("timeout reached: only 0 responses received out of 2", result.Error);
        Assert.Empty(result.Responses);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);

        await packet.Ack!(SocketIoServerSideEmitResult.Succeeded(new object?[] { "late" }));
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal("timeout reached: only 0 responses received out of 2", result.Error);
    }

    [Fact]
    public async Task ExplicitTimeout_AcknowledgedBeforeTimer_CancelsTimerAndReturnsResponses()
    {
        var time = new ManualTimeProvider();
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace()) { ServerCount = 2 };
        var server = CreateServerWithAdapter(adapter, time);
        adapter.AckFactory = packet => packet.Ack!(SocketIoServerSideEmitResult.Succeeded(new object?[] { "early" }));
        var baselineTimers = time.ActiveTimerCount;

        var result = await server.ServerSideEmitWithAckAsync("fast", Array.Empty<object?>(), timeoutMs: 100);

        Assert.True(result.IsSuccess);
        Assert.Equal(new object?[] { "early" }, result.Responses);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);

        time.AdvanceMilliseconds(1_000);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task AdapterEmitFailure_Propagates_AndCleansPendingAndTimer()
    {
        var time = new ManualTimeProvider();
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace())
        {
            ServerCount = 3,
            ThrowOnEmit = true,
        };
        var server = CreateServerWithAdapter(adapter, time);
        var baselineTimers = time.ActiveTimerCount;

        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => server.ServerSideEmitAsync("fail", Array.Empty<object?>()));
        Assert.Equal("adapter emit failed", error.Message);

        var ackError = await Assert.ThrowsAsync<InvalidOperationException>(
            () => server.ServerSideEmitWithAckAsync("fail", Array.Empty<object?>(), timeoutMs: 100));
        Assert.Equal("adapter emit failed", ackError.Message);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task NestedServerSideEmit_InsideHandler_IsReentrantWithoutDeadlock()
    {
        await using var cluster = Cluster.Create(peerCount: 1);
        var localOuterCallsOnServer1 = 0;
        var localInnerCallsOnServer2 = 0;
        var peerInnerCallsOnServer1 = 0;

        cluster.Server(0).On("inner", context =>
        {
            peerInnerCallsOnServer1++;
            return context.Ack(new object?[] { "inner-ok" });
        });
        cluster.Server(0).On("outer", _ =>
        {
            localOuterCallsOnServer1++;
            return Task.CompletedTask;
        });
        cluster.Server(1).On("inner", _ =>
        {
            localInnerCallsOnServer2++;
            return Task.CompletedTask;
        });
        cluster.Server(1).On("outer", async context =>
        {
            var nested = await cluster.Server(1).ServerSideEmitWithAckAsync(
                "inner",
                new object?[] { "nested" });
            Assert.True(nested.IsSuccess);
            await context.Ack(new object?[] { nested.Responses[0] });
        });

        var result = await cluster.Server(0)
            .ServerSideEmitWithAckAsync("outer", new object?[] { "arg" })
            .WaitAsync(TimeSpan.FromSeconds(5));

        Assert.True(result.IsSuccess);
        Assert.Equal(new object?[] { "inner-ok" }, result.Responses);
        Assert.Equal(0, localOuterCallsOnServer1);
        Assert.Equal(0, localInnerCallsOnServer2);
        Assert.Equal(1, peerInnerCallsOnServer1);
        Assert.Equal(0, cluster.Server(0).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, cluster.Server(1).Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, cluster.Adapter(0).PendingRequestCount);
        Assert.Equal(0, cluster.Adapter(1).PendingRequestCount);
    }

    [Fact]
    public async Task CloseHook_FailsPendingRequestsAcrossNamespaces_AndCleansTimers()
    {
        var time = new ManualTimeProvider();
        var adapters = new List<ControllableAdapter>();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            AdapterFactory = ns =>
            {
                var adapter = new ControllableAdapter(ns) { ServerCount = 3 };
                adapters.Add(adapter);
                return adapter;
            },
        };
        var server = new SocketIoServer(options);
        var baselineTimers = time.ActiveTimerCount;
        var rootPending = server.Sockets.ServerSideEmitWithAckAsync("slow-root", Array.Empty<object?>(), timeoutMs: 1_000);
        var otherNamespace = server.Of("/other");
        var otherPending = otherNamespace.ServerSideEmitWithAckAsync("slow-other", Array.Empty<object?>(), timeoutMs: 1_000);

        Assert.Equal(baselineTimers + 2, time.ActiveTimerCount);
        Assert.Equal(1, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(1, otherNamespace.PendingServerSideEmitRequestCount);
        Assert.Equal(2, adapters.Count);

        server.FailPendingServerSideEmits("server shutting down");

        var rootResult = await rootPending.WaitAsync(TimeSpan.FromSeconds(5));
        var otherResult = await otherPending.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.False(rootResult.IsSuccess);
        Assert.Equal("server shutting down", rootResult.Error);
        Assert.False(otherResult.IsSuccess);
        Assert.Equal("server shutting down", otherResult.Error);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(0, otherNamespace.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);

        server.FailPendingServerSideEmits("server shutting down");
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task DispatchHook_ServerOnAlias_InvokesHandlersWithJsonArgs_SingleShotAck()
    {
        var server = new SocketIoServer();
        var target = Assert.IsAssignableFrom<ISocketIoServerSideEmitTarget>(server.Sockets);
        var calls = new List<string>();
        object? capturedResponse = null;
        var responseCalls = 0;

        server.On("ev", async context =>
        {
            calls.Add("on:" + context.EventName);
            Assert.Equal("a", context.Args[0]);
            var obj = Assert.IsType<Dictionary<string, object?>>(context.Args[1]);
            Assert.Equal(2L, obj["n"]);
            await context.Ack(new object?[] { "first" });
            await context.Ack(new object?[] { "second" });
        });
        server.OnServerSideEvent("ev", context =>
        {
            calls.Add("onServerSide:" + context.EventName);
            return context.Ack(new object?[] { "other-handler" });
        });

        await target.DispatchServerSideEmitAsync(
            "ev",
            new object?[] { "a", new Dictionary<string, object?> { ["n"] = 2L } },
            value =>
            {
                responseCalls++;
                capturedResponse = value;
                return Task.CompletedTask;
            });

        Assert.Equal(new[] { "on:ev", "onServerSide:ev" }, calls);
        Assert.Equal(1, responseCalls);
        Assert.Equal("first", capturedResponse);
    }

    [Fact]
    public async Task DispatchHook_NoAck_PassesNoOpAck_AndHandlerErrorIsIsolated()
    {
        var server = new SocketIoServer();
        var target = Assert.IsAssignableFrom<ISocketIoServerSideEmitTarget>(server.Sockets);
        var calls = new List<string>();

        server.On("noax", _ =>
        {
            calls.Add("throwing");
            throw new InvalidOperationException("handler failure");
        });
        server.On("noax", async context =>
        {
            calls.Add("second");
            await context.Ack(new object?[] { "ignored" });
        });

        await target.DispatchServerSideEmitAsync("noax", new object?[] { 1 }, ack: null);

        Assert.Equal(new[] { "throwing", "second" }, calls);
    }

    [Fact]
    public async Task DispatchHook_NoHandlers_DoesNotInvokeAck()
    {
        var server = new SocketIoServer();
        var target = Assert.IsAssignableFrom<ISocketIoServerSideEmitTarget>(server.Sockets);
        var responseCalls = 0;

        await target.DispatchServerSideEmitAsync(
            "missing",
            Array.Empty<object?>(),
            _ =>
            {
                responseCalls++;
                return Task.CompletedTask;
            });

        Assert.Equal(0, responseCalls);
    }

    [Fact]
    public async Task AdapterAsyncEmitFailure_Propagates_AndCleansPendingAndTimer()
    {
        var time = new ManualTimeProvider();
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace())
        {
            ServerCount = 3,
            ThrowOnEmitAsynchronously = true,
        };
        var server = CreateServerWithAdapter(adapter, time);
        var baselineTimers = time.ActiveTimerCount;

        var error = await Assert.ThrowsAsync<InvalidOperationException>(
            () => server.ServerSideEmitWithAckAsync("fail-async", Array.Empty<object?>(), timeoutMs: 100));
        Assert.Equal("adapter emit failed", error.Message);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Cancellation_CleansPendingRequestAndTimer()
    {
        var time = new ManualTimeProvider();
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace()) { ServerCount = 3 };
        var server = CreateServerWithAdapter(adapter, time);
        var baselineTimers = time.ActiveTimerCount;
        using var cancellation = new CancellationTokenSource();

        var task = server.ServerSideEmitWithAckAsync(
            "slow",
            Array.Empty<object?>(),
            timeoutMs: 1_000,
            cancellationToken: cancellation.Token);
        Assert.Equal(1, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers + 1, time.ActiveTimerCount);

        await cancellation.CancelAsync();
        await Assert.ThrowsAnyAsync<OperationCanceledException>(() => task.WaitAsync(TimeSpan.FromSeconds(5)));

        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
        Assert.Equal(baselineTimers, time.ActiveTimerCount);
    }

    [Fact]
    public async Task DispatchHook_BinaryAckResponse_IsRejectedClearly_WithoutInvokingAdapterAck()
    {
        var server = new SocketIoServer();
        var target = Assert.IsAssignableFrom<ISocketIoServerSideEmitTarget>(server.Sockets);
        Exception? captured = null;
        var responseCalls = 0;

        server.OnServerSideEvent("badack", async context =>
        {
            try
            {
                await context.Ack(new object?[] { new byte[] { 1, 2 } });
            }
            catch (Exception exception)
            {
                captured = exception;
            }
        });

        await target.DispatchServerSideEmitAsync(
            "badack",
            Array.Empty<object?>(),
            _ =>
            {
                responseCalls++;
                return Task.CompletedTask;
            });

        var error = Assert.IsType<NotSupportedException>(captured);
        Assert.Contains("JSON", error.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Contains("binary", error.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(0, responseCalls);
    }

    [Fact]
    public async Task AdapterCallback_InvokedTwice_IsIgnoredAfterFirstResult()
    {
        var adapter = new ControllableAdapter(new EmptyAdapterNamespace()) { ServerCount = 2 };
        var server = CreateServerWithAdapter(adapter);
        adapter.AckFactory = packet => Task.WhenAll(
            packet.Ack!(SocketIoServerSideEmitResult.Succeeded(new object?[] { "one" })),
            packet.Ack!(SocketIoServerSideEmitResult.Succeeded(new object?[] { "two" })));

        var result = await server.ServerSideEmitWithAckAsync("ev", Array.Empty<object?>());

        Assert.True(result.IsSuccess);
        Assert.Equal(new object?[] { "one" }, result.Responses);
        Assert.Equal(0, server.Sockets.PendingServerSideEmitRequestCount);
    }

    private static Task ctxNoOp(ServerSideEventContext context) => context.Ack(Array.Empty<object?>());

    private static SocketIoServer CreateServerWithAdapter(
        ControllableAdapter adapter,
        ManualTimeProvider? time = null)
    {
        var options = new SocketIoServerOptions
        {
            TimeProvider = time ?? new ManualTimeProvider(),
            AdapterFactory = _ => adapter,
        };
        return new SocketIoServer(options);
    }

    private sealed class CollectingTraceListener : TraceListener
    {
        private readonly object _gate = new();
        private readonly List<string> _messages = new();

        public IReadOnlyList<string> Messages
        {
            get
            {
                lock (_gate)
                {
                    return _messages.ToArray();
                }
            }
        }

        public override void Write(string? message)
        {
            if (message is null)
            {
                return;
            }

            lock (_gate)
            {
                _messages.Add(message);
            }
        }

        public override void WriteLine(string? message)
        {
            if (message is null)
            {
                return;
            }

            lock (_gate)
            {
                _messages.Add(message);
            }
        }
    }

    private sealed class UnsupportedPayload
    {
        public int Value { get; set; } = 1;
    }

    private sealed class EmptyAdapterNamespace : IAdapterNamespace
    {
        public string Name => "/";

        public IReadOnlyDictionary<string, IAdapterLocalSocket> Sockets { get; } =
            new Dictionary<string, IAdapterLocalSocket>(StringComparer.Ordinal);
    }

    private sealed class ControllableAdapter : InMemoryAdapter
    {
        private readonly object _packetsGate = new();
        private readonly List<ServerSideEmitPacket> _packets = new();

        public ControllableAdapter(IAdapterNamespace @namespace)
            : base(@namespace, new ManualTimeProvider())
        {
        }

        public int ServerCount { get; set; } = 1;

        public bool ThrowOnEmit { get; set; }

        public bool ThrowOnEmitAsynchronously { get; set; }

        public Func<ServerSideEmitPacket, Task>? AckFactory { get; set; }

        public IReadOnlyList<ServerSideEmitPacket> Packets
        {
            get
            {
                lock (_packetsGate)
                {
                    return _packets.ToArray();
                }
            }
        }

        public override Task ServerSideEmit(
            ServerSideEmitPacket packet,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(packet);
            cancellationToken.ThrowIfCancellationRequested();
            lock (_packetsGate)
            {
                _packets.Add(packet);
            }

            if (ThrowOnEmit)
            {
                throw new InvalidOperationException("adapter emit failed");
            }

            if (ThrowOnEmitAsynchronously)
            {
                return Task.FromException(new InvalidOperationException("adapter emit failed"));
            }

            var factory = AckFactory;
            return factory is null ? Task.CompletedTask : factory(packet);
        }

        public override Task<int> ServerCountAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(ServerCount);
        }
    }

    private sealed class FakePeerBus
    {
        private readonly object _gate = new();
        private readonly List<FakePeerAdapter> _adapters = new();

        public void Register(FakePeerAdapter adapter)
        {
            lock (_gate)
            {
                _adapters.Add(adapter);
            }
        }

        public void Unregister(FakePeerAdapter adapter)
        {
            lock (_gate)
            {
                _adapters.Remove(adapter);
            }
        }

        public int Count(string namespaceName)
        {
            lock (_gate)
            {
                return _adapters.Count(adapter =>
                    string.Equals(adapter.NamespaceName, namespaceName, StringComparison.Ordinal));
            }
        }

        public FakePeerAdapter[] GetPeers(FakePeerAdapter sender)
        {
            lock (_gate)
            {
                return _adapters
                    .Where(adapter => !ReferenceEquals(adapter, sender)
                        && string.Equals(adapter.NamespaceName, sender.NamespaceName, StringComparison.Ordinal))
                    .ToArray();
            }
        }
    }

    private sealed class FakePeerAdapter : InMemoryAdapter
    {
        private readonly object _gate = new();
        private readonly FakePeerBus _bus;
        private readonly ISocketIoServerSideEmitTarget? _target;
        private readonly string _namespaceName;
        private readonly int _requestsTimeoutMs;
        private readonly Dictionary<long, PendingPeerRequest> _pending = new();
        private readonly object _packetsGate = new();
        private readonly List<ServerSideEmitPacket> _packets = new();
        private long _nextRequestId;
        private int _serverSideEmitCalls;

        public FakePeerAdapter(
            FakePeerBus bus,
            IAdapterNamespace @namespace,
            TimeProvider timeProvider,
            int requestsTimeoutMs)
            : base(@namespace, timeProvider)
        {
            _bus = bus;
            _target = @namespace as ISocketIoServerSideEmitTarget;
            _namespaceName = @namespace.Name;
            _requestsTimeoutMs = requestsTimeoutMs;
            _bus.Register(this);
        }

        public string NamespaceName => _namespaceName;

        public int PendingRequestCount
        {
            get
            {
                lock (_gate)
                {
                    return _pending.Count;
                }
            }
        }

        public int ServerSideEmitCallCount => Volatile.Read(ref _serverSideEmitCalls);

        public IReadOnlyList<ServerSideEmitPacket> Packets
        {
            get
            {
                lock (_packetsGate)
                {
                    return _packets.ToArray();
                }
            }
        }

        public override Task<int> ServerCountAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.FromResult(_bus.Count(_namespaceName));
        }

        public override Task ServerSideEmit(
            ServerSideEmitPacket packet,
            CancellationToken cancellationToken = default)
        {
            ArgumentNullException.ThrowIfNull(packet);
            cancellationToken.ThrowIfCancellationRequested();
            Interlocked.Increment(ref _serverSideEmitCalls);
            lock (_packetsGate)
            {
                _packets.Add(packet);
            }

            var peers = _bus.GetPeers(this);
            if (packet.Ack is null)
            {
                return DispatchNoAckAsync(peers, packet, cancellationToken);
            }

            return DispatchWithAckAsync(peers, packet, cancellationToken);
        }

        public override async Task CloseAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            List<PendingPeerRequest> pending;
            List<ITimer> timers = new();
            lock (_gate)
            {
                pending = _pending.Values.ToList();
                _pending.Clear();
                foreach (var request in pending)
                {
                    request.Completed = true;
                    if (request.Timer is not null)
                    {
                        timers.Add(request.Timer);
                        request.Timer = null;
                    }
                }
            }

            foreach (var timer in timers)
            {
                DisposeTimer(timer);
            }

            var closeResult = new SocketIoServerSideEmitResult(
                pending.SelectMany(request => request.Responses).ToArray(),
                "adapter closed");
            foreach (var request in pending)
            {
                if (request.Packet.Ack is not null)
                {
                    await request.Packet.Ack(closeResult).ConfigureAwait(false);
                }
            }

            _bus.Unregister(this);
            await base.CloseAsync(cancellationToken).ConfigureAwait(false);
        }

        private async Task DispatchNoAckAsync(
            FakePeerAdapter[] peers,
            ServerSideEmitPacket packet,
            CancellationToken cancellationToken)
        {
            var tasks = new List<Task>(peers.Length);
            foreach (var peer in peers)
            {
                if (peer._target is null)
                {
                    continue;
                }

                tasks.Add(DispatchNoAckPeerAsync(peer._target, packet, cancellationToken));
            }

            await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        private static async Task DispatchNoAckPeerAsync(
            ISocketIoServerSideEmitTarget target,
            ServerSideEmitPacket packet,
            CancellationToken cancellationToken)
        {
            try
            {
                await target
                    .DispatchServerSideEmitAsync(
                        packet.EventName,
                        (object?[])packet.Args.Clone(),
                        ack: null,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Peer failures must not fail the sender's no-ack publish, matching adapter isolation.
            }
        }

        private Task DispatchWithAckAsync(
            FakePeerAdapter[] peers,
            ServerSideEmitPacket packet,
            CancellationToken cancellationToken)
        {
            var expected = peers.Length;
            if (expected == 0)
            {
                return packet.Ack!(SocketIoServerSideEmitResult.Succeeded());
            }

            long requestId;
            PendingPeerRequest pending;
            lock (_gate)
            {
                requestId = ++_nextRequestId;
                pending = new PendingPeerRequest(packet, expected);
                _pending[requestId] = pending;
            }

            ITimer timer;
            try
            {
                timer = TimeProvider.CreateTimer(
                    static state =>
                    {
                        var timerState = (PeerTimeoutState)state!;
                        timerState.Adapter.HandleTimeout(timerState.RequestId);
                    },
                    new PeerTimeoutState(this, requestId),
                    TimeSpan.FromMilliseconds(_requestsTimeoutMs),
                    Timeout.InfiniteTimeSpan);
            }
            catch
            {
                lock (_gate)
                {
                    _pending.Remove(requestId);
                }

                throw;
            }

            var disposeTimer = false;
            lock (_gate)
            {
                if (pending.Completed)
                {
                    disposeTimer = true;
                }
                else
                {
                    pending.Timer = timer;
                }
            }

            if (disposeTimer)
            {
                DisposeTimer(timer);
            }

            var tasks = new List<Task>(peers.Length);
            foreach (var peer in peers)
            {
                if (peer._target is null)
                {
                    continue;
                }

                Func<object?, Task> peerAck = value => RecordResponse(requestId, value);
                tasks.Add(DispatchWithAckPeerAsync(peer._target, packet, peerAck, cancellationToken));
            }

            return AwaitPeerDispatchAsync(tasks);
        }

        private static async Task DispatchWithAckPeerAsync(
            ISocketIoServerSideEmitTarget target,
            ServerSideEmitPacket packet,
            Func<object?, Task> ack,
            CancellationToken cancellationToken)
        {
            try
            {
                await target
                    .DispatchServerSideEmitAsync(
                        packet.EventName,
                        (object?[])packet.Args.Clone(),
                        ack,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Peer failures are isolated; a missing response surfaces as an adapter timeout.
            }
        }

        private static async Task AwaitPeerDispatchAsync(List<Task> tasks)
        {
            await Task.WhenAll(tasks).ConfigureAwait(false);
        }

        private Task RecordResponse(long requestId, object? value)
        {
            PendingPeerRequest? pending;
            ITimer? timer = null;
            SocketIoServerSideEmitResult? result = null;
            lock (_gate)
            {
                if (!_pending.TryGetValue(requestId, out pending) || pending.Completed)
                {
                    return Task.CompletedTask;
                }

                pending.Responses.Add(value);
                if (pending.Responses.Count < pending.Expected)
                {
                    return Task.CompletedTask;
                }

                pending.Completed = true;
                _pending.Remove(requestId);
                timer = pending.Timer;
                pending.Timer = null;
                result = SocketIoServerSideEmitResult.Succeeded(pending.Responses.ToArray());
            }

            DisposeTimer(timer);
            return pending.Packet.Ack is null
                ? Task.CompletedTask
                : pending.Packet.Ack(result);
        }

        private void HandleTimeout(long requestId)
        {
            PendingPeerRequest? pending;
            ITimer? timer = null;
            SocketIoServerSideEmitResult? result = null;
            lock (_gate)
            {
                if (!_pending.TryGetValue(requestId, out pending) || pending.Completed)
                {
                    return;
                }

                pending.Completed = true;
                _pending.Remove(requestId);
                timer = pending.Timer;
                pending.Timer = null;
                result = new SocketIoServerSideEmitResult(
                    pending.Responses.ToArray(),
                    $"timeout reached: only {pending.Responses.Count} responses received out of {pending.Expected}");
            }

            DisposeTimer(timer);
            if (pending.Packet.Ack is not null)
            {
                _ = pending.Packet.Ack(result);
            }
        }

        private static void DisposeTimer(ITimer? timer)
        {
            if (timer is null)
            {
                return;
            }

            try
            {
                timer.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }

        private sealed class PendingPeerRequest
        {
            public PendingPeerRequest(ServerSideEmitPacket packet, int expected)
            {
                Packet = packet;
                Expected = expected;
            }

            public ServerSideEmitPacket Packet { get; }

            public int Expected { get; }

            public List<object?> Responses { get; } = new();

            public ITimer? Timer { get; set; }

            public bool Completed { get; set; }
        }

        private sealed class PeerTimeoutState
        {
            public PeerTimeoutState(FakePeerAdapter adapter, long requestId)
            {
                Adapter = adapter;
                RequestId = requestId;
            }

            public FakePeerAdapter Adapter { get; }

            public long RequestId { get; }
        }
    }

    private sealed class Cluster : IAsyncDisposable
    {
        private readonly int _requestsTimeoutMs;

        private Cluster(ManualTimeProvider time, FakePeerBus bus, int requestsTimeoutMs)
        {
            Time = time;
            Bus = bus;
            _requestsTimeoutMs = requestsTimeoutMs;
        }

        public ManualTimeProvider Time { get; }

        public FakePeerBus Bus { get; }

        public List<SocketIoServer> Servers { get; } = new();

        public List<FakePeerAdapter> Adapters { get; } = new();

        public static Cluster Create(
            int peerCount,
            int requestsTimeoutMs = 150,
            ManualTimeProvider? time = null)
        {
            var cluster = new Cluster(time ?? new ManualTimeProvider(), new FakePeerBus(), requestsTimeoutMs);
            for (var index = 0; index < peerCount + 1; index++)
            {
                cluster.AddServer();
            }

            return cluster;
        }

        public SocketIoServer AddServer()
        {
            var options = new SocketIoServerOptions
            {
                TimeProvider = Time,
                AdapterFactory = @namespace =>
                {
                    var adapter = new FakePeerAdapter(Bus, @namespace, Time, _requestsTimeoutMs);
                    Adapters.Add(adapter);
                    return adapter;
                },
            };
            var server = new SocketIoServer(options);
            Servers.Add(server);
            return server;
        }

        public SocketIoServer Server(int index) => Servers[index];

        public FakePeerAdapter Adapter(int index) => Adapters[index];

        public async ValueTask DisposeAsync()
        {
            foreach (var adapter in Adapters.ToArray())
            {
                try
                {
                    await adapter.CloseAsync().ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }
        }
    }
}
