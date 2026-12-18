using System.Collections.Concurrent;
using System.Text;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.SocketIo;

/// <summary>
/// Deterministic regressions for F2-B2 (cancellable CONNECT middleware / detached POST release) and
/// F4 row 37 (polling/upgrade flush-before-close ordering). Uses ManualTimeProvider and in-memory fake
/// transports only; no real waits or network I/O.
/// </summary>
[Trait("Category", "SocketIoLifecycle")]
public sealed class RemediationCloseAndMiddlewareTests
{
    private static readonly TimeSpan BoundedWait = TimeSpan.FromSeconds(5);

    [Fact]
    public async Task ConnectTimeout_NeverCallingMiddleware_CompletesReceiveTask_WithoutGateRelease()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time, ConnectTimeout = 70 };
        var transport = new RecordingConnectionTransport("websocket");
        var connection = new EngineIoConnection("remediation-never-1", transport, options, "127.0.0.1");
        transport.Connection = connection;
        var server = new SocketIoServer(options);
        var middlewareEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var neverCompletes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Use((socket, next) =>
        {
            middlewareEntered.TrySetResult();
            return neverCompletes.Task;
        });
        await connection.OpenAsync();
        var client = new SocketIoClient(connection, options, server);
        try
        {
            var receiveTask = connection.ReceivePacketAsync(Message("0{}"));
            await middlewareEntered.Task.WaitAsync(BoundedWait);
            Assert.False(receiveTask.IsCompleted);
            Assert.Equal(1, server.Sockets.PreConnectSocketCount);

            time.AdvanceMilliseconds(69);
            Assert.False(receiveTask.IsCompleted);
            time.AdvanceMilliseconds(1);

            Assert.True(client.IsClosed);
            Assert.True(connection.IsClosed);
            await receiveTask.WaitAsync(BoundedWait);
            await client.ShutdownTask.WaitAsync(BoundedWait);

            Assert.Equal(0, server.Sockets.PreConnectSocketCount);
            Assert.Empty(server.Sockets.Sockets);
            Assert.Equal(0, time.ActiveTimerCount);
            Assert.DoesNotContain(transport.Sent, packet => packet.Type == EngineIoPacketType.Message);
        }
        finally
        {
            await client.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task ConnectTimeout_NeverCallingMiddleware_CompletesWebSocketReceiveLoop()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time, ConnectTimeout = 70 };
        var fake = new BlockingFakeWebSocket();
        var connection = new EngineIoConnection("remediation-never-loop", fake, options, "127.0.0.1");
        var server = new SocketIoServer(options);
        var middlewareEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var neverCompletes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Use((socket, next) =>
        {
            middlewareEntered.TrySetResult();
            return neverCompletes.Task;
        });
        await connection.OpenAsync();
        var client = new SocketIoClient(connection, options, server);
        fake.Enqueue(EngineIoWebSocketMessage.FromText("40{}"));
        try
        {
            var loopTask = connection.ReceiveLoopAsync();
            await middlewareEntered.Task.WaitAsync(BoundedWait);
            Assert.False(loopTask.IsCompleted);

            time.AdvanceMilliseconds(70);

            Assert.True(client.IsClosed);
            Assert.True(connection.IsClosed);
            await loopTask.WaitAsync(BoundedWait);
            await client.ShutdownTask.WaitAsync(BoundedWait);
            Assert.Equal(0, time.ActiveTimerCount);
        }
        finally
        {
            await client.DisposeAsync();
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task ConnectTimeout_NeverCallingMiddleware_CompletesPollingPost()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time, ConnectTimeout = 70 };
        var server = new SocketIoServer(options);
        var middlewareEntered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var neverCompletes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Use((socket, next) =>
        {
            middlewareEntered.TrySetResult();
            return neverCompletes.Task;
        });

        var open = await server.Engine.ProcessHttpRequestAsync(PollingGet());
        Assert.Equal(200, open.StatusCode);
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));

        var postTask = server.Engine.ProcessHttpRequestAsync(PollingPost(sid, "40{}"));
        await middlewareEntered.Task.WaitAsync(BoundedWait);
        Assert.False(postTask.IsCompleted);

        time.AdvanceMilliseconds(69);
        Assert.False(postTask.IsCompleted);
        time.AdvanceMilliseconds(1);

        var post = await postTask.WaitAsync(BoundedWait);
        Assert.NotNull(post);
        Assert.Equal(200, post!.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));
        Assert.Equal(0, server.Engine.ClientsCount);
        Assert.Empty(server.Sockets.Sockets);
        Assert.Equal(0, server.Sockets.PreConnectSocketCount);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task PollingTransport_CloseAsync_ReleasesDetachedPostProcessing()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            PingInterval = 60_000,
            PingTimeout = 60_000,
        };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("remediation-detached-post", transport, options, "127.0.0.1");
        transport.Connection = connection;
        var entered = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        var neverCompletes = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.OnMessageReceived += packet =>
        {
            entered.TrySetResult();
            return neverCompletes.Task;
        };
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(PollingGet());

            var postTask = transport.HandleRequestAsync(PollingPost("remediation-detached-post", "4hello"));
            await entered.Task.WaitAsync(BoundedWait);
            Assert.False(postTask.IsCompleted);

            await transport.CloseAsync();
            var post = await postTask.WaitAsync(BoundedWait);
            Assert.NotNull(post);
            Assert.Equal(200, post!.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));
            Assert.True(transport.IsClosed);
        }
        finally
        {
            await connection.DisposeAsync();
            await transport.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task DisconnectClose_Polling_FlushesImmediateEventAndDisconnectToNextGet()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
            PingInterval = 60_000,
            PingTimeout = 60_000,
        };
        var server = new SocketIoServer(options);
        server.OnConnection(async socket =>
        {
            await socket.EmitAsync("tunnel_error", new object?[] { "Tunnel access denied" });
            await socket.DisconnectAsync(close: true);
        });

        var open = await server.Engine.ProcessHttpRequestAsync(PollingGet());
        Assert.Equal(200, open.StatusCode);
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));

        var post = await server.Engine.ProcessHttpRequestAsync(PollingPost(sid, "40{}")).WaitAsync(BoundedWait);
        Assert.Equal(200, post.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));
        Assert.Equal(0, server.Engine.ClientsCount);
        Assert.Equal(0, time.ActiveTimerCount);

        var poll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.Equal(200, poll.StatusCode);
        var payload = EngineIoParser.DecodePayload(Encoding.UTF8.GetString(poll.Body));
        var messages = payload.Where(packet => packet.Type == EngineIoPacketType.Message).Select(packet => packet.Data).ToArray();
        Assert.Contains(messages, data => data!.StartsWith("0{", StringComparison.Ordinal));
        Assert.Contains(messages, data => data == "2[\"tunnel_error\",\"Tunnel access denied\"]");
        Assert.Contains(messages, data => data == "1");
        Assert.DoesNotContain(payload, packet => packet.Type == EngineIoPacketType.Close);
        var ackIndex = Array.FindIndex(messages, data => data!.StartsWith("0{", StringComparison.Ordinal));
        var eventIndex = Array.FindIndex(messages, data => data == "2[\"tunnel_error\",\"Tunnel access denied\"]");
        var disconnectIndex = Array.FindIndex(messages, data => data == "1");
        Assert.True(ackIndex >= 0 && ackIndex < eventIndex && eventIndex < disconnectIndex);

        var closePoll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.Equal(200, closePoll.StatusCode);
        Assert.Equal("6\u001e1", Encoding.UTF8.GetString(closePoll.Body));

        var after = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid));
        Assert.Equal(400, after.StatusCode);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task DisconnectClose_PollingWithPendingGet_FlushesEventAndDisconnectAcrossCurrentAndNextPoll()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
            PingInterval = 60_000,
            PingTimeout = 60_000,
        };
        var server = new SocketIoServer(options);
        server.OnConnection(async socket =>
        {
            await socket.EmitAsync("tunnel_error", new object?[] { "Preferred subdomain unavailable" });
            await socket.DisconnectAsync(close: true);
        });

        var open = await server.Engine.ProcessHttpRequestAsync(PollingGet());
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));

        var pendingPoll = server.Engine.ProcessHttpRequestAsync(PollingGet(sid));
        Assert.False(pendingPoll.IsCompleted);

        var post = await server.Engine.ProcessHttpRequestAsync(PollingPost(sid, "40{}")).WaitAsync(BoundedWait);
        Assert.Equal(200, post.StatusCode);

        var firstPoll = await pendingPoll.WaitAsync(BoundedWait);
        Assert.Equal(200, firstPoll.StatusCode);
        var firstPayload = EngineIoParser.DecodePayload(Encoding.UTF8.GetString(firstPoll.Body));
        Assert.Contains(
            firstPayload,
            packet => packet.Type == EngineIoPacketType.Message
                && packet.Data is not null
                && packet.Data.StartsWith("0{", StringComparison.Ordinal));

        var nextPoll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.Equal(200, nextPoll.StatusCode);
        var nextPayload = EngineIoParser.DecodePayload(Encoding.UTF8.GetString(nextPoll.Body));
        Assert.Contains(
            nextPayload,
            packet => packet.Type == EngineIoPacketType.Message
                && packet.Data == "2[\"tunnel_error\",\"Preferred subdomain unavailable\"]");
        Assert.Contains(
            nextPayload,
            packet => packet.Type == EngineIoPacketType.Message
                && packet.Data == "1");
        Assert.DoesNotContain(nextPayload, packet => packet.Type == EngineIoPacketType.Close);

        var closePoll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.Equal(200, closePoll.StatusCode);
        Assert.Equal("6\u001e1", Encoding.UTF8.GetString(closePoll.Body));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task DisconnectClose_DuringPollingToWebSocketUpgrade_FlushesEventAndDisconnectViaPolling()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
            PingInterval = 60_000,
            PingTimeout = 60_000,
            UpgradeTimeout = 1_000,
        };
        var server = new SocketIoServer(options);
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var open = await server.Engine.ProcessHttpRequestAsync(PollingGet());
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));
        var post = await server.Engine.ProcessHttpRequestAsync(PollingPost(sid, "40{}")).WaitAsync(BoundedWait);
        Assert.Equal(200, post.StatusCode);
        var ackPoll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.StartsWith("40{", Encoding.UTF8.GetString(ackPoll.Body));
        var socket = await connected.Task.WaitAsync(BoundedWait);

        var fake = new BlockingFakeWebSocket();
        var upgradeTask = server.Engine.ProcessWebSocketAsync(WebSocketUpgradeRequest(sid), fake);
        fake.Enqueue(EngineIoWebSocketMessage.FromText("2probe"));
        await fake.WaitForTextAsync("3probe").WaitAsync(BoundedWait);
        Assert.False(upgradeTask.IsCompleted);

        await socket.EmitAsync("tunnel_error", new object?[] { "Tunnel access denied" });
        await socket.DisconnectAsync(close: true).WaitAsync(BoundedWait);

        await upgradeTask.WaitAsync(BoundedWait);
        var candidateClose = Assert.Single(fake.CloseCalls);
        Assert.Equal(1005, candidateClose.StatusCode);
        Assert.Null(candidateClose.Reason);

        var poll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.Equal(200, poll.StatusCode);
        var payload = EngineIoParser.DecodePayload(Encoding.UTF8.GetString(poll.Body));
        Assert.Contains(
            payload,
            packet => packet.Type == EngineIoPacketType.Message
                && packet.Data == "2[\"tunnel_error\",\"Tunnel access denied\"]");
        Assert.Contains(
            payload,
            packet => packet.Type == EngineIoPacketType.Message
                && packet.Data == "1");
        Assert.DoesNotContain(payload, packet => packet.Type == EngineIoPacketType.Close);

        var closePoll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.Equal(200, closePoll.StatusCode);
        Assert.Equal("6\u001e1", Encoding.UTF8.GetString(closePoll.Body));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task DisconnectClose_AfterPollingToWebSocketUpgrade_SendsEventDisconnectAndCloseFrameOverWebSocket()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            ConnectTimeout = 5_000,
            PingInterval = 60_000,
            PingTimeout = 60_000,
            UpgradeTimeout = 1_000,
        };
        var server = new SocketIoServer(options);
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        var open = await server.Engine.ProcessHttpRequestAsync(PollingGet());
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));
        var post = await server.Engine.ProcessHttpRequestAsync(PollingPost(sid, "40{}")).WaitAsync(BoundedWait);
        Assert.Equal(200, post.StatusCode);
        var ackPoll = await server.Engine.ProcessHttpRequestAsync(PollingGet(sid)).WaitAsync(BoundedWait);
        Assert.StartsWith("40{", Encoding.UTF8.GetString(ackPoll.Body));
        var socket = await connected.Task.WaitAsync(BoundedWait);

        Assert.True(server.Engine.TryGetConnection(sid, out var connection));
        var upgraded = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
        connection!.Upgrade += _ => upgraded.TrySetResult();

        var fake = new BlockingFakeWebSocket();
        var upgradeTask = server.Engine.ProcessWebSocketAsync(WebSocketUpgradeRequest(sid), fake);
        fake.Enqueue(EngineIoWebSocketMessage.FromText("2probe"));
        await fake.WaitForTextAsync("3probe").WaitAsync(BoundedWait);
        fake.Enqueue(EngineIoWebSocketMessage.FromText("5"));
        await upgraded.Task.WaitAsync(BoundedWait);
        Assert.Equal("websocket", connection.TransportName);

        await socket.EmitAsync("tunnel_error", new object?[] { "Tunnel access denied" });
        await socket.DisconnectAsync(close: true).WaitAsync(BoundedWait);
        await upgradeTask.WaitAsync(BoundedWait);

        var webSocketSends = fake.TextSent;
        var eventIndex = webSocketSends.FindIndex(text => text == "42[\"tunnel_error\",\"Tunnel access denied\"]");
        var disconnectIndex = webSocketSends.IndexOf("41");
        var closeIndex = webSocketSends.LastIndexOf("1");
        Assert.True(eventIndex >= 0, $"Missing event frame in {string.Join(" | ", webSocketSends)}");
        Assert.True(disconnectIndex > eventIndex, $"Disconnect must follow event in {string.Join(" | ", webSocketSends)}");
        Assert.True(closeIndex > disconnectIndex, $"Close frame must follow disconnect in {string.Join(" | ", webSocketSends)}");
        var closeCall = Assert.Single(fake.CloseCalls);
        Assert.Equal(1000, closeCall.StatusCode);
        Assert.Equal("Closing", closeCall.Reason);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    private static EngineIoPacket Message(string data) =>
        new(EngineIoPacketType.Message, data);

    private static string ParseOpenSid(string openBody)
    {
        Assert.StartsWith("0", openBody);
        using var document = System.Text.Json.JsonDocument.Parse(openBody[1..]);
        return document.RootElement.GetProperty("sid").GetString()!;
    }

    private static EngineIoHttpRequest PollingGet(string? sid = null)
    {
        var query = sid is null
            ? "?EIO=4&transport=polling"
            : $"?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}";
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = query,
            Query = sid is null
                ? HandshakeTestRequests.Query(("EIO", "4"), ("transport", "polling"))
                : HandshakeTestRequests.Query(("EIO", "4"), ("transport", "polling"), ("sid", sid)),
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = Stream.Null,
            ContentLength = 0,
            RemoteAddress = "127.0.0.1",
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
            Query = HandshakeTestRequests.Query(("EIO", "4"), ("transport", "polling"), ("sid", sid)),
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = new MemoryStream(bytes),
            ContentLength = bytes.Length,
            RemoteAddress = "127.0.0.1",
        };
    }

    private static EngineIoHttpRequest WebSocketUpgradeRequest(string sid)
    {
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = "/socket.io/",
            QueryString = $"?EIO=4&transport=websocket&sid={Uri.EscapeDataString(sid)}",
            Query = HandshakeTestRequests.Query(("EIO", "4"), ("transport", "websocket"), ("sid", sid)),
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

    private sealed class BlockingFakeWebSocket : IEngineIoWebSocket
    {
        private readonly object _gate = new();
        private readonly Queue<EngineIoWebSocketMessage> _inbound = new();
        private readonly List<(Func<string, bool> Match, TaskCompletionSource<string> Completion)> _textWaiters = new();
        private readonly ConcurrentQueue<(int StatusCode, string? Reason)> _closeCalls = new();
        private TaskCompletionSource<EngineIoWebSocketMessage?>? _pendingReceive;
        private bool _isOpen = true;

        public List<string> TextSent { get; } = new();

        public IReadOnlyList<(int StatusCode, string? Reason)> CloseCalls
        {
            get
            {
                lock (_gate)
                {
                    return _closeCalls.ToArray();
                }
            }
        }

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

        public void Enqueue(EngineIoWebSocketMessage message)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter;
            lock (_gate)
            {
                waiter = _pendingReceive;
                _pendingReceive = null;
                if (waiter is null)
                {
                    _inbound.Enqueue(message);
                }
            }

            waiter?.TrySetResult(message);
        }

        public Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?> waiter;
            lock (_gate)
            {
                if (_inbound.Count > 0)
                {
                    return Task.FromResult<EngineIoWebSocketMessage?>(_inbound.Dequeue());
                }

                if (!_isOpen)
                {
                    return Task.FromResult<EngineIoWebSocketMessage?>(null);
                }

                waiter = new TaskCompletionSource<EngineIoWebSocketMessage?>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                _pendingReceive = waiter;
            }

            if (cancellationToken.CanBeCanceled)
            {
                var registration = cancellationToken.Register(() =>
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
                _ = waiter.Task.ContinueWith(
                    _ => registration.Dispose(),
                    CancellationToken.None,
                    TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }

            return waiter.Task;
        }

        public Task<string> WaitForTextAsync(string expected)
        {
            lock (_gate)
            {
                if (TextSent.Contains(expected, StringComparer.Ordinal))
                {
                    return Task.FromResult(expected);
                }

                var waiter = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                _textWaiters.Add((text => text == expected, waiter));
                return waiter.Task;
            }
        }

        public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
        {
            List<TaskCompletionSource<string>>? completed = null;
            lock (_gate)
            {
                TextSent.Add(text);
                for (var index = _textWaiters.Count - 1; index >= 0; index--)
                {
                    if (_textWaiters[index].Match(text))
                    {
                        completed ??= new List<TaskCompletionSource<string>>();
                        completed.Add(_textWaiters[index].Completion);
                        _textWaiters.RemoveAt(index);
                    }
                }
            }

            if (completed is not null)
            {
                foreach (var waiter in completed)
                {
                    waiter.TrySetResult(text);
                }
            }

            return Task.CompletedTask;
        }

        public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
            Task.CompletedTask;

        public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter;
            lock (_gate)
            {
                _closeCalls.Enqueue((statusCode, reason));
                _isOpen = false;
                waiter = _pendingReceive;
                _pendingReceive = null;
            }

            waiter?.TrySetResult(null);
            return Task.CompletedTask;
        }
    }
}
