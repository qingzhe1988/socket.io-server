using System.Text;
using System.Text.Json;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;
using Xunit;

namespace SocketIo.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoServer")]
public sealed class EngineIoServerTests
{
    [Fact]
    public async Task PollingSession_OpenHandshake_AttachAndClose_UpdatesCountEventsAndTimers()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions { TimeProvider = time, Diagnostics = diagnostics };
        var server = new EngineIoServer(options);
        var timeline = new EventLog();
        server.ConnectionOpened += connection => timeline.Add($"open:{connection.Sid}");
        server.ConnectionClosed += (connection, reason, _) => timeline.Add($"close:{connection.Sid}:{reason}");
        server.PacketReceived += (connection, packet) => timeline.Add($"packet:{connection.Sid}:{packet.Type}:{packet.Data}");

        var openResponse = await server.ProcessHttpRequestAsync(PollingRequest("GET"));

        Assert.Equal(200, openResponse.StatusCode);
        Assert.Equal("text/plain; charset=UTF-8", openResponse.Headers["Content-Type"]);
        Assert.Equal("no-store", openResponse.Headers["cache-control"]);
        var openBody = Encoding.UTF8.GetString(openResponse.Body);
        var sid = ParseOpenSid(openBody);
        Assert.Equal(20, sid.Length);
        using (var openJson = JsonDocument.Parse(openBody[1..]))
        {
            Assert.Equal(new[] { "sid", "upgrades", "pingInterval", "pingTimeout", "maxPayload" },
                openJson.RootElement.EnumerateObject().Select(property => property.Name).ToArray());
            Assert.Equal(new[] { "websocket" }, StringArray(openJson.RootElement.GetProperty("upgrades")));
            Assert.Equal(25000, openJson.RootElement.GetProperty("pingInterval").GetInt32());
            Assert.Equal(20000, openJson.RootElement.GetProperty("pingTimeout").GetInt32());
            Assert.Equal(1_000_000, openJson.RootElement.GetProperty("maxPayload").GetInt64());
        }

        Assert.Equal(1, server.ClientsCount);
        Assert.True(server.TryGetConnection(sid, out var connection));
        Assert.NotNull(connection);
        Assert.Equal(EngineIoConnectionState.Open, connection!.State);
        Assert.Single(server.Connections);
        Assert.Equal(1, time.ActiveTimerCount);
        Assert.Equal(new[] { $"open:{sid}" }, timeline.Snapshot());
        Assert.Equal(new[] { (sid, "polling") }, diagnostics.Opened.ToArray());

        // Existing-sid polling GET attaches to the same session and flushes outbound frames.
        var pollTask = server.ProcessHttpRequestAsync(PollingRequest("GET", sid));
        Assert.False(pollTask.IsCompleted);
        await connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "live"));
        var pollResponse = await pollTask;
        Assert.Equal(200, pollResponse.StatusCode);
        Assert.Equal("4live", Encoding.UTF8.GetString(pollResponse.Body));

        // Existing-sid polling POST dispatches inbound packets after the open handshake.
        var postResponse = await server.ProcessHttpRequestAsync(PollingRequest("POST", sid, body: "4inbound"));
        Assert.Equal(200, postResponse.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(postResponse.Body));
        Assert.Equal(
            new[] { $"open:{sid}", $"packet:{sid}:Message:inbound" },
            timeline.Snapshot());
        Assert.Equal(new[] { (sid, "message") }, diagnostics.Received.ToArray());

        // Client close packet closes with Node "transport close" reason and cleans up.
        var closeResponse = await server.ProcessHttpRequestAsync(PollingRequest("POST", sid, body: "1"));
        Assert.Equal(200, closeResponse.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(closeResponse.Body));
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.False(server.TryGetConnection(sid, out _));
        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal("transport close", connection.CloseReason);
        Assert.Equal(
            new[]
            {
                $"open:{sid}",
                $"packet:{sid}:Message:inbound",
                $"packet:{sid}:Close:",
                $"close:{sid}:transport close",
            },
            timeline.Snapshot());
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Contains((sid, "transport close"), diagnostics.Closed);

        await server.CloseAsync();
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task MultipleSessions_AcrossPollingAndWebSocket_AreIsolated_AndClosingOneKeepsOtherHealthy()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions { TimeProvider = time, Diagnostics = diagnostics };
        var server = new EngineIoServer(options);
        var timeline = new EventLog();
        server.ConnectionOpened += connection => timeline.Add($"open:{connection.Sid}");
        server.ConnectionClosed += (connection, reason, _) => timeline.Add($"close:{connection.Sid}:{reason}");

        var openA = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sidA = ParseOpenSid(Encoding.UTF8.GetString(openA.Body));
        Assert.True(server.TryGetConnection(sidA, out var connectionA));

        var openedB = new TaskCompletionSource<EngineIoConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.ConnectionOpened += connection =>
        {
            if (!string.Equals(connection.Sid, sidA, StringComparison.Ordinal))
            {
                openedB.TrySetResult(connection);
            }
        };
        var fakeB = new ServerFakeWebSocket();
        var wsTaskB = server.ProcessWebSocketAsync(WebSocketRequest(), fakeB);
        var connectionB = await openedB.Task;
        var sidB = connectionB.Sid;

        Assert.NotEqual(sidA, sidB);
        Assert.StartsWith("0", Assert.Single(fakeB.TextSent));
        Assert.Equal(2, server.ClientsCount);
        Assert.Equal(2, server.Connections.Count);
        Assert.Equal(2, time.ActiveTimerCount);
        Assert.Equal(new[] { $"open:{sidA}", $"open:{sidB}" }, timeline.Snapshot().Where(item => item.StartsWith("open:")).ToArray());

        var messageB = new TaskCompletionSource<EngineIoPacket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.PacketReceived += (connection, packet) =>
        {
            if (ReferenceEquals(connection, connectionB)
                && packet.Type == EngineIoPacketType.Message
                && string.Equals(packet.Data, "helloB", StringComparison.Ordinal))
            {
                messageB.TrySetResult(packet);
            }
        };

        var postA = await server.ProcessHttpRequestAsync(PollingRequest("POST", sidA, body: "4helloA"));
        Assert.Equal(200, postA.StatusCode);
        fakeB.Enqueue(EngineIoWebSocketMessage.FromText("4helloB"));
        var receivedB = await messageB.Task;
        Assert.Equal("helloB", receivedB.Data);

        // Outbound traffic stays on each session's own transport.
        await connectionA!.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "downA"));
        var pollA = await server.ProcessHttpRequestAsync(PollingRequest("GET", sidA));
        Assert.Equal("4downA", Encoding.UTF8.GetString(pollA.Body));

        await connectionB.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "downB"));
        await fakeB.WaitForTextAsync(text => text == "4downB");
        Assert.Contains("4downB", fakeB.TextSent);

        // Close session A only.
        var closeA = await server.ProcessHttpRequestAsync(PollingRequest("POST", sidA, body: "1"));
        Assert.Equal(200, closeA.StatusCode);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(EngineIoConnectionState.Closed, connectionA.State);
        Assert.Equal(EngineIoConnectionState.Open, connectionB.State);
        Assert.True(fakeB.IsOpen);
        Assert.False(wsTaskB.IsCompleted);
        Assert.Equal(1, time.ActiveTimerCount);
        Assert.Contains($"close:{sidA}:transport close", timeline.Snapshot());
        Assert.DoesNotContain(timeline.Snapshot(), item => item.StartsWith($"close:{sidB}:", StringComparison.Ordinal));

        // Session B continues to receive messages after A is gone.
        var stillB = new TaskCompletionSource<EngineIoPacket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.PacketReceived += (connection, packet) =>
        {
            if (ReferenceEquals(connection, connectionB)
                && packet.Type == EngineIoPacketType.Message
                && string.Equals(packet.Data, "stillB", StringComparison.Ordinal))
            {
                stillB.TrySetResult(packet);
            }
        };
        fakeB.Enqueue(EngineIoWebSocketMessage.FromText("4stillB"));
        Assert.Equal("stillB", (await stillB.Task).Data);

        // Remote WebSocket close tears down session B.
        fakeB.Enqueue(EngineIoWebSocketMessage.Close(1000, "bye"));
        await wsTaskB;

        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Contains($"close:{sidB}:transport close", timeline.Snapshot());
        Assert.Equal(2, diagnostics.Opened.Count);
        Assert.Equal(2, diagnostics.Closed.Count);

        await server.CloseAsync();
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task WebSocketHandshake_SendsOpenBeforePreQueuedMessage_AndRaisesConnectionOpenedFirst()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var server = new EngineIoServer(options);

        var fake = new ServerFakeWebSocket();
        fake.Enqueue(EngineIoWebSocketMessage.FromText("4early"));

        var order = new EventLog();
        var openSentBeforeConnectionEvent = false;
        server.ConnectionOpened += _ =>
        {
            lock (order)
            {
                openSentBeforeConnectionEvent = fake.TextSent.Count == 1 && fake.TextSent[0].StartsWith('0');
            }

            order.Add("connection-opened");
        };
        var earlyPacket = new TaskCompletionSource<(EngineIoConnection Connection, EngineIoPacket Packet)>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        server.PacketReceived += (connection, packet) =>
        {
            order.Add($"packet:{packet.Type}:{packet.Data}");
            if (packet.Type == EngineIoPacketType.Message
                && string.Equals(packet.Data, "early", StringComparison.Ordinal))
            {
                earlyPacket.TrySetResult((connection, packet));
            }
        };

        var wsTask = server.ProcessWebSocketAsync(WebSocketRequest(), fake);
        var (connection, received) = await earlyPacket.Task;

        Assert.Equal("early", received.Data);
        Assert.True(openSentBeforeConnectionEvent);
        Assert.StartsWith("0", fake.TextSent[0]);
        Assert.Contains($"\"sid\":\"{connection.Sid}\"", fake.TextSent[0]);
        Assert.Equal(new[] { "connection-opened", "packet:Message:early" }, order.Snapshot());
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        fake.Enqueue(EngineIoWebSocketMessage.Close());
        await wsTask;

        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);
        await server.CloseAsync();
    }

    [Fact]
    public async Task InvalidRequests_EmitConnectionErrorAndNodeErrorResponses_WithoutCreatingSessions()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions { TimeProvider = time, Diagnostics = diagnostics };
        var server = new EngineIoServer(options);
        var errors = new List<EngineIoConnectionErrorEventArgs>();
        server.ConnectionError += errors.Add;
        var opened = 0;
        server.ConnectionOpened += _ => opened++;

        // Non-matching path passes through untouched with no error event or CORS.
        var passThrough = await server.ProcessHttpRequestAsync(
            PollingRequest("GET", path: "/other", queryString: "?EIO=4&transport=polling"));
        Assert.Equal(404, passThrough.StatusCode);
        Assert.Empty(passThrough.Body);
        Assert.Empty(errors);
        Assert.Empty(diagnostics.Errors);

        var unknownTransport = await server.ProcessHttpRequestAsync(
            PollingRequest("GET", queryString: "?EIO=4&transport=foo"));
        AssertErrorResponse(unknownTransport, 400, 0, "Transport unknown");

        var unknownSid = await server.ProcessHttpRequestAsync(
            PollingRequest("GET", queryString: "?EIO=4&transport=polling&sid=missing"));
        AssertErrorResponse(unknownSid, 400, 1, "Session ID unknown");

        var badMethod = await server.ProcessHttpRequestAsync(
            PollingRequest("POST", body: "", queryString: "?EIO=4&transport=polling"));
        AssertErrorResponse(badMethod, 400, 2, "Bad handshake method");

        var transportHandshakeError = await server.ProcessHttpRequestAsync(
            PollingRequest("GET", queryString: "?EIO=4&transport=websocket"));
        AssertErrorResponse(transportHandshakeError, 400, 3, "Bad request");

        var unsupportedProtocol = await server.ProcessHttpRequestAsync(
            PollingRequest("GET", queryString: "?EIO=3&transport=polling"));
        AssertErrorResponse(unsupportedProtocol, 400, 5, "Unsupported protocol version");

        // WebSocket upgrade probe rejected before the host accepts the upgrade.
        var upgradeError = await server.ProcessHttpRequestAsync(WebSocketRequest(sid: "missing"));
        Assert.Equal(400, upgradeError.StatusCode);
        Assert.Equal("text/html", upgradeError.Headers["Content-Type"]);
        Assert.Equal("close", upgradeError.Headers["Connection"]);
        Assert.Equal("Session ID unknown", Encoding.UTF8.GetString(upgradeError.Body));

        Assert.Equal(6, errors.Count);
        Assert.Equal(
            new[]
            {
                (EngineIoErrorCode.UnknownTransport, false),
                (EngineIoErrorCode.UnknownSid, false),
                (EngineIoErrorCode.BadHandshakeMethod, false),
                (EngineIoErrorCode.BadRequest, false),
                (EngineIoErrorCode.UnsupportedProtocolVersion, false),
                (EngineIoErrorCode.UnknownSid, true),
            },
            errors.Select(error => (error.Code, error.IsUpgrade)).ToArray());
        Assert.Equal(6, diagnostics.Errors.Count);
        Assert.Equal(("127.0.0.1", 0, "Transport unknown"), diagnostics.Errors[0]);
        Assert.Equal(0, opened);
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);

        // Direct WebSocket processing with an unknown sid also rejects, closes the candidate and leaves no timer.
        var rejectedWebSocket = new ServerFakeWebSocket();
        await server.ProcessWebSocketAsync(WebSocketRequest(sid: "missing"), rejectedWebSocket);

        Assert.Equal(7, errors.Count);
        Assert.True(errors[^1].IsUpgrade);
        Assert.Equal(EngineIoErrorCode.UnknownSid, errors[^1].Code);
        var rejectionClose = Assert.Single(rejectedWebSocket.CloseCalls);
        Assert.Equal(1005, rejectionClose.StatusCode);
        Assert.Null(rejectionClose.Reason);
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);

        await server.CloseAsync();
    }

    [Fact]
    public async Task HeartbeatTimeout_ViaManualClock_ClosesSessionAndDisposesTimers()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            Diagnostics = diagnostics,
            PingInterval = 25000,
            PingTimeout = 20000,
        };
        var server = new EngineIoServer(options);
        var closedEvents = new List<(string Sid, string Reason, string? Description)>();
        server.ConnectionClosed += (connection, reason, description) =>
            closedEvents.Add((connection.Sid, reason, description));

        var openResponse = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sid = ParseOpenSid(Encoding.UTF8.GetString(openResponse.Body));
        Assert.True(server.TryGetConnection(sid, out var connection));
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(24999);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(EngineIoConnectionState.Open, connection!.State);
        Assert.Equal(1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(1);
        Assert.Equal(1, server.ClientsCount);
        var pingResponse = await server.ProcessHttpRequestAsync(PollingRequest("GET", sid));
        Assert.Equal(200, pingResponse.StatusCode);
        Assert.Equal("2", Encoding.UTF8.GetString(pingResponse.Body));
        Assert.Equal(1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(19999);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(1);
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.False(server.TryGetConnection(sid, out _));
        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal("ping timeout", connection.CloseReason);
        Assert.Equal(0, time.ActiveTimerCount);
        var closedEvent = Assert.Single(closedEvents);
        Assert.Equal((sid, "ping timeout", (string?)null), closedEvent);
        Assert.Contains((sid, "ping timeout"), diagnostics.Closed);

        await server.CloseAsync();
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task AbruptTransportFailures_PollingAndWebSocket_CleanUpSessionsAndTimers()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions { TimeProvider = time, Diagnostics = diagnostics };
        var server = new EngineIoServer(options);
        var closedEvents = new List<(string Sid, string Reason, string? Description)>();
        server.ConnectionClosed += (connection, reason, description) =>
            closedEvents.Add((connection.Sid, reason, description));

        // Polling POST body read failure maps to Node "transport error" and cleans up.
        var pollingOpen = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var pollingSid = ParseOpenSid(Encoding.UTF8.GetString(pollingOpen.Body));
        Assert.True(server.TryGetConnection(pollingSid, out var pollingConnection));
        Assert.Equal(1, time.ActiveTimerCount);

        var failedPost = await server.ProcessHttpRequestAsync(
            PollingRequest("POST", pollingSid, bodyStream: new ThrowingReadStream()));
        Assert.Equal(400, failedPost.StatusCode);
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(EngineIoConnectionState.Closed, pollingConnection!.State);
        Assert.Equal("transport error", pollingConnection.CloseReason);
        Assert.Equal(0, time.ActiveTimerCount);
        var pollingClosed = Assert.Single(closedEvents, item => item.Sid == pollingSid);
        Assert.Equal("transport error", pollingClosed.Reason);

        // WebSocket receive failure maps to Node "transport error" and cleans up.
        var openedSocket = new TaskCompletionSource<EngineIoConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.ConnectionOpened += connection => openedSocket.TrySetResult(connection);
        var fake = new ServerFakeWebSocket();
        var wsTask = server.ProcessWebSocketAsync(WebSocketRequest(), fake);
        var wsConnection = await openedSocket.Task;
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        fake.Fail(new IOException("socket read failure"));
        await wsTask;

        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(EngineIoConnectionState.Closed, wsConnection.State);
        Assert.Equal("transport error", wsConnection.CloseReason);
        Assert.Equal(0, time.ActiveTimerCount);
        var wsClosed = Assert.Single(closedEvents, item => item.Sid == wsConnection.Sid);
        Assert.Equal("transport error", wsClosed.Reason);

        await server.CloseAsync();
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task MalformedPollingPayload_MapsToParseErrorAndCleansUp()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var server = new EngineIoServer(options);
        var closedEvents = new List<(string Sid, string Reason, string? Description)>();
        server.ConnectionClosed += (connection, reason, description) =>
            closedEvents.Add((connection.Sid, reason, description));

        var open = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));
        Assert.True(server.TryGetConnection(sid, out var connection));
        Assert.Equal(1, time.ActiveTimerCount);

        var malformed = await server.ProcessHttpRequestAsync(
            PollingRequest("POST", sid, body: "not-an-engineio-packet"));

        Assert.Equal(400, malformed.StatusCode);
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(EngineIoConnectionState.Closed, connection!.State);
        Assert.Equal("parse error", connection.CloseReason);
        Assert.Equal(0, time.ActiveTimerCount);
        var closed = Assert.Single(closedEvents);
        Assert.Equal("parse error", closed.Reason);

        await server.CloseAsync();
    }

    [Fact]
    public async Task UpgradeExistingPollingSession_EndToEnd_ProbesSwitchesTransportAndCleansUp()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions { TimeProvider = time, Diagnostics = diagnostics };
        var server = new EngineIoServer(options);

        var open = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));
        Assert.True(server.TryGetConnection(sid, out var connection));
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        // A pending polling GET is waiting while the candidate upgrades.
        var pendingPoll = server.ProcessHttpRequestAsync(PollingRequest("GET", sid));
        Assert.False(pendingPoll.IsCompleted);

        // Upgrade probe validates without creating a second session.
        var probe = await server.ProcessHttpRequestAsync(WebSocketRequest(sid));
        Assert.Equal(200, probe.StatusCode);
        Assert.Empty(probe.Body);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        var upgraded = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var upgrading = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection!.Upgrade += transport => upgraded.TrySetResult(transport);
        connection.Upgrading += transport => upgrading.TrySetResult(transport);

        var candidate = new ServerFakeWebSocket();
        var upgradeTask = server.ProcessWebSocketAsync(WebSocketRequest(sid), candidate);
        Assert.False(upgradeTask.IsCompleted);
        Assert.Equal(2, time.ActiveTimerCount); // heartbeat + upgrade timeout

        candidate.Enqueue(EngineIoWebSocketMessage.FromText("2probe"));
        await candidate.WaitForTextAsync(text => text == "3probe");
        Assert.Equal("websocket", await upgrading.Task);
        await WaitForActiveTimersAsync(time, 3); // heartbeat + upgrade timeout + noop interval

        time.AdvanceMilliseconds(99);
        Assert.False(pendingPoll.IsCompleted);
        time.AdvanceMilliseconds(1);
        var pollResponse = await pendingPoll;
        Assert.Equal(200, pollResponse.StatusCode);
        Assert.Equal("6", Encoding.UTF8.GetString(pollResponse.Body));

        candidate.Enqueue(EngineIoWebSocketMessage.FromText("5"));
        Assert.Equal("websocket", await upgraded.Task);
        Assert.Equal("websocket", connection.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(1, time.ActiveTimerCount);

        var afterUpgrade = new TaskCompletionSource<EngineIoPacket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.PacketReceived += (conn, packet) =>
        {
            if (ReferenceEquals(conn, connection)
                && packet.Type == EngineIoPacketType.Message
                && string.Equals(packet.Data, "after-upgrade", StringComparison.Ordinal))
            {
                afterUpgrade.TrySetResult(packet);
            }
        };
        candidate.Enqueue(EngineIoWebSocketMessage.FromText("4after-upgrade"));
        Assert.Equal("after-upgrade", (await afterUpgrade.Task).Data);

        await connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "down"));
        await candidate.WaitForTextAsync(text => text == "4down");
        Assert.Contains("4down", candidate.TextSent);

        // Old polling requests after upgrade are rejected with Node transport mismatch.
        var mismatchEvents = new List<EngineIoConnectionErrorEventArgs>();
        server.ConnectionError += mismatchEvents.Add;
        var oldPollingGet = await server.ProcessHttpRequestAsync(PollingRequest("GET", sid));
        AssertErrorResponse(oldPollingGet, 400, 3, "Bad request");
        var mismatch = Assert.Single(mismatchEvents);
        Assert.Equal(EngineIoErrorCode.BadRequest, mismatch.Code);
        Assert.Equal("TRANSPORT_MISMATCH", mismatch.Error.ContextName);
        Assert.Equal(1, server.ClientsCount);

        candidate.Enqueue(EngineIoWebSocketMessage.FromText("1"));
        await upgradeTask;

        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Contains((sid, "transport close"), diagnostics.Closed);
        await server.CloseAsync();
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task UpgradeFailures_UnknownSidInvalidCandidateAndTimeout_LeavePollingSessionConsistent()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            Diagnostics = diagnostics,
            UpgradeTimeout = 80,
        };
        var server = new EngineIoServer(options);
        var errors = new List<EngineIoConnectionErrorEventArgs>();
        server.ConnectionError += errors.Add;

        var open = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sid = ParseOpenSid(Encoding.UTF8.GetString(open.Body));
        Assert.True(server.TryGetConnection(sid, out var connection));
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        // Unknown sid candidate emits handshake error 1, closes candidate and leaves polling intact.
        var unknownCandidate = new ServerFakeWebSocket();
        await server.ProcessWebSocketAsync(WebSocketRequest(sid: "unknown"), unknownCandidate);
        var unknownError = Assert.Single(errors);
        Assert.Equal(EngineIoErrorCode.UnknownSid, unknownError.Code);
        Assert.True(unknownError.IsUpgrade);
        Assert.Equal(1005, Assert.Single(unknownCandidate.CloseCalls).StatusCode);
        Assert.Equal("polling", connection!.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        // Invalid transport on an existing sid emits error 0 (Transport unknown) and closes candidate.
        var badTransportCandidate = new ServerFakeWebSocket();
        await server.ProcessWebSocketAsync(WebSocketRequest(sid: sid, transport: "polling"), badTransportCandidate);
        Assert.Equal(2, errors.Count);
        Assert.Equal(EngineIoErrorCode.UnknownTransport, errors[1].Code);
        Assert.True(errors[1].IsUpgrade);
        Assert.Equal(1005, Assert.Single(badTransportCandidate.CloseCalls).StatusCode);
        Assert.Equal("polling", connection.TransportName);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        // Candidate probe then upgrade timeout at exactly 80ms closes candidate with 1005 and keeps polling.
        var upgrading = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        connection.Upgrading += transport => upgrading.TrySetResult(transport);
        var candidate = new ServerFakeWebSocket();
        var upgradeTask = server.ProcessWebSocketAsync(WebSocketRequest(sid), candidate);
        Assert.Equal(2, time.ActiveTimerCount);
        candidate.Enqueue(EngineIoWebSocketMessage.FromText("2probe"));
        await candidate.WaitForTextAsync(text => text == "3probe");
        Assert.Equal("websocket", await upgrading.Task);
        await WaitForActiveTimersAsync(time, 3);

        time.AdvanceMilliseconds(79);
        Assert.False(upgradeTask.IsCompleted);
        Assert.Equal("polling", connection.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Empty(candidate.CloseCalls);
        Assert.Equal(1, server.ClientsCount);

        time.AdvanceMilliseconds(1);
        await upgradeTask;
        var timeoutClose = Assert.Single(candidate.CloseCalls);
        Assert.Equal(1005, timeoutClose.StatusCode);
        Assert.Null(timeoutClose.Reason);
        Assert.Equal("polling", connection.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(1, server.ClientsCount);
        Assert.Equal(1, time.ActiveTimerCount);

        await connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "still-polling"));
        var get = await server.ProcessHttpRequestAsync(PollingRequest("GET", sid));
        Assert.Equal("4still-polling", Encoding.UTF8.GetString(get.Body));

        time.AdvanceMilliseconds(100);
        Assert.Equal(1, time.ActiveTimerCount);
        Assert.Single(candidate.CloseCalls);

        await server.ProcessHttpRequestAsync(PollingRequest("POST", sid, body: "1"));
        Assert.Equal(0, server.ClientsCount);
        Assert.Equal(0, time.ActiveTimerCount);
        await server.CloseAsync();
    }

    [Fact]
    public async Task CloseAsync_ClosesAllSessions_IsIdempotent_AndLeavesNoTimersSessionsOrConnections()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new ServerDiagnostics();
        var options = new SocketIoServerOptions { TimeProvider = time, Diagnostics = diagnostics };
        var server = new EngineIoServer(options);
        var opened = new List<string>();
        var closedEvents = new List<(string Sid, string Reason, string? Description)>();
        server.ConnectionOpened += connection => opened.Add(connection.Sid);
        server.ConnectionClosed += (connection, reason, description) =>
            closedEvents.Add((connection.Sid, reason, description));

        var openA = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sidA = ParseOpenSid(Encoding.UTF8.GetString(openA.Body));
        var openB = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sidB = ParseOpenSid(Encoding.UTF8.GetString(openB.Body));

        var openedC = new TaskCompletionSource<EngineIoConnection>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.ConnectionOpened += connection =>
        {
            if (connection.Sid != sidA && connection.Sid != sidB)
            {
                openedC.TrySetResult(connection);
            }
        };
        var fakeC = new ServerFakeWebSocket();
        var wsTaskC = server.ProcessWebSocketAsync(WebSocketRequest(), fakeC);
        var connectionC = await openedC.Task;
        var sidC = connectionC.Sid;

        Assert.True(server.TryGetConnection(sidA, out var connectionA));
        Assert.True(server.TryGetConnection(sidB, out var connectionB));
        Assert.Equal(3, server.ClientsCount);
        Assert.Equal(3, server.Connections.Count);
        Assert.Equal(3, time.ActiveTimerCount);
        Assert.Equal(3, opened.Count);

        var pendingPollA = server.ProcessHttpRequestAsync(PollingRequest("GET", sidA));
        Assert.False(pendingPollA.IsCompleted);

        var closeTask1 = server.CloseAsync();
        var closeTask2 = server.CloseAsync();
        Assert.Same(closeTask1, closeTask2);
        await Task.WhenAll(closeTask1, closeTask2);
        var pendingResponse = await pendingPollA;
        await wsTaskC;

        Assert.Equal(200, pendingResponse.StatusCode);
        Assert.Equal("1", Encoding.UTF8.GetString(pendingResponse.Body));
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Equal(EngineIoConnectionState.Closed, connectionA!.State);
        Assert.Equal(EngineIoConnectionState.Closed, connectionB!.State);
        Assert.Equal(EngineIoConnectionState.Closed, connectionC.State);
        Assert.Equal("forced close", connectionA.CloseReason);
        Assert.Equal("forced close", connectionB.CloseReason);
        Assert.Equal("forced close", connectionC.CloseReason);
        Assert.Equal(3, closedEvents.Count);
        Assert.All(closedEvents, item => Assert.Equal("forced close", item.Reason));
        Assert.Equal(
            new[] { sidA, sidB, sidC }.OrderBy(sid => sid, StringComparer.Ordinal).ToArray(),
            closedEvents.Select(item => item.Sid).OrderBy(sid => sid, StringComparer.Ordinal).ToArray());
        Assert.Equal(3, diagnostics.Closed.Count);
        Assert.All(diagnostics.Closed, item => Assert.Equal("forced close", item.Reason));
        Assert.False(fakeC.IsOpen);
        Assert.Single(fakeC.CloseCalls);

        // Idempotent repeated close keeps state and events stable.
        var closeAgain = server.CloseAsync();
        Assert.Same(closeTask1, closeAgain);
        await closeAgain;
        Assert.Equal(0, server.ClientsCount);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Equal(3, closedEvents.Count);

        // Requests after close are rejected without creating sessions or timers.
        var afterClose = await server.ProcessHttpRequestAsync(PollingRequest("GET"));
        Assert.Equal(503, afterClose.StatusCode);
        Assert.Equal(0, server.ClientsCount);
        Assert.Empty(server.Connections);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Equal(3, closedEvents.Count);
    }

    [Fact]
    public async Task TwoServers_HaveIndependentRegistriesCountsEventsAndTimers()
    {
        var time1 = new ManualTimeProvider();
        var time2 = new ManualTimeProvider();
        var diagnostics1 = new ServerDiagnostics();
        var diagnostics2 = new ServerDiagnostics();
        var server1 = new EngineIoServer(new SocketIoServerOptions { TimeProvider = time1, Diagnostics = diagnostics1 });
        var server2 = new EngineIoServer(new SocketIoServerOptions { TimeProvider = time2, Diagnostics = diagnostics2 });
        var opened1 = new List<string>();
        var opened2 = new List<string>();
        server1.ConnectionOpened += connection => opened1.Add(connection.Sid);
        server2.ConnectionOpened += connection => opened2.Add(connection.Sid);

        var open1 = await server1.ProcessHttpRequestAsync(PollingRequest("GET"));
        var open2 = await server2.ProcessHttpRequestAsync(PollingRequest("GET"));
        var sid1 = ParseOpenSid(Encoding.UTF8.GetString(open1.Body));
        var sid2 = ParseOpenSid(Encoding.UTF8.GetString(open2.Body));

        Assert.NotEqual(sid1, sid2);
        Assert.Equal(1, server1.ClientsCount);
        Assert.Equal(1, server2.ClientsCount);
        Assert.Equal(1, time1.ActiveTimerCount);
        Assert.Equal(1, time2.ActiveTimerCount);
        Assert.False(server1.TryGetConnection(sid2, out _));
        Assert.False(server2.TryGetConnection(sid1, out _));
        Assert.Equal(new[] { sid1 }, opened1.ToArray());
        Assert.Equal(new[] { sid2 }, opened2.ToArray());
        Assert.Single(diagnostics1.Opened);
        Assert.Single(diagnostics2.Opened);

        await server1.CloseAsync();

        Assert.Equal(0, server1.ClientsCount);
        Assert.Empty(server1.Connections);
        Assert.Equal(1, server2.ClientsCount);
        Assert.Equal(0, time1.ActiveTimerCount);
        Assert.Equal(1, time2.ActiveTimerCount);

        var post2 = await server2.ProcessHttpRequestAsync(PollingRequest("POST", sid2, body: "4ping"));
        Assert.Equal(200, post2.StatusCode);
        await server2.ProcessHttpRequestAsync(PollingRequest("POST", sid2, body: "1"));
        Assert.Equal(0, server2.ClientsCount);
        Assert.Equal(0, time2.ActiveTimerCount);
        await server2.CloseAsync();
    }

    private static async Task WaitForActiveTimersAsync(ManualTimeProvider time, int expected)
    {
        // Bounded synchronization for timers created by background upgrade continuations; not a timing assertion.
        var deadline = DateTime.UtcNow.AddSeconds(5);
        while (time.ActiveTimerCount != expected && DateTime.UtcNow < deadline)
        {
            await Task.Delay(2);
        }

        Assert.Equal(expected, time.ActiveTimerCount);
    }

    private static void AssertErrorResponse(
        EngineIoHttpResponse response,
        int statusCode,
        int code,
        string message)
    {
        Assert.Equal(statusCode, response.StatusCode);
        Assert.Equal("application/json", response.Headers["Content-Type"]);
        Assert.Equal(
            $"{{\"code\":{code},\"message\":\"{message}\"}}",
            Encoding.UTF8.GetString(response.Body));
    }

    private static string ParseOpenSid(string openBody)
    {
        Assert.StartsWith("0", openBody);
        using var document = JsonDocument.Parse(openBody[1..]);
        var sid = document.RootElement.GetProperty("sid").GetString();
        Assert.False(string.IsNullOrEmpty(sid));
        return sid!;
    }

    private static string[] StringArray(JsonElement element) =>
        element.EnumerateArray().Select(item => item.GetString() ?? string.Empty).ToArray();

    private static EngineIoHttpRequest PollingRequest(
        string method,
        string? sid = null,
        string? body = null,
        Stream? bodyStream = null,
        string path = "/socket.io/",
        string? queryString = null,
        IReadOnlyDictionary<string, string>? headers = null,
        string remoteAddress = "127.0.0.1")
    {
        var query = queryString
            ?? (sid is null
                ? "?EIO=4&transport=polling"
                : $"?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}");
        Stream stream;
        long? contentLength;
        if (bodyStream is not null)
        {
            stream = bodyStream;
            contentLength = null;
        }
        else if (body is not null)
        {
            var bytes = Encoding.UTF8.GetBytes(body);
            stream = new MemoryStream(bytes);
            contentLength = bytes.Length;
        }
        else
        {
            stream = Stream.Null;
            contentLength = 0;
        }

        return new EngineIoHttpRequest
        {
            Method = method,
            Path = path,
            QueryString = query,
            Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = stream,
            ContentLength = contentLength,
            RemoteAddress = remoteAddress,
        };
    }

    private static EngineIoHttpRequest WebSocketRequest(
        string? sid = null,
        string transport = "websocket",
        string path = "/socket.io/")
    {
        var query = $"?EIO=4&transport={transport}"
            + (sid is null ? string.Empty : $"&sid={Uri.EscapeDataString(sid)}");
        return new EngineIoHttpRequest
        {
            Method = "GET",
            Path = path,
            QueryString = query,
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

    private sealed class EventLog
    {
        private readonly object _gate = new();
        private readonly List<string> _items = new();

        public void Add(string item)
        {
            lock (_gate)
            {
                _items.Add(item);
            }
        }

        public string[] Snapshot()
        {
            lock (_gate)
            {
                return _items.ToArray();
            }
        }
    }

    private sealed class ServerDiagnostics : ISocketIoDiagnostics
    {
        private readonly object _gate = new();

        public List<(string Sid, string Transport)> Opened { get; } = new();

        public List<(string Sid, string? Reason)> Closed { get; } = new();

        public List<(string Sid, string PacketType)> Received { get; } = new();

        public List<(string Sid, string PacketType)> Sent { get; } = new();

        public List<(string RemoteAddress, int Code, string Message)> Errors { get; } = new();

        public void ConnectionOpened(string sid, string transport)
        {
            lock (_gate)
            {
                Opened.Add((sid, transport));
            }
        }

        public void ConnectionClosed(string sid, string? reason)
        {
            lock (_gate)
            {
                Closed.Add((sid, reason));
            }
        }

        public void PacketReceived(string sid, string packetType)
        {
            lock (_gate)
            {
                Received.Add((sid, packetType));
            }
        }

        public void PacketSent(string sid, string packetType)
        {
            lock (_gate)
            {
                Sent.Add((sid, packetType));
            }
        }

        public void ConnectionError(string remoteAddress, int code, string message)
        {
            lock (_gate)
            {
                Errors.Add((remoteAddress, code, message));
            }
        }

        public void SocketConnected(string namespaceName, string socketId) { }

        public void SocketDisconnected(string namespaceName, string socketId, string? reason) { }

        public void AckTimeout(string scope) { }
    }

    private sealed class ServerFakeWebSocket : IEngineIoWebSocket
    {
        private readonly object _gate = new();
        private readonly Queue<EngineIoWebSocketMessage> _inbound = new();
        private readonly List<(Func<string, bool> Match, TaskCompletionSource<string> Completion)> _textWaiters = new();
        private TaskCompletionSource<EngineIoWebSocketMessage?>? _pendingReceive;
        private Exception? _nextReceiveException;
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

        public void Enqueue(EngineIoWebSocketMessage message)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter = null;
            lock (_gate)
            {
                if (_pendingReceive is not null)
                {
                    waiter = _pendingReceive;
                    _pendingReceive = null;
                }
                else
                {
                    _inbound.Enqueue(message);
                }
            }

            waiter?.TrySetResult(message);
        }

        public void Fail(Exception exception)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?>? waiter = null;
            lock (_gate)
            {
                if (_pendingReceive is not null)
                {
                    waiter = _pendingReceive;
                    _pendingReceive = null;
                }
                else
                {
                    _nextReceiveException = exception;
                }
            }

            waiter?.TrySetException(exception);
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

                if (_nextReceiveException is { } exception)
                {
                    _nextReceiveException = null;
                    return Task.FromException<EngineIoWebSocketMessage?>(exception);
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

        public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
        {
            List<TaskCompletionSource<string>>? completed = null;
            lock (_gate)
            {
                TextSent.Add(text);
                for (var i = _textWaiters.Count - 1; i >= 0; i--)
                {
                    if (!_textWaiters[i].Match(text))
                    {
                        continue;
                    }

                    completed ??= new List<TaskCompletionSource<string>>();
                    completed.Add(_textWaiters[i].Completion);
                    _textWaiters.RemoveAt(i);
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

        public Task<string> WaitForTextAsync(Func<string, bool> predicate)
        {
            lock (_gate)
            {
                foreach (var text in TextSent)
                {
                    if (predicate(text))
                    {
                        return Task.FromResult(text);
                    }
                }

                var waiter = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                _textWaiters.Add((predicate, waiter));
                return waiter.Task;
            }
        }
    }

    private sealed class ThrowingReadStream : Stream
    {
        public override bool CanRead => true;

        public override bool CanSeek => false;

        public override bool CanWrite => false;

        public override long Length => throw new NotSupportedException();

        public override long Position
        {
            get => throw new NotSupportedException();
            set => throw new NotSupportedException();
        }

        public override void Flush()
        {
        }

        public override int Read(byte[] buffer, int offset, int count) => throw new IOException("read failure");

        public override ValueTask<int> ReadAsync(Memory<byte> buffer, CancellationToken cancellationToken = default) =>
            ValueTask.FromException<int>(new IOException("read failure"));

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
