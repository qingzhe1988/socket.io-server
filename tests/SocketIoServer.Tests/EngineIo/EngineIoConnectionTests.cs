using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoConnection")]
public sealed class EngineIoConnectionTests
{
    private static readonly Lazy<JsonDocument> FixtureDocument = new(LoadFixtureDocument);

    private static JsonElement EngineIoFixture =>
        FixtureDocument.Value.RootElement.GetProperty("engineIo");

    private static JsonElement SocketIoFixture =>
        FixtureDocument.Value.RootElement.GetProperty("socketIo");

    [Fact]
    public async Task OpenPacket_MatchesNodeOpenHandshakeFixture_ForAllConfiguredLimits()
    {
        var values = EngineIoFixture.GetProperty("openHandshake").GetProperty("values");
        Assert.True(values.GetArrayLength() >= 5);
        var sid = new string('a', 20);

        foreach (var entry in values.EnumerateArray())
        {
            var time = new ManualTimeProvider();
            var transport = new RecordingConnectionTransport("polling");
            var requested = entry.GetProperty("requestedMaxHttpBufferSize");
            long? maxHttpBufferSize =
                requested.ValueKind == JsonValueKind.String && requested.GetString() == "Infinity"
                    ? null
                    : requested.GetInt64();
            var pingInterval = entry.GetProperty("pingInterval").GetInt32();
            var pingTimeout = entry.GetProperty("pingTimeout").GetInt32();
            var options = new SocketIoServerOptions
            {
                PingInterval = pingInterval,
                PingTimeout = pingTimeout,
                MaxHttpBufferSize = maxHttpBufferSize,
                TimeProvider = time,
            };

            var connection = new EngineIoConnection(sid, transport, options, "127.0.0.1");
            transport.Connection = connection;
            try
            {
                Assert.Equal(EngineIoConnectionState.Opening, connection.State);
                Assert.False(connection.IsClosed);

                await connection.OpenAsync();

                Assert.Equal(EngineIoConnectionState.Open, connection.State);
                Assert.False(connection.IsClosed);
                var open = Assert.Single(transport.Sent);
                Assert.Equal(EngineIoPacketType.Open, open.Type);
                Assert.Equal(entry.GetProperty("packetType").GetString(), open.Encode()[..1]);

                using var document = JsonDocument.Parse(open.Data);
                Assert.Equal(
                    StringArray(entry.GetProperty("openPacketKeyOrder")),
                    document.RootElement.EnumerateObject().Select(property => property.Name).ToArray());
                Assert.Equal(
                    StringArray(entry.GetProperty("upgrades")),
                    StringArray(document.RootElement.GetProperty("upgrades")));
                Assert.Equal(pingInterval, document.RootElement.GetProperty("pingInterval").GetInt32());
                Assert.Equal(pingTimeout, document.RootElement.GetProperty("pingTimeout").GetInt32());

                var maxPayload = document.RootElement.GetProperty("maxPayload");
                if (entry.GetProperty("maxPayloadSerializedAsNull").GetBoolean())
                {
                    Assert.Equal(JsonValueKind.Null, maxPayload.ValueKind);
                }
                else
                {
                    Assert.Equal(entry.GetProperty("maxPayloadJsonValue").GetInt64(), maxPayload.GetInt64());
                }

                var maxPayloadRawToken = entry.GetProperty("maxPayloadRawToken").GetString();
                var expected =
                    $"0{{\"sid\":\"{sid}\",\"upgrades\":[\"websocket\"],\"pingInterval\":{pingInterval},\"pingTimeout\":{pingTimeout},\"maxPayload\":{maxPayloadRawToken}}}";
                Assert.Equal(expected, open.Encode());
                Assert.Equal(entry.GetProperty("contentLength").GetInt32(), Encoding.UTF8.GetByteCount(open.Encode()));
            }
            finally
            {
                await connection.DisposeAsync();
            }
        }
    }

    [Fact]
    public async Task OpenPacket_MatchesNodeHeartbeatFixture()
    {
        var fixture = EngineIoFixture.GetProperty("heartbeat").GetProperty("openPacketData");
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        const string sid = "sid-heartbeat";
        var connection = new EngineIoConnection(sid, transport, options, "127.0.0.1");
        transport.Connection = connection;

        await connection.OpenAsync();

        var open = Assert.Single(transport.Sent);
        Assert.Equal(EngineIoPacketType.Open, open.Type);
        using var document = JsonDocument.Parse(open.Data);
        Assert.Equal(
            StringArray(fixture.GetProperty("keyOrder")),
            document.RootElement.EnumerateObject().Select(property => property.Name).ToArray());
        Assert.Equal(sid, fixture.GetProperty("receivedSid").GetString());
        Assert.Equal(sid, document.RootElement.GetProperty("sid").GetString());
        Assert.Equal(
            StringArray(fixture.GetProperty("upgrades")),
            StringArray(document.RootElement.GetProperty("upgrades")));
        Assert.Equal(fixture.GetProperty("pingInterval").GetInt32(), document.RootElement.GetProperty("pingInterval").GetInt32());
        Assert.Equal(fixture.GetProperty("pingTimeout").GetInt32(), document.RootElement.GetProperty("pingTimeout").GetInt32());
        Assert.Equal(fixture.GetProperty("maxPayload").GetInt64(), document.RootElement.GetProperty("maxPayload").GetInt64());
        Assert.Equal(
            "0{\"sid\":\"sid-heartbeat\",\"upgrades\":[\"websocket\"],\"pingInterval\":25000,\"pingTimeout\":20000,\"maxPayload\":1000000}",
            open.Encode());

        await connection.DisposeAsync();
    }

    [Theory]
    [InlineData(25000, 20000)]
    [InlineData(30000, 60000)]
    [InlineData(25000, 6000)]
    public async Task Heartbeat_FirstPingAndTimeout_BoundaryPlusMinusOneMs(int pingInterval, int pingTimeout)
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions
        {
            PingInterval = pingInterval,
            PingTimeout = pingTimeout,
            TimeProvider = time,
        };
        var connection = new EngineIoConnection("sid-bounds", transport, options);
        transport.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(new[] { EngineIoPacketType.Open }, transport.SentTypes);
        Assert.Equal(1, time.ActiveTimerCount);

        time.AdvanceMilliseconds(pingInterval - 1);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(new[] { EngineIoPacketType.Open }, transport.SentTypes);
        Assert.Empty(closeEvents);

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
        Assert.Equal(1, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));
        Assert.Equal(1, time.ActiveTimerCount);
        Assert.Empty(closeEvents);

        time.AdvanceMilliseconds(pingTimeout - 1);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Empty(closeEvents);
        Assert.Equal(1, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.True(connection.IsClosed);
        var close = Assert.Single(closeEvents);
        Assert.Equal("ping timeout", close.Reason);
        Assert.Null(close.Description);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
        Assert.Equal(1, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(0, time.ActiveTimerCount);

        time.AdvanceMilliseconds(pingTimeout * 3L);
        Assert.Single(closeEvents);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
    }

    [Fact]
    public async Task Heartbeat_AnyPacketRefreshOncePerPingCycle_MatchesNodeFixture()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions
        {
            PingInterval = 25000,
            PingTimeout = 20000,
            TimeProvider = time,
        };
        var connection = new EngineIoConnection("sid-refresh", transport, options);
        transport.Connection = connection;
        var packetEvents = new List<(EngineIoPacketType Type, string Data)>();
        connection.Packet += packet => packetEvents.Add((packet.Type, packet.Data));
        var heartbeatEvents = 0;
        connection.Heartbeat += () => heartbeatEvents++;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        time.AdvanceMilliseconds(25000);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);

        time.AdvanceMilliseconds(5000);
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "refresh-1"));
        Assert.True(connection.HasRefreshedPingTimeout);
        var dueAfterFirstRefresh = time.NextDue;
        Assert.NotNull(dueAfterFirstRefresh);
        Assert.Equal(50000, (dueAfterFirstRefresh.Value - time.Start).TotalMilliseconds);

        time.AdvanceMilliseconds(15000);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "refresh-2"));
        Assert.Equal(dueAfterFirstRefresh, time.NextDue);

        time.AdvanceMilliseconds(4999);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Empty(closeEvents);

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        var close = Assert.Single(closeEvents);
        Assert.Equal("ping timeout", close.Reason);
        Assert.Null(close.Description);
        Assert.Equal(0, heartbeatEvents);
        Assert.Equal(
            new[]
            {
                (EngineIoPacketType.Message, "refresh-1"),
                (EngineIoPacketType.Message, "refresh-2"),
            },
            packetEvents);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
    }

    [Fact]
    public async Task Heartbeat_PongClearsTimeoutAndSchedulesNextPing_MatchesNodePongCycle()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions
        {
            PingInterval = 25000,
            PingTimeout = 20000,
            TimeProvider = time,
        };
        var connection = new EngineIoConnection("sid-pong", transport, options);
        transport.Connection = connection;
        var heartbeatEvents = 0;
        connection.Heartbeat += () => heartbeatEvents++;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        time.AdvanceMilliseconds(25000);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
        Assert.Equal(1, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));

        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Pong, string.Empty));
        Assert.Equal(1, heartbeatEvents);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Empty(closeEvents);
        Assert.Equal(1, time.ActiveTimerCount);
        Assert.Equal(50000, (time.NextDue!.Value - time.Start).TotalMilliseconds);

        time.AdvanceMilliseconds(24999);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(1, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(2, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));
        Assert.Empty(closeEvents);
        Assert.Equal(
            new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping, EngineIoPacketType.Ping },
            transport.SentTypes);
    }

    [Fact]
    public async Task Heartbeat_PongRefreshesNextPingFromPongTimestamp()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions
        {
            PingInterval = 25000,
            PingTimeout = 20000,
            TimeProvider = time,
        };
        var connection = new EngineIoConnection("sid-pong-delayed", transport, options);
        transport.Connection = connection;

        await connection.OpenAsync();
        time.AdvanceMilliseconds(25000);
        time.AdvanceMilliseconds(10000);
        Assert.Equal(35000, time.NowOffsetMs);

        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Pong, string.Empty));
        Assert.Equal(60000, (time.NextDue!.Value - time.Start).TotalMilliseconds);

        time.AdvanceMilliseconds(24999);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(1, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));

        time.AdvanceMilliseconds(1);
        Assert.Equal(EngineIoConnectionState.Open, connection.State);
        Assert.Equal(2, transport.Sent.Count(packet => packet.Type == EngineIoPacketType.Ping));
    }

    [Fact]
    public async Task ClientPing_InProtocolV4_ClosesWithTransportErrorInvalidHeartbeatDirection()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-invalid-ping", transport, options);
        transport.Connection = connection;
        var observedPackets = new List<EngineIoPacketType>();
        connection.Packet += packet => observedPackets.Add(packet.Type);
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "x"));

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        var close = Assert.Single(closeEvents);
        Assert.Equal("transport error", close.Reason);
        Assert.Equal("invalid heartbeat direction", close.Description);
        Assert.Equal(new[] { EngineIoPacketType.Open }, transport.SentTypes);
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(new[] { EngineIoPacketType.Ping }, observedPackets);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task ServerClose_OrdersCloseFrameThenTransportCloseAndMakesPostCloseSendsNoOps()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-close", transport, options);
        transport.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        Assert.Equal(new[] { EngineIoConnectionState.Open }, transport.SendStates);

        await connection.CloseAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Close }, transport.SentTypes);
        Assert.Equal(EngineIoPacketType.Close, transport.Sent[1].Type);
        Assert.Equal(string.Empty, transport.Sent[1].Data);
        Assert.Equal(
            new[] { EngineIoConnectionState.Open, EngineIoConnectionState.Closing },
            transport.SendStates);
        Assert.Equal(new[] { EngineIoConnectionState.Closing }, transport.CloseStates);
        Assert.Equal(
            new[] { "send:Open@Open", "send:Close@Closing", "close@Closing" },
            transport.Events);
        var close = Assert.Single(closeEvents);
        Assert.Equal("forced close", close.Reason);
        Assert.Null(close.Description);
        Assert.Equal("forced close", connection.CloseReason);
        Assert.Null(connection.CloseDescription);
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(0, time.ActiveTimerCount);

        var sentCount = transport.Sent.Count;
        await connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "after-close"));
        Assert.Equal(sentCount, transport.Sent.Count);

        var observed = new List<EngineIoPacketType>();
        connection.Packet += packet => observed.Add(packet.Type);
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "inbound-after-close"));
        Assert.Empty(observed);

        await connection.CloseAsync();
        Assert.Equal(1, transport.CloseCount);
        Assert.Single(closeEvents);
        Assert.Equal(sentCount, transport.Sent.Count);

        time.AdvanceMilliseconds(120000);
        Assert.Equal(sentCount, transport.Sent.Count);
        Assert.Single(closeEvents);

        await connection.DisposeAsync();
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Close }, transport.SentTypes);
    }

    [Fact]
    public async Task DisposeWhileOpen_SendsCloseFrameOnceAndStopsTimers()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-dispose", transport, options);
        transport.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        time.AdvanceMilliseconds(25000);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
        Assert.Equal(1, time.ActiveTimerCount);

        await connection.DisposeAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal(
            new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping, EngineIoPacketType.Close },
            transport.SentTypes);
        Assert.Equal(EngineIoConnectionState.Closing, transport.SendStates[^1]);
        Assert.Equal(new[] { EngineIoConnectionState.Closing }, transport.CloseStates);
        Assert.Equal(1, transport.CloseCount);
        var close = Assert.Single(closeEvents);
        Assert.Equal("forced close", close.Reason);
        Assert.Equal(0, time.ActiveTimerCount);

        time.AdvanceMilliseconds(100000);
        await connection.DisposeAsync();
        Assert.Equal(1, transport.CloseCount);
        Assert.Single(closeEvents);
        Assert.Equal(
            new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping, EngineIoPacketType.Close },
            transport.SentTypes);
    }

    [Fact]
    public async Task ServerClose_OverWebSocket_SendsCloseFrameBeforeClosingWebSocket()
    {
        var time = new ManualTimeProvider();
        var webSocket = new FakeEngineIoWebSocket();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-ws-close", webSocket, options);
        webSocket.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        await connection.CloseAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        Assert.Equal(2, webSocket.TextSent.Count);
        Assert.Equal("1", webSocket.TextSent[1]);
        Assert.Equal(
            new[] { EngineIoConnectionState.Open, EngineIoConnectionState.Closing },
            webSocket.SendStates);
        var webSocketClose = Assert.Single(webSocket.CloseCalls);
        Assert.Equal(1000, webSocketClose.StatusCode);
        Assert.Equal("Closing", webSocketClose.Reason);
        Assert.Equal(new[] { EngineIoConnectionState.Closing }, webSocket.CloseStates);
        var close = Assert.Single(closeEvents);
        Assert.Equal("forced close", close.Reason);
        Assert.Null(close.Description);
    }

    [Fact]
    public async Task RemoteCloseMessage_MapsToTransportCloseReason_AndWebSocketHasNoAvailableUpgrades()
    {
        var time = new ManualTimeProvider();
        var webSocket = new FakeEngineIoWebSocket();
        webSocket.Enqueue(EngineIoWebSocketMessage.Close(1001, "peer gone"));
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-remote", webSocket, options, "10.1.2.3");
        webSocket.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();

        Assert.Equal("websocket", connection.TransportName);
        Assert.Equal("10.1.2.3", connection.RemoteAddress);
        var openText = Assert.Single(webSocket.TextSent);
        var open = EngineIoPacket.Decode(openText);
        Assert.Equal(EngineIoPacketType.Open, open.Type);
        using (var document = JsonDocument.Parse(open.Data))
        {
            Assert.Equal(0, document.RootElement.GetProperty("upgrades").GetArrayLength());
        }

        await connection.ReceiveLoopAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        var close = Assert.Single(closeEvents);
        Assert.Equal("transport close", close.Reason);
        Assert.Null(close.Description);
        Assert.Empty(webSocket.CloseCalls);
        Assert.Single(webSocket.TextSent);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task MalformedWebSocketFrame_MapsToParseErrorAndClosesTransport()
    {
        var time = new ManualTimeProvider();
        var webSocket = new FakeEngineIoWebSocket();
        webSocket.Enqueue(EngineIoWebSocketMessage.FromText("X"));
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-parse-error", webSocket, options);
        webSocket.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        await connection.ReceiveLoopAsync();

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        var close = Assert.Single(closeEvents);
        Assert.Equal("parse error", close.Reason);
        Assert.Null(close.Description);
        var webSocketClose = Assert.Single(webSocket.CloseCalls);
        Assert.Equal(1000, webSocketClose.StatusCode);
        Assert.Single(webSocket.TextSent);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task HandleTransportErrorAsync_MapsToTransportErrorReasonAndClosesTransport()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-transport-error", transport, options);
        transport.Connection = connection;
        var closeEvents = new List<(string Reason, string? Description)>();
        connection.Closed += (reason, description) => closeEvents.Add((reason, description));

        await connection.OpenAsync();
        await connection.HandleTransportErrorAsync("poll connection closed prematurely");

        Assert.Equal(EngineIoConnectionState.Closed, connection.State);
        var close = Assert.Single(closeEvents);
        Assert.Equal("transport error", close.Reason);
        Assert.Equal("poll connection closed prematurely", close.Description);
        Assert.Equal(new[] { EngineIoPacketType.Open }, transport.SentTypes);
        Assert.Equal(1, transport.CloseCount);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Connection_ExposesLastActiveRemoteAddressAndConnPacketSemantics()
    {
        var time = new ManualTimeProvider();
        var transport = new RecordingConnectionTransport("polling");
        var options = new SocketIoServerOptions { TimeProvider = time };
        var connection = new EngineIoConnection("sid-events", transport, options, "192.0.2.10");
        transport.Connection = connection;

        Assert.Equal(time.Start, connection.LastActive);
        Assert.Equal("192.0.2.10", connection.RemoteAddress);
        ISocketIoConnection socketIoConnection = connection;
        Assert.Equal("192.0.2.10", socketIoConnection.RemoteAddress);

        var observed = new List<(EngineIoPacketType Type, string Data)>();
        connection.Packet += packet => observed.Add((packet.Type, packet.Data));
        var messagePayloads = new List<string>();
        connection.OnMessageReceived += packet =>
        {
            messagePayloads.Add(packet.Data);
            return Task.CompletedTask;
        };
        var heartbeatEvents = 0;
        connection.Heartbeat += () => heartbeatEvents++;

        await connection.OpenAsync();
        time.AdvanceMilliseconds(7000);
        Assert.Equal(time.Start, connection.LastActive);

        var fixtureMessage = SocketIoFixture
            .GetProperty("connPacket")
            .GetProperty("firstMessagePacket")
            .GetProperty("data")
            .GetString()!;
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, fixtureMessage));
        Assert.Equal(time.Now.UtcDateTime, connection.LastActive);
        Assert.Equal(new[] { fixtureMessage }, messagePayloads);

        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Pong, string.Empty));
        Assert.Equal(new[] { fixtureMessage }, messagePayloads);
        Assert.Equal(1, heartbeatEvents);
        Assert.Equal(2, observed.Count);
        Assert.Equal((EngineIoPacketType.Message, fixtureMessage), observed[0]);
        Assert.Equal(EngineIoPacketType.Pong, observed[1].Type);
        Assert.Equal(string.Empty, observed[1].Data);

        time.AdvanceMilliseconds(25000);
        Assert.Equal(new[] { EngineIoPacketType.Open, EngineIoPacketType.Ping }, transport.SentTypes);
        Assert.Equal(2, observed.Count);
        Assert.DoesNotContain(observed, entry => entry.Type == EngineIoPacketType.Ping);
        Assert.False(connection.IsClosed);
    }

    private static string[] StringArray(JsonElement array) =>
        array.EnumerateArray().Select(item => item.GetString()!).ToArray();

    private static JsonDocument LoadFixtureDocument()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            var candidate = Path.Combine(
                directory.FullName,
                "tests",
                "interop",
                "fixtures",
                "node-behavior.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }

            directory = directory.Parent;
        }

        throw new FileNotFoundException(
            "Could not locate tests/interop/fixtures/node-behavior.json above " + AppContext.BaseDirectory);
    }
}
