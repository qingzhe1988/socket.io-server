using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoUpgrade")]
public sealed class EngineIoUpgradeTests
{
    private static JsonElement EngineIoFixture => HandshakeTestFixture.EngineIo;

    [Fact]
    public async Task HandshakeUpgradesList_MatchesNodeFixture_ForTransportsAndAllowUpgrades()
    {
        var fixture = EngineIoFixture.GetProperty("upgrade");
        var expected = StringArray(fixture.GetProperty("probeAndUpgrade").GetProperty("initialUpgrades"));
        var expectedDisabled = StringArray(fixture.GetProperty("allowUpgradesFalse").GetProperty("initialUpgrades"));

        Assert.Equal(new[] { "websocket" }, expected);
        Assert.Empty(expectedDisabled);

        var defaultOptions = new SocketIoServerOptions { TimeProvider = new ManualTimeProvider() };
        Assert.Equal(expected, await ReadOpenUpgradesAsync("polling", defaultOptions));
        Assert.Equal(expected, EngineIoUpgradePolicy.GetAvailableUpgrades(defaultOptions, "polling"));
        Assert.Empty(EngineIoUpgradePolicy.GetAvailableUpgrades(defaultOptions, "websocket"));

        var disabledOptions = new SocketIoServerOptions
        {
            TimeProvider = new ManualTimeProvider(),
            AllowUpgrades = false,
        };
        Assert.Equal(expectedDisabled, await ReadOpenUpgradesAsync("polling", disabledOptions));
        Assert.Empty(EngineIoUpgradePolicy.GetAvailableUpgrades(disabledOptions, "polling"));

        var pollingOnlyOptions = new SocketIoServerOptions
        {
            TimeProvider = new ManualTimeProvider(),
            Transports = new[] { "polling" },
        };
        Assert.Empty(await ReadOpenUpgradesAsync("polling", pollingOnlyOptions));
        Assert.Empty(EngineIoUpgradePolicy.GetAvailableUpgrades(pollingOnlyOptions, "polling"));

        var websocketOnlyOptions = new SocketIoServerOptions
        {
            TimeProvider = new ManualTimeProvider(),
            Transports = new[] { "websocket" },
        };
        Assert.Empty(await ReadOpenUpgradesAsync("websocket", websocketOnlyOptions));
        Assert.Empty(EngineIoUpgradePolicy.GetAvailableUpgrades(websocketOnlyOptions, "polling"));

        var reversedOrderOptions = new SocketIoServerOptions
        {
            TimeProvider = new ManualTimeProvider(),
            Transports = new[] { "websocket", "polling" },
        };
        Assert.Equal(expected, await ReadOpenUpgradesAsync("polling", reversedOrderOptions));
    }

    [Fact]
    public async Task ProbeAndUpgrade_MatchesNodeFixture_WithNoopCadenceBufferedFlushAndForwarding()
    {
        var fixture = EngineIoFixture.GetProperty("upgrade").GetProperty("probeAndUpgrade");
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 1000);
        var (fake, candidate) = session.CreateCandidate();
        var events = session.Events;

        var pollTask = session.Polling.HandleRequestAsync(session.CreateGet());
        Assert.True(session.Polling.IsWritable);
        Assert.False(pollTask.IsCompleted);

        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        Assert.Equal(EngineIoUpgradeStatus.Upgrading, session.Machine.Status);
        Assert.True(session.Machine.IsUpgrading);
        Assert.Equal("polling", session.Connection.TransportName);

        Assert.Equal("2probe", new EngineIoPacket(EngineIoPacketType.Ping, "probe").Encode());
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));

        Assert.Equal(fixture.GetProperty("probeReply").GetString(), Assert.Single(fake.TextSent));
        Assert.Equal("upgrading:websocket", Assert.Single(events));
        Assert.Equal(fixture.GetProperty("upgradingEventTransport").GetString(), events[0]["upgrading:".Length..]);

        // Noop cadence is driven exclusively by the injected fake clock (100ms interval).
        session.Time.AdvanceMilliseconds(99);
        Assert.False(pollTask.IsCompleted);
        Assert.True(session.Polling.IsWritable);

        session.Time.AdvanceMilliseconds(1);
        var pollResponse = await pollTask;
        Assert.NotNull(pollResponse);
        Assert.Equal(fixture.GetProperty("pendingPollStatus").GetInt32(), pollResponse!.StatusCode);
        var pollBody = Encoding.UTF8.GetString(pollResponse.Body);
        Assert.Equal(fixture.GetProperty("pendingPollBody").GetString(), pollBody);
        Assert.Contains("6", pollBody.Split('\u001e'));

        // The interval is periodic: another pending GET gets the next noop tick.
        var secondPoll = session.Polling.HandleRequestAsync(session.CreateGet());
        Assert.True(session.Polling.IsWritable);
        session.Time.AdvanceMilliseconds(100);
        var secondResponse = await secondPoll;
        Assert.NotNull(secondResponse);
        Assert.Equal("6", Encoding.UTF8.GetString(secondResponse!.Body));

        // Packets queued on the polling transport without a pending GET must be flushed to the new transport.
        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "before-1"));
        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "before-2"));

        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));

        Assert.Equal(EngineIoUpgradeStatus.Upgraded, session.Machine.Status);
        Assert.True(session.Machine.HasUpgraded);
        Assert.Equal(fixture.GetProperty("transportAfterUpgrade").GetString(), session.Connection.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, session.Connection.State);
        Assert.Equal(fixture.GetProperty("upgradeEventTransport").GetString(), events[1]["upgrade:".Length..]);
        Assert.Equal(new[] { "3probe", "4before-1", "4before-2" }, fake.TextSent);
        Assert.True(session.Polling.IsClosed);
        Assert.Equal(400, (await session.Polling.HandleRequestAsync(session.CreateGet()))!.StatusCode);
        Assert.Equal(400, (await session.Polling.HandleRequestAsync(session.CreatePost("4late")))!.StatusCode);

        // Post-upgrade message forwarding in both directions uses the WebSocket transport only.
        EngineIoPacket? received = null;
        session.Connection.OnMessageReceived += packet =>
        {
            received = packet;
            return Task.CompletedTask;
        };
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "hello"));
        Assert.Equal(new EngineIoPacket(EngineIoPacketType.Message, "hello"), received);

        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "world"));
        Assert.Equal("4world", fake.TextSent[^1]);

        // Upgrade timers are disposed: only the single heartbeat interval timer remains.
        Assert.Equal(1, session.Time.ActiveTimerCount);
        var nextDue = session.Time.NextDue;
        Assert.NotNull(nextDue);
        Assert.True(nextDue!.Value - session.Time.Now > TimeSpan.FromSeconds(1));
        session.Time.AdvanceMilliseconds(100);
        Assert.Equal(3, fake.TextSent.Count(text => text.StartsWith('4')));
        Assert.Equal(1, session.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task UpgradeTimeout_Boundary_ClosesCandidateAndKeepsPollingSessionOpen()
    {
        var fixture = EngineIoFixture.GetProperty("upgrade").GetProperty("upgradeTimeout");
        var timeoutMs = fixture.GetProperty("upgradeTimeoutMs").GetInt32();
        Assert.Equal(80, timeoutMs);

        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: timeoutMs);
        var (fake, candidate) = session.CreateCandidate();

        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
        Assert.Equal(fixture.GetProperty("probeReply").GetString(), Assert.Single(fake.TextSent));

        session.Time.AdvanceMilliseconds(timeoutMs - 1);
        Assert.Equal(EngineIoUpgradeStatus.Upgrading, session.Machine.Status);
        Assert.Equal(EngineIoConnectionState.Open, session.Connection.State);
        Assert.Equal("polling", session.Connection.TransportName);
        Assert.Empty(fake.CloseCalls);
        Assert.False(session.Polling.IsClosed);
        Assert.DoesNotContain("upgrade:websocket", session.Events);

        session.Time.AdvanceMilliseconds(1);

        Assert.Equal(EngineIoUpgradeStatus.Failed, session.Machine.Status);
        Assert.False(session.Machine.HasUpgraded);
        Assert.Equal(fixture.GetProperty("connectionStillOpen").GetBoolean(), session.Connection.State == EngineIoConnectionState.Open);
        Assert.Equal(fixture.GetProperty("transportAfterTimeout").GetString(), session.Connection.TransportName);
        Assert.DoesNotContain("upgrade:websocket", session.Events);
        var closeCall = Assert.Single(fake.CloseCalls);
        Assert.Equal(fixture.GetProperty("websocketCloseCode").GetInt32(), closeCall.StatusCode);
        Assert.Null(closeCall.Reason);
        Assert.False(session.Polling.IsClosed);

        // Old polling remains fully functional.
        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "still-polling"));
        var get = await session.Polling.HandleRequestAsync(session.CreateGet());
        Assert.NotNull(get);
        Assert.Equal(200, get!.StatusCode);
        Assert.Equal("4still-polling", Encoding.UTF8.GetString(get.Body));

        // Only the heartbeat timer remains (no upgrade timeout/noop timer leak).
        Assert.Equal(1, session.Time.ActiveTimerCount);
        session.Time.AdvanceMilliseconds(100);
        Assert.Equal(1, session.Time.ActiveTimerCount);
        Assert.Single(fake.CloseCalls);

        // A failed upgrade releases the upgrading flag: a new candidate can still upgrade the session.
        var (retryFake, retryCandidate) = session.CreateCandidate();
        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", retryCandidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
        Assert.Equal("3probe", Assert.Single(retryFake.TextSent));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));
        Assert.Equal(EngineIoUpgradeStatus.Upgraded, session.Machine.Status);
        Assert.True(session.Machine.HasUpgraded);
        Assert.Equal("websocket", session.Connection.TransportName);
        Assert.True(session.Polling.IsClosed);
    }

    [Fact]
    public async Task InvalidProbePacket_FailsUpgradeAndKeepsPolling()
    {
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 500);
        var (fake, candidate) = session.CreateCandidate();

        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
        Assert.Equal("3probe", Assert.Single(fake.TextSent));
        Assert.Equal(3, session.Time.ActiveTimerCount); // heartbeat + timeout + noop

        // Anything other than probe/upgrade on the candidate closes it and aborts the upgrade.
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "early"));

        Assert.Equal(EngineIoUpgradeStatus.Failed, session.Machine.Status);
        Assert.False(session.Machine.HasUpgraded);
        var closeCall = Assert.Single(fake.CloseCalls);
        Assert.Equal(1005, closeCall.StatusCode);
        Assert.Null(closeCall.Reason);
        Assert.Equal("polling", session.Connection.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, session.Connection.State);
        Assert.False(session.Polling.IsClosed);
        Assert.DoesNotContain("upgrade:websocket", session.Events);
        Assert.Equal(1, session.Time.ActiveTimerCount);

        // Late upgrade packet after failure is ignored.
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));
        Assert.Equal("polling", session.Connection.TransportName);
        Assert.Equal(EngineIoUpgradeStatus.Failed, session.Machine.Status);
        Assert.Single(fake.CloseCalls);

        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "after-failure"));
        var get = await session.Polling.HandleRequestAsync(session.CreateGet());
        Assert.Equal("4after-failure", Encoding.UTF8.GetString(get!.Body));
    }

    [Fact]
    public async Task CandidateTransportErrorAndRemoteClose_CleanUpWithoutTouchingPolling()
    {
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 500);

        var (fake, candidate) = session.CreateCandidate();
        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
        Assert.Equal(3, session.Time.ActiveTimerCount);

        await session.Machine.HandleCandidateTransportErrorAsync();

        Assert.Equal(EngineIoUpgradeStatus.Failed, session.Machine.Status);
        var closeCall = Assert.Single(fake.CloseCalls);
        Assert.Equal(1005, closeCall.StatusCode);
        Assert.Null(closeCall.Reason);
        Assert.Equal("polling", session.Connection.TransportName);
        Assert.False(session.Polling.IsClosed);
        Assert.Equal(1, session.Time.ActiveTimerCount);

        // Retry and let the candidate receive loop observe a remote close before upgrade completion.
        var (loopFake, loopCandidate) = session.CreateCandidate();
        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", loopCandidate));
        var loopTask = session.Machine.RunCandidateReceiveLoopAsync();
        loopFake.Enqueue(EngineIoWebSocketMessage.Close(1000, "bye"));
        await loopTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Equal(EngineIoUpgradeStatus.Failed, session.Machine.Status);
        Assert.Single(loopFake.CloseCalls);
        Assert.Equal("polling", session.Connection.TransportName);
        Assert.Equal(EngineIoConnectionState.Open, session.Connection.State);
        Assert.False(session.Polling.IsClosed);
        Assert.Equal(1, session.Time.ActiveTimerCount);

        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "still-open"));
        var get = await session.Polling.HandleRequestAsync(session.CreateGet());
        Assert.Equal("4still-open", Encoding.UTF8.GetString(get!.Body));
    }

    [Fact]
    public async Task CandidateSidAndTransportValidation_RejectsInvalidCandidates()
    {
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 500);

        var (wrongSidFake, wrongSidCandidate) = session.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.UnknownSid,
            await session.Machine.BeginUpgradeAsync("unknown-sid", "websocket", wrongSidCandidate));
        AssertClosedNoStatus(wrongSidFake, 1005);

        var (emptySidFake, emptySidCandidate) = session.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.UnknownSid,
            await session.Machine.BeginUpgradeAsync(string.Empty, "websocket", emptySidCandidate));
        AssertClosedNoStatus(emptySidFake, 1005);

        var (badTransportFake, badTransportCandidate) = session.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.InvalidTransport,
            await session.Machine.BeginUpgradeAsync(session.Sid, "polling", badTransportCandidate));
        AssertClosedNoStatus(badTransportFake, 1005);

        var (requestFake, requestCandidate) = session.CreateCandidate();
        var badRequest = CreateRequest(
            "GET",
            $"?EIO=4&transport=websocket&sid=missing-{session.Sid}");
        Assert.Equal(
            EngineIoUpgradeRejection.UnknownSid,
            await session.Machine.BeginUpgradeAsync(badRequest, requestCandidate));
        AssertClosedNoStatus(requestFake, 1005);

        Assert.Equal(EngineIoUpgradeStatus.Idle, session.Machine.Status);
        Assert.False(session.Machine.HasUpgraded);
        Assert.False(session.Polling.IsClosed);
        Assert.Equal("polling", session.Connection.TransportName);
        Assert.Equal(1, session.Time.ActiveTimerCount);
        Assert.Empty(session.Events);

        var unknownSidError = EngineIoUpgradePolicy.ToHandshakeError(EngineIoUpgradeRejection.UnknownSid, sid: "missing");
        Assert.NotNull(unknownSidError);
        Assert.Equal(EngineIoErrorCode.UnknownSid, unknownSidError!.Code);
        Assert.Equal("missing", unknownSidError.Context["sid"]);

        var transportError = EngineIoUpgradePolicy.ToHandshakeError(EngineIoUpgradeRejection.InvalidTransport, transport: "polling");
        Assert.NotNull(transportError);
        Assert.Equal(EngineIoErrorCode.UnknownTransport, transportError!.Code);
        Assert.Equal("polling", transportError.Context["transport"]);

        Assert.Null(EngineIoUpgradePolicy.ToHandshakeError(EngineIoUpgradeRejection.AlreadyUpgrading));
        Assert.Null(EngineIoUpgradePolicy.ToHandshakeError(EngineIoUpgradeRejection.AlreadyUpgraded));

        await using var disabled = await UpgradeSession.CreateAsync(upgradeTimeout: 500, allowUpgrades: false);
        var (disabledFake, disabledCandidate) = disabled.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.UpgradeNotAllowed,
            await disabled.Machine.BeginUpgradeAsync(disabled.Sid, "websocket", disabledCandidate));
        AssertClosedNoStatus(disabledFake, 1005);
        Assert.False(disabled.Polling.IsClosed);
        Assert.Equal("polling", disabled.Connection.TransportName);
        Assert.Equal(1, disabled.Time.ActiveTimerCount);

        await using var pollingOnly = await UpgradeSession.CreateAsync(
            upgradeTimeout: 500,
            transports: new[] { "polling" });
        var (pollingOnlyFake, pollingOnlyCandidate) = pollingOnly.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.InvalidTransport,
            await pollingOnly.Machine.BeginUpgradeAsync(pollingOnly.Sid, "websocket", pollingOnlyCandidate));
        AssertClosedNoStatus(pollingOnlyFake, 1005);
        Assert.False(pollingOnly.Polling.IsClosed);
    }

    [Fact]
    public async Task DuplicateUpgradeAttempts_RejectedWhileUpgradingAndAfterUpgraded()
    {
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 500);

        var (firstFake, firstCandidate) = session.CreateCandidate();
        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", firstCandidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));

        var (secondFake, secondCandidate) = session.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.AlreadyUpgrading,
            await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", secondCandidate));
        AssertClosedNoStatus(secondFake, 1005);
        Assert.Empty(firstFake.CloseCalls);
        Assert.Equal(EngineIoUpgradeStatus.Upgrading, session.Machine.Status);
        Assert.Equal("polling", session.Connection.TransportName);

        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));
        Assert.Equal(EngineIoUpgradeStatus.Upgraded, session.Machine.Status);
        Assert.True(session.Machine.HasUpgraded);
        Assert.Equal("websocket", session.Connection.TransportName);
        Assert.True(session.Polling.IsClosed);

        var (thirdFake, thirdCandidate) = session.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.AlreadyUpgraded,
            await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", thirdCandidate));
        AssertClosedNoStatus(thirdFake, 1005);
        Assert.Empty(firstFake.CloseCalls);
        Assert.Equal("websocket", session.Connection.TransportName);

        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "still-ws"));
        Assert.Contains("4still-ws", firstFake.TextSent);
        Assert.DoesNotContain("4still-ws", thirdFake.TextSent);

        await session.Connection.CloseAsync();
        Assert.Equal(EngineIoUpgradeStatus.Closed, session.Machine.Status);

        var (closedFake, closedCandidate) = session.CreateCandidate();
        Assert.Equal(
            EngineIoUpgradeRejection.SessionClosed,
            await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", closedCandidate));
        AssertClosedNoStatus(closedFake, 1005);
        Assert.Equal(0, session.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task OldPollingPendingGetOnUpgrade_ReceivesClosePacket_AndSubsequentRequests400()
    {
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 200);
        var (fake, candidate) = session.CreateCandidate();

        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));

        var pendingPoll = session.Polling.HandleRequestAsync(session.CreateGet());
        Assert.True(session.Polling.IsWritable);
        Assert.False(pendingPoll.IsCompleted);

        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));

        Assert.Equal("websocket", session.Connection.TransportName);
        var pollResponse = await pendingPoll;
        Assert.NotNull(pollResponse);
        Assert.Equal(200, pollResponse!.StatusCode);
        Assert.Equal("1", Encoding.UTF8.GetString(pollResponse.Body));
        Assert.True(session.Polling.IsClosed);
        Assert.Equal(new[] { "3probe" }, fake.TextSent);

        Assert.Equal(400, (await session.Polling.HandleRequestAsync(session.CreateGet()))!.StatusCode);
        Assert.Equal(400, (await session.Polling.HandleRequestAsync(session.CreatePost("4late")))!.StatusCode);
        Assert.Equal(1, session.Time.ActiveTimerCount);

        session.Time.AdvanceMilliseconds(100);
        Assert.Equal(1, session.Time.ActiveTimerCount);
        Assert.Equal(new[] { "3probe" }, fake.TextSent);
    }

    [Fact]
    public async Task ConnectionCloseAndDisposeDuringUpgrade_CleanUpCandidateAndTimers()
    {
        await using (var session = await UpgradeSession.CreateAsync(upgradeTimeout: 500))
        {
            var (fake, candidate) = session.CreateCandidate();
            Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
            await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
            Assert.Equal(3, session.Time.ActiveTimerCount);

            await session.Connection.CloseAsync();

            Assert.Equal(EngineIoUpgradeStatus.Closed, session.Machine.Status);
            AssertClosedNoStatus(fake, 1005);
            Assert.Equal(EngineIoConnectionState.Closed, session.Connection.State);
            Assert.Equal(0, session.Time.ActiveTimerCount);

            await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));
            Assert.Equal("polling", session.Connection.TransportName);
            Assert.False(session.Machine.HasUpgraded);
            Assert.Equal(0, session.Time.ActiveTimerCount);
        }

        await using (var session = await UpgradeSession.CreateAsync(upgradeTimeout: 500))
        {
            var (fake, candidate) = session.CreateCandidate();
            Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
            await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
            Assert.Equal(3, session.Time.ActiveTimerCount);

            await session.Machine.DisposeAsync();

            Assert.Equal(EngineIoUpgradeStatus.Closed, session.Machine.Status);
            AssertClosedNoStatus(fake, 1005);
            Assert.Equal(1, session.Time.ActiveTimerCount);
            Assert.False(session.Polling.IsClosed);
            Assert.Equal("polling", session.Connection.TransportName);

            var (retryFake, retryCandidate) = session.CreateCandidate();
            Assert.Equal(
                EngineIoUpgradeRejection.SessionClosed,
                await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", retryCandidate));
            AssertClosedNoStatus(retryFake, 1005);

            await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "polling-after-dispose"));
            var get = await session.Polling.HandleRequestAsync(session.CreateGet());
            Assert.Equal("4polling-after-dispose", Encoding.UTF8.GetString(get!.Body));

            await session.Connection.CloseAsync();
            Assert.Equal(0, session.Time.ActiveTimerCount);
        }
    }

    [Fact]
    public async Task CandidateReceiveLoop_ProbeUpgradeMessagesAndRemoteClose()
    {
        await using var session = await UpgradeSession.CreateAsync(upgradeTimeout: 2000);
        var (fake, candidate) = session.CreateCandidate();
        var upgrading = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var upgraded = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        session.Connection.Upgrading += name => upgrading.TrySetResult(name);
        session.Connection.Upgrade += name => upgraded.TrySetResult(name);

        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        var loopTask = session.Machine.RunCandidateReceiveLoopAsync();
        var pollTask = session.Polling.HandleRequestAsync(session.CreateGet());
        var replyTask = fake.WaitForTextAsync("3probe");

        fake.Enqueue(EngineIoWebSocketMessage.FromText("2probe"));
        Assert.Equal("3probe", await replyTask.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal("websocket", await upgrading.Task.WaitAsync(TimeSpan.FromSeconds(5)));

        session.Time.AdvanceMilliseconds(100);
        var pollResponse = await pollTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.NotNull(pollResponse);
        Assert.Equal("6", Encoding.UTF8.GetString(pollResponse!.Body));

        fake.Enqueue(EngineIoWebSocketMessage.FromText("5"));
        Assert.Equal("websocket", await upgraded.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        Assert.Equal(EngineIoUpgradeStatus.Upgraded, session.Machine.Status);
        Assert.Equal("websocket", session.Connection.TransportName);

        var message = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        session.Connection.OnMessageReceived += packet =>
        {
            message.TrySetResult(packet.Data);
            return Task.CompletedTask;
        };
        fake.Enqueue(EngineIoWebSocketMessage.FromText("4hello"));
        Assert.Equal("hello", await message.Task.WaitAsync(TimeSpan.FromSeconds(5)));

        await session.Connection.SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Message, "world"));
        Assert.Contains("4world", fake.TextSent);

        var closed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        string? closeReason = null;
        session.Connection.Closed += (reason, _) =>
        {
            closeReason = reason;
            closed.TrySetResult(reason);
        };
        fake.Enqueue(EngineIoWebSocketMessage.Close(1000, "bye"));

        Assert.Equal("transport close", await closed.Task.WaitAsync(TimeSpan.FromSeconds(5)));
        await loopTask.WaitAsync(TimeSpan.FromSeconds(5));
        Assert.Equal("transport close", closeReason);
        Assert.Equal(EngineIoUpgradeStatus.Closed, session.Machine.Status);
        Assert.Equal(0, session.Time.ActiveTimerCount);
    }

    [Fact]
    public async Task HeartbeatAfterUpgrade_UsesSingleNewTransportCycle_NoTimerLeak()
    {
        await using var session = await UpgradeSession.CreateAsync(
            upgradeTimeout: 2000,
            pingInterval: 1000,
            pingTimeout: 500);
        var (fake, candidate) = session.CreateCandidate();

        Assert.Equal(EngineIoUpgradeRejection.None, await session.Machine.BeginUpgradeAsync(session.Sid, "websocket", candidate));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, "probe"));
        await session.Machine.HandleCandidatePacketAsync(new EngineIoPacket(EngineIoPacketType.Upgrade, string.Empty));
        Assert.Equal("websocket", session.Connection.TransportName);
        Assert.Equal(new[] { "3probe" }, fake.TextSent);
        Assert.Equal(1, session.Time.ActiveTimerCount);

        session.Time.AdvanceMilliseconds(999);
        Assert.Equal(new[] { "3probe" }, fake.TextSent);
        session.Time.AdvanceMilliseconds(1);
        Assert.Equal(new[] { "3probe", "2" }, fake.TextSent);
        Assert.Equal(1, session.Time.ActiveTimerCount);

        session.Time.AdvanceMilliseconds(499);
        Assert.Equal(EngineIoConnectionState.Open, session.Connection.State);
        session.Time.AdvanceMilliseconds(1);

        Assert.Equal(EngineIoConnectionState.Closed, session.Connection.State);
        Assert.Equal("ping timeout", session.Connection.CloseReason);
        Assert.Equal(EngineIoUpgradeStatus.Closed, session.Machine.Status);
        Assert.Equal(0, session.Time.ActiveTimerCount);
        Assert.Equal(1, fake.TextSent.Count(text => text == "2"));
    }

    private static async Task<string[]> ReadOpenUpgradesAsync(string transportName, SocketIoServerOptions options)
    {
        var transport = new RecordingConnectionTransport(transportName);
        var connection = new EngineIoConnection("sid-open-upgrades", transport, options);
        try
        {
            var packet = connection.CreateOpenPacket();
            using var document = JsonDocument.Parse(packet.Data);
            return StringArray(document.RootElement.GetProperty("upgrades"));
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    private static void AssertClosedNoStatus(UpgradeFakeWebSocket fake, int expectedStatusCode)
    {
        var closeCall = Assert.Single(fake.CloseCalls);
        Assert.Equal(expectedStatusCode, closeCall.StatusCode);
        Assert.Null(closeCall.Reason);
    }

    private static string[] StringArray(JsonElement array) =>
        array.EnumerateArray().Select(item => item.GetString() ?? string.Empty).ToArray();

    private static EngineIoHttpRequest CreateRequest(string method, string queryString, string? body = null)
    {
        var bytes = body is null ? Array.Empty<byte>() : Encoding.UTF8.GetBytes(body);
        return new EngineIoHttpRequest
        {
            Method = method,
            Path = "/socket.io/",
            QueryString = queryString,
            Headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = new MemoryStream(bytes, writable: false),
            ContentLength = bytes.Length,
            RemoteAddress = "127.0.0.1",
        };
    }

    private sealed class UpgradeSession : IAsyncDisposable
    {
        private UpgradeSession(
            ManualTimeProvider time,
            SocketIoServerOptions options,
            PollingTransport polling,
            EngineIoConnection connection,
            EngineIoUpgradeStateMachine machine,
            string sid)
        {
            Time = time;
            Options = options;
            Polling = polling;
            Connection = connection;
            Machine = machine;
            Sid = sid;
        }

        public ManualTimeProvider Time { get; }

        public SocketIoServerOptions Options { get; }

        public PollingTransport Polling { get; }

        public EngineIoConnection Connection { get; }

        public EngineIoUpgradeStateMachine Machine { get; }

        public string Sid { get; }

        public List<string> Events { get; } = new();

        public static async Task<UpgradeSession> CreateAsync(
            int upgradeTimeout = 100,
            int pingInterval = 60_000,
            int pingTimeout = 60_000,
            bool allowUpgrades = true,
            IReadOnlyList<string>? transports = null,
            string sid = "sid-upgrade")
        {
            var time = new ManualTimeProvider();
            var options = new SocketIoServerOptions
            {
                TimeProvider = time,
                PingInterval = pingInterval,
                PingTimeout = pingTimeout,
                UpgradeTimeout = upgradeTimeout,
                AllowUpgrades = allowUpgrades,
                Transports = transports ?? new[] { "polling", "websocket" },
            };
            var polling = new PollingTransport(options);
            var connection = new EngineIoConnection(sid, polling, options, "127.0.0.1");
            polling.Connection = connection;
            await connection.OpenAsync();
            var openResponse = await polling.HandleRequestAsync(
                CreateRequest("GET", $"?EIO=4&transport=polling&sid={sid}"));
            Assert.NotNull(openResponse);
            Assert.Equal(200, openResponse!.StatusCode);

            var machine = new EngineIoUpgradeStateMachine(connection);
            var session = new UpgradeSession(time, options, polling, connection, machine, sid);
            connection.Upgrading += transport => session.Events.Add("upgrading:" + transport);
            connection.Upgrade += transport => session.Events.Add("upgrade:" + transport);
            return session;
        }

        public (UpgradeFakeWebSocket Fake, WebSocketTransport Candidate) CreateCandidate()
        {
            var fake = new UpgradeFakeWebSocket();
            return (fake, new WebSocketTransport(fake, Options));
        }

        public EngineIoHttpRequest CreateGet() =>
            CreateRequest("GET", $"?EIO=4&transport=polling&sid={Sid}");

        public EngineIoHttpRequest CreatePost(string body) =>
            CreateRequest("POST", $"?EIO=4&transport=polling&sid={Sid}", body);

        public async ValueTask DisposeAsync()
        {
            await Machine.DisposeAsync();
            await Connection.DisposeAsync();
        }
    }

    private sealed class UpgradeFakeWebSocket : IEngineIoWebSocket
    {
        private readonly object _gate = new();
        private readonly Queue<EngineIoWebSocketMessage?> _inbound = new();
        private readonly List<(string Expected, TaskCompletionSource<string> Completion)> _textWaiters = new();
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

        public void Enqueue(EngineIoWebSocketMessage? message)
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

        public Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
        {
            TaskCompletionSource<EngineIoWebSocketMessage?> waiter;
            lock (_gate)
            {
                if (_inbound.Count > 0)
                {
                    return Task.FromResult(_inbound.Dequeue());
                }

                if (!_isOpen)
                {
                    return Task.FromResult<EngineIoWebSocketMessage?>(null);
                }

                waiter = new TaskCompletionSource<EngineIoWebSocketMessage?>(
                    TaskCreationOptions.RunContinuationsAsynchronously);
                _pendingReceive = waiter;
            }

            cancellationToken.Register(() =>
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
            return waiter.Task;
        }

        public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
        {
            List<TaskCompletionSource<string>>? completed = null;
            lock (_gate)
            {
                TextSent.Add(text);
                if (_textWaiters.Count > 0)
                {
                    completed = new List<TaskCompletionSource<string>>();
                    for (var i = _textWaiters.Count - 1; i >= 0; i--)
                    {
                        if (string.Equals(_textWaiters[i].Expected, text, StringComparison.Ordinal))
                        {
                            completed.Add(_textWaiters[i].Completion);
                            _textWaiters.RemoveAt(i);
                        }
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

        public Task<string> WaitForTextAsync(string expected)
        {
            lock (_gate)
            {
                if (TextSent.Contains(expected, StringComparer.Ordinal))
                {
                    return Task.FromResult(expected);
                }

                var waiter = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
                _textWaiters.Add((expected, waiter));
                return waiter.Task;
            }
        }
    }
}
