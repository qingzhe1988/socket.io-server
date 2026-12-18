using System.Text;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EdgeCases;

/// <summary>
/// Payload boundary regression coverage (IS-1 / GAP-2) and socket.conn packet/remoteAddress edge
/// semantics (IS-2 / GAP-3). Large finite limits (1e8/104857600) and Infinity use the same
/// zero-allocation patterns as EngineIoCodecTests (MaxPayload feature + contentLength/parser boundary
/// checks) instead of allocating ~100MB frames; 262144 is additionally exercised live for both
/// WebSocket text/binary and polling bodies.
/// </summary>
[Trait("Category", "EdgeCases")]
public sealed class PayloadAndConnEdgeTests
{
    [Fact]
    [Trait("IS", "IS-1")]
    [Trait("GAP", "GAP-2")]
    public async Task Regression_MaxByteBoundary_PollingDeclaredAndActualExactPlusOne_IS1_GAP2()
    {
        var values = HandshakeTestFixture.EngineIo
            .GetProperty("maxPayloadBoundaries")
            .GetProperty("values");
        Assert.Equal(4, values.GetArrayLength());

        var observedLimits = new List<long?>();
        foreach (var entry in values.EnumerateArray())
        {
            var isInfinity = entry.GetProperty("isInfinity").GetBoolean();
            long? limit = isInfinity
                ? null
                : entry.GetProperty("requestedMaxHttpBufferSize").GetInt64();
            observedLimits.Add(limit);

            var pollingPost = entry.GetProperty("pollingPost");
            Assert.False(pollingPost.GetProperty("exactRejected").GetBoolean());

            var exactTime = new ManualTimeProvider();
            var exactTransport = new PollingTransport(new SocketIoServerOptions
            {
                TimeProvider = exactTime,
                MaxHttpBufferSize = limit,
            });
            var exactLength = limit ?? 9_007_199_254_740_991L;
            var exactResponse = await exactTransport.HandleRequestAsync(
                EdgeTestHelpers.PollingPost("edge-polling-boundary", body: "4ok", contentLength: exactLength));
            Assert.NotNull(exactResponse);
            Assert.Equal(200, exactResponse!.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(exactResponse.Body));
            Assert.Equal(0, exactTime.ActiveTimerCount);

            if (isInfinity)
            {
                Assert.False(pollingPost.GetProperty("oneOverRejected").GetBoolean());
                var unboundedTime = new ManualTimeProvider();
                var unboundedTransport = new PollingTransport(new SocketIoServerOptions
                {
                    TimeProvider = unboundedTime,
                    MaxHttpBufferSize = null,
                });
                var unboundedResponse = await unboundedTransport.HandleRequestAsync(
                    EdgeTestHelpers.PollingPost(
                        "edge-polling-unbounded",
                        body: "4ok",
                        contentLength: long.MaxValue));
                Assert.NotNull(unboundedResponse);
                Assert.Equal(200, unboundedResponse!.StatusCode);
                Assert.Equal(0, unboundedTime.ActiveTimerCount);
            }
            else
            {
                Assert.True(pollingPost.GetProperty("oneOverRejected").GetBoolean());
                var overTime = new ManualTimeProvider();
                var overTransport = new PollingTransport(new SocketIoServerOptions
                {
                    TimeProvider = overTime,
                    MaxHttpBufferSize = limit,
                });
                var overResponse = await overTransport.HandleRequestAsync(
                    EdgeTestHelpers.PollingPost(
                        "edge-polling-over",
                        body: string.Empty,
                        contentLength: limit!.Value + 1));
                Assert.NotNull(overResponse);
                Assert.Equal(413, overResponse!.StatusCode);
                Assert.Empty(overResponse.Body);
                Assert.Null(overResponse.ContentType);
                Assert.True(overTransport.IsClosed);
                Assert.Equal(0, overTime.ActiveTimerCount);
            }
        }

        Assert.Equal(new long?[] { 262_144, 100_000_000, 104_857_600, null }, observedLimits);

        // Live 262144 polling body exact accepted / one over 413 (no declared content length).
        var liveExactPayload = "4" + new string('a', 262_143);
        Assert.Equal(262_144, Encoding.UTF8.GetByteCount(liveExactPayload));
        var liveExactTime = new ManualTimeProvider();
        var liveExactTransport = new PollingTransport(new SocketIoServerOptions
        {
            TimeProvider = liveExactTime,
            MaxHttpBufferSize = 262_144,
        });
        var liveExactResponse = await liveExactTransport.HandleRequestAsync(
            EdgeTestHelpers.PollingPost("edge-polling-live-exact", body: liveExactPayload));
        Assert.NotNull(liveExactResponse);
        Assert.Equal(200, liveExactResponse!.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(liveExactResponse.Body));
        Assert.Equal(0, liveExactTime.ActiveTimerCount);

        var liveOverPayload = "4" + new string('a', 262_144);
        Assert.Equal(262_145, Encoding.UTF8.GetByteCount(liveOverPayload));
        var liveOverTime = new ManualTimeProvider();
        var liveOverTransport = new PollingTransport(new SocketIoServerOptions
        {
            TimeProvider = liveOverTime,
            MaxHttpBufferSize = 262_144,
        });
        var liveOverResponse = await liveOverTransport.HandleRequestAsync(
            EdgeTestHelpers.PollingPost("edge-polling-live-over", body: liveOverPayload));
        Assert.NotNull(liveOverResponse);
        Assert.Equal(413, liveOverResponse!.StatusCode);
        Assert.Empty(liveOverResponse.Body);
        Assert.True(liveOverTransport.IsClosed);
        Assert.Equal(0, liveOverTime.ActiveTimerCount);
    }

    [Fact]
    [Trait("IS", "IS-1")]
    [Trait("GAP", "GAP-2")]
    public async Task Regression_MaxByteBoundary_WebSocketTextBinaryExactPlusOne_IS1_GAP2()
    {
        var maxPayloadFixture = HandshakeTestFixture.EngineIo.GetProperty("maxPayloadBoundaries");
        var values = maxPayloadFixture.GetProperty("values");
        Assert.Equal(4, values.GetArrayLength());

        foreach (var entry in values.EnumerateArray())
        {
            var isInfinity = entry.GetProperty("isInfinity").GetBoolean();
            long? limit = isInfinity
                ? null
                : entry.GetProperty("requestedMaxHttpBufferSize").GetInt64();
            var websocket = entry.GetProperty("websocket");

            var featureTransport = new WebSocketTransport(
                new EdgeFakeWebSocket(),
                new SocketIoServerOptions { MaxHttpBufferSize = limit });
            Assert.Equal(limit, featureTransport.MaxPayload);

            // Shared source rule: exact length accepted; length + 1 rejected for bounded limits.
            EngineIoParser.EnsureWithinMaxPayload(limit ?? 9_007_199_254_740_991L, limit);
            if (isInfinity)
            {
                Assert.False(websocket.GetProperty("oneOverRejected").GetBoolean());
                EngineIoParser.EnsureWithinMaxPayload(long.MaxValue, null);
            }
            else
            {
                Assert.True(websocket.GetProperty("oneOverRejected").GetBoolean());
                Assert.Throws<InvalidDataException>(
                    () => EngineIoParser.EnsureWithinMaxPayload(limit!.Value + 1, limit));
            }
        }

        // Live 262144 WebSocket text/binary exact accepted and +1 closed with 1009/empty reason.
        var live = maxPayloadFixture.GetProperty("live");
        var max = live.GetProperty("maxHttpBufferSize").GetInt64();
        Assert.Equal(262_144, max);
        Assert.Equal(1009, live.GetProperty("wsText").GetProperty("oneOver").GetProperty("closeCode").GetInt32());
        Assert.Equal(1009, live.GetProperty("wsBinary").GetProperty("oneOver").GetProperty("closeCode").GetInt32());

        var exactTextFake = new EdgeFakeWebSocket();
        var exactTextTransport = new WebSocketTransport(
            exactTextFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        exactTextFake.Enqueue(EngineIoWebSocketMessage.FromText("4" + new string('a', (int)max - 1)));
        var exactText = await exactTextTransport.ReceivePacketAsync();
        Assert.NotNull(exactText);
        Assert.Equal(EngineIoPacketType.Message, exactText!.Type);
        Assert.Equal((int)max - 1, exactText.Data.Length);
        Assert.Empty(exactTextFake.CloseCalls);

        var overTextFake = new EdgeFakeWebSocket();
        var overTextTransport = new WebSocketTransport(
            overTextFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        overTextFake.Enqueue(EngineIoWebSocketMessage.FromText("4" + new string('a', (int)max)));
        var overTextError = await Assert.ThrowsAsync<EngineIoWebSocketPayloadTooLargeException>(
            () => overTextTransport.ReceivePacketAsync());
        Assert.Equal(max + 1, overTextError.PayloadLength);
        Assert.Equal(max, overTextError.MaxPayload);
        Assert.Equal(new (int, string?)[] { (1009, string.Empty) }, overTextFake.CloseCalls);

        var exactBinaryFake = new EdgeFakeWebSocket();
        var exactBinaryTransport = new WebSocketTransport(
            exactBinaryFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        var exactBytes = new byte[(int)max];
        exactBytes[0] = 0x34;
        exactBinaryFake.Enqueue(EngineIoWebSocketMessage.FromBinary(exactBytes));
        var exactBinary = await exactBinaryTransport.ReceivePacketAsync();
        Assert.NotNull(exactBinary);
        Assert.True(exactBinary!.IsBinary);
        Assert.Equal(exactBytes.Length, exactBinary.BinaryData!.Length);
        Assert.Empty(exactBinaryFake.CloseCalls);

        var overBinaryFake = new EdgeFakeWebSocket();
        var overBinaryTransport = new WebSocketTransport(
            overBinaryFake,
            new SocketIoServerOptions { MaxHttpBufferSize = max });
        overBinaryFake.Enqueue(EngineIoWebSocketMessage.FromBinary(new byte[(int)max + 1]));
        var overBinaryError = await Assert.ThrowsAsync<EngineIoWebSocketPayloadTooLargeException>(
            () => overBinaryTransport.ReceivePacketAsync());
        Assert.Equal(max + 1, overBinaryError.PayloadLength);
        Assert.Equal(new (int, string?)[] { (1009, string.Empty) }, overBinaryFake.CloseCalls);

        // Infinity (null) accepts frames beyond the default finite 1,000,000 limit without closing.
        var infinityFake = new EdgeFakeWebSocket();
        var infinityTransport = new WebSocketTransport(
            infinityFake,
            new SocketIoServerOptions { MaxHttpBufferSize = null });
        const int unboundedSize = 1_000_001;
        infinityFake.Enqueue(EngineIoWebSocketMessage.FromText("4" + new string('a', unboundedSize - 1)));
        var unboundedText = await infinityTransport.ReceivePacketAsync();
        Assert.NotNull(unboundedText);
        Assert.Equal(unboundedSize - 1, unboundedText!.Data.Length);
        infinityFake.Enqueue(EngineIoWebSocketMessage.FromBinary(new byte[unboundedSize]));
        var unboundedBinary = await infinityTransport.ReceivePacketAsync();
        Assert.NotNull(unboundedBinary);
        Assert.True(unboundedBinary!.IsBinary);
        Assert.Equal(unboundedSize, unboundedBinary.BinaryData!.Length);
        Assert.Empty(infinityFake.CloseCalls);
    }

    [Fact]
    [Trait("IS", "IS-2")]
    [Trait("GAP", "GAP-3")]
    public async Task EdgeCases_SocketConn_RemoteAddressAndPacketEventSemantics_IS2_GAP3()
    {
        await using var fixture = await EdgeFixture.CreateAsync(remoteAddress: "10.1.2.3");
        var socket = await fixture.ConnectSocketAsync();
        var observed = new List<EngineIoPacket>();
        socket.Conn.Packet += observed.Add;

        Assert.Equal("10.1.2.3", socket.Conn.RemoteAddress);
        Assert.Equal("10.1.2.3", socket.Handshake.Address);
        Assert.Equal("10.1.2.3", fixture.Connection.RemoteAddress);

        await fixture.Connection.ReceivePacketAsync(EdgeFixture.Message("2[\"probe\",\"hi\"]"));
        await fixture.Connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Pong, string.Empty));

        Assert.Equal(2, observed.Count);
        Assert.Equal(EngineIoPacketType.Message, observed[0].Type);
        Assert.Equal("2[\"probe\",\"hi\"]", observed[0].Data);
        Assert.Equal(EngineIoPacketType.Pong, observed[1].Type);
        Assert.Equal(string.Empty, observed[1].Data);

        var beforePing = observed.Count;
        fixture.Time.AdvanceMilliseconds(25_000);
        Assert.Equal(beforePing, observed.Count);
        Assert.Contains(fixture.Transport.Sent, packet => packet.Type == EngineIoPacketType.Ping);
    }
}
