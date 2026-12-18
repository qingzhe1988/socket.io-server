using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoPolling")]
public sealed class EngineIoPollingTests
{
    private static JsonElement EngineIoFixture => HandshakeTestFixture.EngineIo;

    // ---------------------------------------------------------------------
    // Handshake / open response
    // ---------------------------------------------------------------------

    [Fact]
    public async Task HandshakeGet_ReturnsNodeOpenPacketAndExactHeaders_ForConfiguredLimits()
    {
        var values = EngineIoFixture.GetProperty("openHandshake").GetProperty("values");
        Assert.True(values.GetArrayLength() >= 5);
        var sid = new string('a', 20);

        foreach (var entry in values.EnumerateArray())
        {
            var time = new ManualTimeProvider();
            var requested = entry.GetProperty("requestedMaxHttpBufferSize");
            long? maxHttpBufferSize =
                requested.ValueKind == JsonValueKind.String && requested.GetString() == "Infinity"
                    ? null
                    : requested.GetInt64();
            var options = new SocketIoServerOptions
            {
                PingInterval = entry.GetProperty("pingInterval").GetInt32(),
                PingTimeout = entry.GetProperty("pingTimeout").GetInt32(),
                MaxHttpBufferSize = maxHttpBufferSize,
                TimeProvider = time,
            };
            var transport = new PollingTransport(options);
            var connection = new EngineIoConnection(sid, transport, options, "127.0.0.1");
            transport.Connection = connection;
            try
            {
                await connection.OpenAsync();
                var response = await transport.HandleRequestAsync(CreateRequest("GET"));

                Assert.NotNull(response);
                Assert.Equal(entry.GetProperty("httpStatus").GetInt32(), response!.StatusCode);
                Assert.Equal(entry.GetProperty("contentType").GetString(), response.ContentType);
                Assert.Equal(entry.GetProperty("contentType").GetString(), response.Headers["Content-Type"]);
                Assert.Equal(
                    entry.GetProperty("contentLength").GetInt32().ToString(),
                    response.Headers["Content-Length"]);
                Assert.Equal("no-store", response.Headers["cache-control"]);
                Assert.Equal(3, response.Headers.Count);

                var body = Encoding.UTF8.GetString(response.Body);
                Assert.StartsWith(entry.GetProperty("packetType").GetString()!, body);
                Assert.Equal(entry.GetProperty("contentLength").GetInt32(), response.Body.Length);
                using var document = JsonDocument.Parse(body[1..]);
                Assert.Equal(
                    StringArray(entry.GetProperty("openPacketKeyOrder")),
                    document.RootElement.EnumerateObject().Select(property => property.Name).ToArray());
                Assert.Equal(sid, document.RootElement.GetProperty("sid").GetString());
                Assert.Equal(
                    StringArray(entry.GetProperty("upgrades")),
                    StringArray(document.RootElement.GetProperty("upgrades")));
                Assert.Equal(entry.GetProperty("pingInterval").GetInt32(), document.RootElement.GetProperty("pingInterval").GetInt32());
                Assert.Equal(entry.GetProperty("pingTimeout").GetInt32(), document.RootElement.GetProperty("pingTimeout").GetInt32());
                var maxPayload = document.RootElement.GetProperty("maxPayload");
                if (entry.GetProperty("maxPayloadSerializedAsNull").GetBoolean())
                {
                    Assert.Equal(JsonValueKind.Null, maxPayload.ValueKind);
                }
                else
                {
                    Assert.Equal(entry.GetProperty("maxPayloadJsonValue").GetInt64(), maxPayload.GetInt64());
                }
            }
            finally
            {
                await connection.DisposeAsync();
            }

            Assert.Equal(0, time.ActiveTimerCount);
        }
    }

    [Fact]
    public async Task InitialGet_BeforeOpen_IsFlushedWhenOpenPacketIsQueued()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection(new string('b', 20), transport, options);
        transport.Connection = connection;
        try
        {
            var getTask = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);
            Assert.False(getTask.IsCompleted);

            await connection.OpenAsync();
            var response = await getTask;

            Assert.NotNull(response);
            Assert.Equal(200, response!.StatusCode);
            Assert.StartsWith("0{", Encoding.UTF8.GetString(response.Body));
            Assert.Equal("text/plain; charset=UTF-8", response.Headers["Content-Type"]);
            Assert.Equal("no-store", response.Headers["cache-control"]);
            Assert.False(transport.IsWritable);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    // ---------------------------------------------------------------------
    // Long-poll queue and flush ordering
    // ---------------------------------------------------------------------

    [Fact]
    public async Task QueuedGet_LongPoll_FlushesBufferedPacketsInOrderAndSeparator()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "a"));
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "b"));
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, new byte[] { 1, 2, 3, 4 }));

        var first = await transport.HandleRequestAsync(CreateRequest("GET"));
        Assert.NotNull(first);
        Assert.Equal(200, first!.StatusCode);
        Assert.Equal("text/plain; charset=UTF-8", first.ContentType);
        Assert.Equal("text/plain; charset=UTF-8", first.Headers["Content-Type"]);
        Assert.Equal("no-store", first.Headers["cache-control"]);
        var firstBody = Encoding.UTF8.GetString(first.Body);
        Assert.Equal("4a\u001e4b\u001ebAQIDBA==", firstBody);
        Assert.Equal(Encoding.UTF8.GetByteCount(firstBody).ToString(), first.Headers["Content-Length"]);

        // A pending GET is completed by the next packet, not answered before data exists.
        var pendingTask = transport.HandleRequestAsync(CreateRequest("GET"));
        Assert.True(transport.IsWritable);
        Assert.False(pendingTask.IsCompleted);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Ping, string.Empty));
        var pending = await pendingTask;
        Assert.NotNull(pending);
        Assert.Equal("2", Encoding.UTF8.GetString(pending!.Body));
        Assert.False(transport.IsWritable);

        // Packets sent after the flush wait for the next GET.
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "queued"));
        var next = await transport.HandleRequestAsync(CreateRequest("GET"));
        Assert.NotNull(next);
        Assert.Equal("4queued", Encoding.UTF8.GetString(next!.Body));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task PendingGet_FlushOrdering_SplitsSequentialSendsAcrossPolls()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);

        var poll1 = transport.HandleRequestAsync(CreateRequest("GET"));
        Assert.True(transport.IsWritable);
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "one"));
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "two"));

        var response1 = await poll1;
        Assert.Equal("4one", Encoding.UTF8.GetString(response1!.Body));
        Assert.False(transport.IsWritable);

        var poll2 = transport.HandleRequestAsync(CreateRequest("GET"));
        var response2 = await poll2;
        Assert.Equal("4two", Encoding.UTF8.GetString(response2!.Body));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    // ---------------------------------------------------------------------
    // POST data / round-trip
    // ---------------------------------------------------------------------

    [Fact]
    public async Task Post_TextAndBinaryPayload_Returns200OkExactHeadersAndDeliversPackets()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-post", transport, options);
        transport.Connection = connection;
        var received = new List<EngineIoPacket>();
        connection.Packet += received.Add;
        connection.OnMessageReceived += packet => connection.SendFrameAsync(packet);
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "4hello\u001ebAQIDBA=="));
            Assert.NotNull(post);
            Assert.Equal(200, post!.StatusCode);
            Assert.Equal("text/html", post.ContentType);
            Assert.Equal("text/html", post.Headers["Content-Type"]);
            Assert.Equal("2", post.Headers["Content-Length"]);
            Assert.Equal("no-store", post.Headers["cache-control"]);
            Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));

            Assert.Equal(2, received.Count);
            Assert.Equal(EngineIoPacketType.Message, received[0].Type);
            Assert.Equal("hello", received[0].Data);
            Assert.False(received[0].IsBinary);
            Assert.True(received[1].IsBinary);
            Assert.Equal(new byte[] { 1, 2, 3, 4 }, received[1].BinaryData);

            // Echoed packets are queued until the next GET.
            var poll = await transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.Equal("4hello\u001ebAQIDBA==", Encoding.UTF8.GetString(poll!.Body));
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task PendingGet_ReceivesEchoedReplyDuringPost()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-echo", transport, options);
        transport.Connection = connection;
        connection.OnMessageReceived += packet => connection.SendFrameAsync(packet);
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var pollTask = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);

            var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "4echo"));
            Assert.Equal(200, post!.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));

            var poll = await pollTask;
            Assert.NotNull(poll);
            Assert.Equal("4echo", Encoding.UTF8.GetString(poll!.Body));
            Assert.Equal("text/plain; charset=UTF-8", poll.Headers["Content-Type"]);
            Assert.Equal("no-store", poll.Headers["cache-control"]);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task GetAndPostOverlap_OneEach_AreAllowedConcurrently()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-both", transport, options);
        transport.Connection = connection;
        connection.OnMessageReceived += packet => connection.SendFrameAsync(packet);
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var pollTask = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);
            var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "4both"));
            Assert.Equal(200, post!.StatusCode);
            var poll = await pollTask;
            Assert.Equal("4both", Encoding.UTF8.GetString(poll!.Body));
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    // ---------------------------------------------------------------------
    // Overlap / invalid content / parse error
    // ---------------------------------------------------------------------

    [Fact]
    public async Task GetOverlap_Returns400ToSecondPoll_FlushesClosePacketToFirstAndClosesSession()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-overlap-get", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var firstPoll = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);

            var overlap = await transport.HandleRequestAsync(CreateRequest("GET", queryString: "?EIO=4&transport=polling&sid=sid-overlap-get&t=burst"));
            Assert.NotNull(overlap);
            Assert.Equal(400, overlap!.StatusCode);
            Assert.Empty(overlap.Body);
            Assert.Null(overlap.ContentType);
            Assert.False(overlap.Headers.ContainsKey("cache-control"));

            var first = await firstPoll;
            Assert.NotNull(first);
            Assert.Equal(200, first!.StatusCode);
            Assert.Equal("1", Encoding.UTF8.GetString(first.Body));
            Assert.Equal("text/plain; charset=UTF-8", first.Headers["Content-Type"]);
            Assert.Equal("no-store", first.Headers["cache-control"]);

            Assert.Equal("transport error", closeReason);
            Assert.Equal("overlap from client", closeDescription);
            Assert.True(transport.IsClosed);
            Assert.False(transport.IsWritable);

            var after = await transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.Equal(400, after!.StatusCode);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task PostOverlap_Returns400AndAbortsActiveDataRequest()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            HttpRequestBodyTimeout = 5000,
        };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-overlap-post", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        var blocking = new BlockingBodyStream(firstChunk: "4a");
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var firstPostTask = transport.HandleRequestAsync(
                CreateRequest("POST", stream: blocking, contentLength: null));
            await blocking.Blocked;

            var overlap = await transport.HandleRequestAsync(CreateRequest("POST", body: "4b"));
            Assert.NotNull(overlap);
            Assert.Equal(400, overlap!.StatusCode);
            Assert.Empty(overlap.Body);
            Assert.Null(overlap.ContentType);

            var first = await firstPostTask;
            Assert.NotNull(first);
            Assert.Equal(400, first!.StatusCode);
            Assert.Empty(first.Body);

            Assert.Equal("transport error", closeReason);
            Assert.Equal("data request overlap from client", closeDescription);
            Assert.True(blocking.WasCancelled);
            Assert.True(transport.IsClosed);

            var after = await transport.HandleRequestAsync(CreateRequest("POST", body: "4c"));
            Assert.Equal(400, after!.StatusCode);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Post_BinaryContentTypeInProtocolV4_Returns400AndClosesWithInvalidContent()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-binary-ct", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        try
        {
            var request = CreateRequest(
                "POST",
                body: "4hello",
                headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
                {
                    ["Content-Type"] = "application/octet-stream",
                });
            var response = await transport.HandleRequestAsync(request);
            Assert.NotNull(response);
            Assert.Equal(400, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Equal("transport error", closeReason);
            Assert.Equal("invalid content", closeDescription);
            Assert.True(transport.IsClosed);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task Post_InvalidPacketFormat_Returns400AndClosesWithParseError()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-parse-error", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        connection.Closed += (reason, _) => closeReason = reason;
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var response = await transport.HandleRequestAsync(CreateRequest("POST", body: "abc"));
            Assert.NotNull(response);
            Assert.Equal(400, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Equal("parse error", closeReason);
            Assert.True(transport.IsClosed);

            var poll = await transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.Equal(400, poll!.StatusCode);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    // ---------------------------------------------------------------------
    // Size limits, chunk limits, body timeout
    // ---------------------------------------------------------------------

    [Fact]
    public async Task MaxHttpBufferSize_DeclaredContentLengthExactAndOneOver_MatchesFixtureLimits()
    {
        var fixtureValues = EngineIoFixture.GetProperty("maxPayloadBoundaries").GetProperty("values");
        var checkedCount = 0;

        foreach (var entry in fixtureValues.EnumerateArray())
        {
            var requested = entry.GetProperty("requestedMaxHttpBufferSize");
            long? limit = requested.ValueKind == JsonValueKind.String && requested.GetString() == "Infinity"
                ? null
                : requested.GetInt64();
            var polling = entry.GetProperty("pollingPost");
            var exactRejected = polling.GetProperty("exactRejected").GetBoolean();
            var oneOverRejected = polling.GetProperty("oneOverRejected").GetBoolean();

            Assert.False(exactRejected);

            var exactTime = new ManualTimeProvider();
            var exactTransport = new PollingTransport(new SocketIoServerOptions
            {
                MaxHttpBufferSize = limit,
                TimeProvider = exactTime,
            });
            var exactLength = limit ?? 9_007_199_254_740_991L;
            var exactResponse = await exactTransport.HandleRequestAsync(
                CreateRequest("POST", body: "4ok", contentLength: exactLength));
            Assert.NotNull(exactResponse);
            Assert.Equal(200, exactResponse!.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(exactResponse.Body));
            Assert.Equal(0, exactTime.ActiveTimerCount);

            if (oneOverRejected)
            {
                var overTime = new ManualTimeProvider();
                var overTransport = new PollingTransport(new SocketIoServerOptions
                {
                    MaxHttpBufferSize = limit,
                    TimeProvider = overTime,
                });
                var overResponse = await overTransport.HandleRequestAsync(
                    CreateRequest("POST", body: string.Empty, contentLength: limit!.Value + 1));
                Assert.NotNull(overResponse);
                Assert.Equal(413, overResponse!.StatusCode);
                Assert.Empty(overResponse.Body);
                Assert.Null(overResponse.ContentType);
                Assert.True(overTransport.IsClosed);
                Assert.Equal(0, overTime.ActiveTimerCount);
            }

            checkedCount++;
        }

        Assert.Equal(4, checkedCount);
        Assert.True(fixtureValues.GetArrayLength() >= 4);
    }

    [Fact]
    public async Task MaxHttpBufferSize_262144_ActualPayloadExactAcceptedAndOneOver413()
    {
        var exactTime = new ManualTimeProvider();
        var exactOptions = new SocketIoServerOptions
        {
            MaxHttpBufferSize = 262_144,
            TimeProvider = exactTime,
        };
        var exactTransport = new PollingTransport(exactOptions);
        var exactPayload = "4" + new string('a', 262_143);
        Assert.Equal(262_144, Encoding.UTF8.GetByteCount(exactPayload));

        var exactResponse = await exactTransport.HandleRequestAsync(
            CreateRequest("POST", body: exactPayload, contentLength: null));
        Assert.NotNull(exactResponse);
        Assert.Equal(200, exactResponse!.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(exactResponse.Body));
        Assert.Equal(0, exactTime.ActiveTimerCount);

        var overTime = new ManualTimeProvider();
        var overOptions = new SocketIoServerOptions
        {
            MaxHttpBufferSize = 262_144,
            TimeProvider = overTime,
        };
        var overTransport = new PollingTransport(overOptions);
        var overConnection = new EngineIoConnection("sid-too-large", overTransport, overOptions);
        overTransport.Connection = overConnection;
        string? closeReason = null;
        string? closeDescription = null;
        overConnection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        try
        {
            var overPayload = "4" + new string('a', 262_144);
            Assert.Equal(262_145, Encoding.UTF8.GetByteCount(overPayload));
            var overResponse = await overTransport.HandleRequestAsync(
                CreateRequest("POST", body: overPayload, contentLength: null));

            Assert.NotNull(overResponse);
            Assert.Equal(413, overResponse!.StatusCode);
            Assert.Empty(overResponse.Body);
            Assert.Equal("transport error", closeReason);
            Assert.Equal("payload too large", closeDescription);
            Assert.True(overTransport.IsClosed);
        }
        finally
        {
            await overConnection.DisposeAsync();
        }

        Assert.Equal(0, overTime.ActiveTimerCount);
    }

    [Theory]
    [InlineData(false)]
    [InlineData(true)]
    public async Task HostRequestBodyLimitSignal_MapsTo413PayloadTooLarge_Not400(bool throwSynchronously)
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-host-body-limit", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        try
        {
            var response = await transport.HandleRequestAsync(
                CreateRequest(
                    "POST",
                    stream: new BodyLimitSignalStream(throwSynchronously),
                    contentLength: null));

            Assert.NotNull(response);
            Assert.Equal(413, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Null(response.ContentType);
            Assert.Equal("transport error", closeReason);
            Assert.Equal("payload too large", closeDescription);
            Assert.True(transport.IsClosed);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task MaxBufferedChunks_ExactAcceptedAndOneOver413()
    {
        var exactTime = new ManualTimeProvider();
        var exactOptions = new SocketIoServerOptions
        {
            MaxBufferedChunks = 2,
            TimeProvider = exactTime,
        };
        var exactTransport = new PollingTransport(exactOptions);
        var exactStream = new ChunkedStream("4a", "\u001e4b");
        var exactResponse = await exactTransport.HandleRequestAsync(
            CreateRequest("POST", stream: exactStream, contentLength: null));
        Assert.NotNull(exactResponse);
        Assert.Equal(200, exactResponse!.StatusCode);
        Assert.Equal("ok", Encoding.UTF8.GetString(exactResponse.Body));
        Assert.Equal(0, exactTime.ActiveTimerCount);

        var overTime = new ManualTimeProvider();
        var overOptions = new SocketIoServerOptions
        {
            MaxBufferedChunks = 2,
            TimeProvider = overTime,
        };
        var overTransport = new PollingTransport(overOptions);
        var overConnection = new EngineIoConnection("sid-too-many-chunks", overTransport, overOptions);
        overTransport.Connection = overConnection;
        string? closeDescription = null;
        overConnection.Closed += (_, description) => closeDescription = description;
        try
        {
            var overStream = new ChunkedStream("4a", "\u001e4", "b");
            var overResponse = await overTransport.HandleRequestAsync(
                CreateRequest("POST", stream: overStream, contentLength: null));

            Assert.NotNull(overResponse);
            Assert.Equal(413, overResponse!.StatusCode);
            Assert.Empty(overResponse.Body);
            Assert.Equal("too many chunks", closeDescription);
            Assert.True(overTransport.IsClosed);
        }
        finally
        {
            await overConnection.DisposeAsync();
        }

        Assert.Equal(0, overTime.ActiveTimerCount);
    }

    [Fact]
    public async Task HttpRequestBodyTimeout_408AtExactBoundary_CleansUpTimerAndClosesSession()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            HttpRequestBodyTimeout = 1000,
        };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-timeout", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        var blocking = new BlockingBodyStream();
        try
        {
            var postTask = transport.HandleRequestAsync(
                CreateRequest("POST", stream: blocking, contentLength: null));
            await blocking.Blocked;
            Assert.False(postTask.IsCompleted);
            Assert.Equal(1, time.ActiveTimerCount);
            Assert.Equal(time.Start.AddMilliseconds(1000), time.NextDue);

            time.AdvanceMilliseconds(999);
            Assert.False(postTask.IsCompleted);
            Assert.Equal(1, time.ActiveTimerCount);
            Assert.False(transport.IsClosed);

            time.AdvanceMilliseconds(1);
            var response = await postTask;

            Assert.NotNull(response);
            Assert.Equal(408, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Null(response.ContentType);
            Assert.Equal("transport error", closeReason);
            Assert.Equal("http request timeout", closeDescription);
            Assert.True(blocking.WasCancelled);
            Assert.True(transport.IsClosed);
            Assert.Equal(0, time.ActiveTimerCount);
            Assert.Null(time.NextDue);

            time.AdvanceMilliseconds(10_000);
            var after = await transport.HandleRequestAsync(CreateRequest("POST", body: "4late"));
            Assert.Equal(400, after!.StatusCode);
            Assert.Equal(0, time.ActiveTimerCount);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    [Fact]
    public async Task Post_FastCompletion_ClearsTimeoutTimer()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            HttpRequestBodyTimeout = 1000,
        };
        var transport = new PollingTransport(options);
        var response = await transport.HandleRequestAsync(CreateRequest("POST", body: "4fast"));

        Assert.NotNull(response);
        Assert.Equal(200, response!.StatusCode);
        Assert.Equal(0, time.ActiveTimerCount);
        Assert.Null(time.NextDue);
    }

    [Fact]
    public async Task Post_RequestAborted_Returns400CleansTimerAndClosesSession()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            HttpRequestBodyTimeout = 5000,
        };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-abort-post", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        var blocking = new BlockingBodyStream();
        using var cts = new CancellationTokenSource();
        try
        {
            var postTask = transport.HandleRequestAsync(
                CreateRequest("POST", stream: blocking, contentLength: null, requestAborted: cts.Token));
            await blocking.Blocked;
            Assert.False(postTask.IsCompleted);
            Assert.Equal(1, time.ActiveTimerCount);

            cts.Cancel();
            var response = await postTask;

            Assert.NotNull(response);
            Assert.Equal(400, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.Equal("transport error", closeReason);
            Assert.Equal("data request connection closed prematurely", closeDescription);
            Assert.True(blocking.WasCancelled);
            Assert.True(transport.IsClosed);
            Assert.Equal(0, time.ActiveTimerCount);
            Assert.Null(time.NextDue);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    // ---------------------------------------------------------------------
    // Cancelled GET / close / noop
    // ---------------------------------------------------------------------

    [Fact]
    public async Task CancelledGet_Returns400CleansPendingPollAndClosesSession()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-cancel-get", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        string? closeDescription = null;
        connection.Closed += (reason, description) =>
        {
            closeReason = reason;
            closeDescription = description;
        };
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            using var cts = new CancellationTokenSource();
            var pollTask = transport.HandleRequestAsync(CreateRequest("GET", requestAborted: cts.Token));
            Assert.True(transport.IsWritable);
            Assert.False(pollTask.IsCompleted);

            cts.Cancel();
            var response = await pollTask;

            Assert.NotNull(response);
            Assert.Equal(400, response!.StatusCode);
            Assert.Empty(response.Body);
            Assert.False(transport.IsWritable);
            Assert.True(transport.IsClosed);
            Assert.Equal("transport error", closeReason);
            Assert.Equal("poll connection closed prematurely", closeDescription);
            Assert.Equal(0, time.ActiveTimerCount);

            var next = await transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.Equal(400, next!.StatusCode);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task CloseTransport_FlushesNoopToPendingGet_AndSubsequentRequestsReturn400()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);

        var pollTask = transport.HandleRequestAsync(CreateRequest("GET"));
        Assert.True(transport.IsWritable);

        await transport.CloseAsync();
        var response = await pollTask;

        Assert.NotNull(response);
        Assert.Equal(200, response!.StatusCode);
        Assert.Equal("6", Encoding.UTF8.GetString(response.Body));
        Assert.Equal("text/plain; charset=UTF-8", response.Headers["Content-Type"]);
        Assert.Equal("1", response.Headers["Content-Length"]);
        Assert.Equal("no-store", response.Headers["cache-control"]);
        Assert.True(transport.IsClosed);
        Assert.False(transport.IsWritable);

        // Idempotent close and no-op sends after close.
        await transport.CloseAsync();
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "late"));

        var get = await transport.HandleRequestAsync(CreateRequest("GET"));
        Assert.Equal(400, get!.StatusCode);
        var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "4late"));
        Assert.Equal(400, post!.StatusCode);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task ClientClosePacket_WithPendingGet_FlushesNoopAndClosesWithTransportClose()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-client-close", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        connection.Closed += (reason, _) => closeReason = reason;
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var pollTask = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);

            var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "1"));
            Assert.NotNull(post);
            Assert.Equal(200, post!.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));

            var poll = await pollTask;
            Assert.NotNull(poll);
            Assert.Equal(200, poll!.StatusCode);
            Assert.Equal("6", Encoding.UTF8.GetString(poll.Body));
            Assert.Equal("transport close", closeReason);
            Assert.True(transport.IsClosed);

            var next = await transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.Equal(400, next!.StatusCode);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task ServerClose_WithPendingGet_FlushesClosePacketThroughPolling()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-server-close", transport, options);
        transport.Connection = connection;
        string? closeReason = null;
        connection.Closed += (reason, _) => closeReason = reason;
        try
        {
            await connection.OpenAsync();
            _ = await transport.HandleRequestAsync(CreateRequest("GET"));

            var pollTask = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);

            await connection.CloseAsync();
            var poll = await pollTask;

            Assert.NotNull(poll);
            Assert.Equal(200, poll!.StatusCode);
            Assert.Equal("1", Encoding.UTF8.GetString(poll.Body));
            Assert.Equal("text/plain; charset=UTF-8", poll.Headers["Content-Type"]);
            Assert.Equal("no-store", poll.Headers["cache-control"]);
            Assert.Equal("forced close", closeReason);
            Assert.Equal(0, time.ActiveTimerCount);
        }
        finally
        {
            await connection.DisposeAsync();
        }
    }

    // ---------------------------------------------------------------------
    // Headers / CORS / compression / passthrough / methods
    // ---------------------------------------------------------------------

    [Fact]
    public async Task ResponseHeaders_IncludeCorsCacheControlAndLegacyXssHeaderLikeNode()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            Cors = new SocketIoCorsOptions
            {
                Origin = "https://client.example",
                Credentials = true,
            },
        };
        var transport = new PollingTransport(options);
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "cors"));
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["Origin"] = "https://client.example",
            ["User-Agent"] = "Mozilla/5.0;MSIE 9.0",
            ["Accept-Encoding"] = "gzip, deflate",
        };

        var get = await transport.HandleRequestAsync(CreateRequest("GET", headers: headers));

        Assert.NotNull(get);
        Assert.Equal(200, get!.StatusCode);
        Assert.Equal("https://client.example", get.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("true", get.Headers["Access-Control-Allow-Credentials"]);
        Assert.Equal("Origin", get.Headers["Vary"]);
        Assert.Equal("0", get.Headers["X-XSS-Protection"]);
        Assert.Equal("no-store", get.Headers["cache-control"]);
        Assert.Equal("text/plain; charset=UTF-8", get.Headers["Content-Type"]);
        Assert.Equal("4cors", Encoding.UTF8.GetString(get.Body));

        var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "4ok", headers: headers));
        Assert.NotNull(post);
        Assert.Equal(200, post!.StatusCode);
        Assert.Equal("text/html", post.Headers["Content-Type"]);
        Assert.Equal("2", post.Headers["Content-Length"]);
        Assert.Equal("0", post.Headers["X-XSS-Protection"]);
        Assert.Equal("no-store", post.Headers["cache-control"]);
        Assert.Equal("https://client.example", post.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("true", post.Headers["Access-Control-Allow-Credentials"]);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task ResponseHeaders_TridentUserAgent_GetsXssHeader_AndNormalAgentDoesNot()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "ua"));
        var trident = await transport.HandleRequestAsync(CreateRequest(
            "GET",
            headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["User-Agent"] = "Mozilla/5.0 Trident/7.0",
            }));
        Assert.Equal("0", trident!.Headers["X-XSS-Protection"]);

        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "ua"));
        var normal = await transport.HandleRequestAsync(CreateRequest(
            "GET",
            headers: new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
            {
                ["User-Agent"] = "Mozilla/5.0",
            }));
        Assert.False(normal!.Headers.ContainsKey("X-XSS-Protection"));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Theory]
    [InlineData(true)]
    [InlineData(false)]
    public async Task HttpCompression_IsAcceptedAsNoOpWithoutWireCompression(bool httpCompression)
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            HttpCompression = httpCompression,
        };
        var transport = new PollingTransport(options);
        var message = new string('x', 2049);
        await transport.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Message, message));
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["Accept-Encoding"] = "gzip, deflate",
        };

        var get = await transport.HandleRequestAsync(CreateRequest("GET", headers: headers));
        Assert.NotNull(get);
        Assert.Equal(200, get!.StatusCode);
        Assert.False(get.Headers.ContainsKey("Content-Encoding"));
        var body = Encoding.UTF8.GetString(get.Body);
        Assert.Equal("4" + message, body);
        Assert.Equal(Encoding.UTF8.GetByteCount(body).ToString(), get.Headers["Content-Length"]);
        Assert.Equal("text/plain; charset=UTF-8", get.Headers["Content-Type"]);

        var post = await transport.HandleRequestAsync(CreateRequest("POST", body: "4ok", headers: headers));
        Assert.NotNull(post);
        Assert.Equal(200, post!.StatusCode);
        Assert.False(post.Headers.ContainsKey("Content-Encoding"));
        Assert.Equal("ok", Encoding.UTF8.GetString(post.Body));
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task NonMatchingRoute_ReturnsNullWithoutConsumingStateOrApplyingCors()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
        };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-pass", transport, options);
        transport.Connection = connection;
        var closed = false;
        connection.Closed += (_, _) => closed = true;
        try
        {
            var other = await transport.HandleRequestAsync(CreateRequest("GET", path: "/other"));
            Assert.Null(other);
            Assert.False(transport.IsWritable);
            Assert.False(transport.IsClosed);
            Assert.False(closed);

            var missingSlash = await transport.HandleRequestAsync(CreateRequest("GET", path: "/socket.io"));
            Assert.Null(missingSlash);
            Assert.False(transport.IsWritable);

            var matching = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);
            await connection.OpenAsync();
            var response = await matching;
            Assert.NotNull(response);
            Assert.Equal(200, response!.StatusCode);
            Assert.Equal("*", response.Headers["Access-Control-Allow-Origin"]);
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task OtherMethods_Return500EmptyLikeNodePollingOnRequest()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };
        var transport = new PollingTransport(options);

        var response = await transport.HandleRequestAsync(CreateRequest("PUT", body: "4x"));

        Assert.NotNull(response);
        Assert.Equal(500, response!.StatusCode);
        Assert.Empty(response.Body);
        Assert.Null(response.ContentType);
        Assert.False(transport.IsClosed);
        Assert.Equal(0, time.ActiveTimerCount);
    }

    [Fact]
    public async Task HeartbeatPing_FlushesThroughPendingPoll_AndPongAdvancesCycle()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            PingInterval = 25_000,
            PingTimeout = 20_000,
        };
        var transport = new PollingTransport(options);
        var connection = new EngineIoConnection("sid-heartbeat-poll", transport, options);
        transport.Connection = connection;
        try
        {
            await connection.OpenAsync();
            var open = await transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.StartsWith("0{", Encoding.UTF8.GetString(open!.Body));

            var pingPoll = transport.HandleRequestAsync(CreateRequest("GET"));
            Assert.True(transport.IsWritable);
            time.AdvanceMilliseconds(25_000);
            var ping = await pingPoll;
            Assert.Equal("2", Encoding.UTF8.GetString(ping!.Body));

            var pong = await transport.HandleRequestAsync(CreateRequest("POST", body: "3"));
            Assert.Equal(200, pong!.StatusCode);

            var nextPoll = transport.HandleRequestAsync(CreateRequest("GET"));
            time.AdvanceMilliseconds(24_999);
            Assert.False(nextPoll.IsCompleted);
            time.AdvanceMilliseconds(1);
            var nextPing = await nextPoll;
            Assert.Equal("2", Encoding.UTF8.GetString(nextPing!.Body));
        }
        finally
        {
            await connection.DisposeAsync();
        }

        Assert.Equal(0, time.ActiveTimerCount);
    }

    // ---------------------------------------------------------------------
    // Helpers and fake HTTP request body streams
    // ---------------------------------------------------------------------

    private static EngineIoHttpRequest CreateRequest(
        string method,
        string? body = null,
        long? contentLength = null,
        Stream? stream = null,
        IReadOnlyDictionary<string, string>? headers = null,
        string path = "/socket.io/",
        string queryString = "?EIO=4&transport=polling",
        CancellationToken requestAborted = default)
    {
        byte[] bytes = body is null ? Array.Empty<byte>() : Encoding.UTF8.GetBytes(body);
        var requestStream = stream ?? new MemoryStream(bytes, writable: false);
        var declaredLength = contentLength ?? (stream is null ? bytes.Length : null);
        return new EngineIoHttpRequest
        {
            Method = method,
            Path = path,
            QueryString = queryString,
            Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            Body = requestStream,
            ContentLength = declaredLength,
            RemoteAddress = "127.0.0.1",
            RequestAborted = requestAborted,
        };
    }

    private static string[] StringArray(JsonElement array) =>
        array.EnumerateArray().Select(item => item.GetString() ?? string.Empty).ToArray();

    private sealed class ChunkedStream : Stream
    {
        private readonly Queue<byte[]> _chunks = new();
        private byte[]? _current;
        private int _currentOffset;

        public ChunkedStream(params string[] chunks)
        {
            foreach (var chunk in chunks)
            {
                _chunks.Enqueue(Encoding.UTF8.GetBytes(chunk));
            }
        }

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

        public override int Read(byte[] buffer, int offset, int count) =>
            ReadCore(buffer.AsSpan(offset, count));

        public override ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return ValueTask.FromResult(ReadCore(buffer.Span));
        }

        private int ReadCore(Span<byte> buffer)
        {
            if (_current is null || _currentOffset >= _current.Length)
            {
                if (_chunks.Count == 0)
                {
                    return 0;
                }

                _current = _chunks.Dequeue();
                _currentOffset = 0;
            }

            var toCopy = Math.Min(_current.Length - _currentOffset, buffer.Length);
            _current.AsSpan(_currentOffset, toCopy).CopyTo(buffer);
            _currentOffset += toCopy;
            return toCopy;
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class BodyLimitSignalStream : Stream
    {
        private readonly bool _throwSynchronously;

        public BodyLimitSignalStream(bool throwSynchronously)
        {
            _throwSynchronously = throwSynchronously;
        }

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

        public override int Read(byte[] buffer, int offset, int count) =>
            throw new EngineIoRequestBodyTooLargeException();

        public override ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            if (_throwSynchronously)
            {
                throw new EngineIoRequestBodyTooLargeException();
            }

            return ValueTask.FromException<int>(new EngineIoRequestBodyTooLargeException());
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }

    private sealed class BlockingBodyStream : Stream
    {
        private readonly byte[]? _firstChunk;
        private bool _servedFirstChunk;
        private readonly TaskCompletionSource _blocked =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public BlockingBodyStream(string? firstChunk = null)
        {
            _firstChunk = firstChunk is null ? null : Encoding.UTF8.GetBytes(firstChunk);
        }

        public Task Blocked => _blocked.Task;

        public bool WasCancelled { get; private set; }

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

        public override int Read(byte[] buffer, int offset, int count) => throw new NotSupportedException();

        public override async ValueTask<int> ReadAsync(
            Memory<byte> buffer,
            CancellationToken cancellationToken = default)
        {
            if (_firstChunk is { } first && !_servedFirstChunk)
            {
                _servedFirstChunk = true;
                first.AsSpan().CopyTo(buffer.Span);
                return first.Length;
            }

            _blocked.TrySetResult();
            var completion = new TaskCompletionSource<int>(
                TaskCreationOptions.RunContinuationsAsynchronously);
            using var registration = cancellationToken.Register(() =>
            {
                WasCancelled = true;
                completion.TrySetCanceled(cancellationToken);
            });
            return await completion.Task.ConfigureAwait(false);
        }

        public override long Seek(long offset, SeekOrigin origin) => throw new NotSupportedException();

        public override void SetLength(long value) => throw new NotSupportedException();

        public override void Write(byte[] buffer, int offset, int count) => throw new NotSupportedException();
    }
}
