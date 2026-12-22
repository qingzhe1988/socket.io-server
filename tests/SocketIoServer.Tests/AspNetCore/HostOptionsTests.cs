using System.Collections.Concurrent;
using System.Globalization;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using SocketIo.Protocol.AspNetCore;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;
using Xunit;
using CoreSocketIoServer = SocketIo.Protocol.SocketIo.SocketIoServer;

namespace SocketIo.Protocol.Tests.AspNetCore;

[Trait("Category", "HostOptions")]
public sealed class HostOptionsTests
{
    private const string SecretHeaderMarker = "host-options-secret-header-marker";
    private const string SecretQueryMarker = "host-options-secret-query-marker";
    private const string SecretAuthMarker = "host-options-secret-auth-marker";

    private static readonly Lazy<JsonDocument> FixtureDocument = new(
        () => JsonDocument.Parse(
            File.ReadAllText(Path.Combine(FindRepoRoot(), "tests", "interop", "fixtures", "node-behavior.json"))));

    private static JsonElement CorsFixture =>
        FixtureDocument.Value.RootElement.GetProperty("socketIo").GetProperty("cors");

    private static JsonElement SocketIoOptionEffects =>
        FixtureDocument.Value.RootElement.GetProperty("socketIo").GetProperty("optionEffects");

    [Fact]
    public async Task Cors_DisabledDefaultAndOriginFalse_MatchFixtureOnHostPollingPath()
    {
        await AssertCorsHandshakeAndPreflightAsync(
            "disabledDefault",
            new SocketIoServerOptions());
        await AssertCorsHandshakeAndPreflightAsync(
            "originFalse",
            new SocketIoServerOptions
            {
                Cors = new SocketIoCorsOptions { Origin = false, Credentials = true },
            });
    }

    [Fact]
    public async Task Cors_WildcardWithCredentials_MatchesFixtureOnHostPollingPath()
    {
        await AssertCorsHandshakeAndPreflightAsync(
            "wildcardWithCredentials",
            new SocketIoServerOptions
            {
                Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
            });
    }

    [Fact]
    public async Task Cors_OriginArrayWithCredentials_AllowedAndDisallowedMatchFixtureOnHostPollingPath()
    {
        var fixture = CorsFixture.GetProperty("originArrayWithCredentials");
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = new[] { "https://a.example", "https://b.example" },
                Credentials = true,
            },
        };
        var server = CreateEchoServer(options);
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server);
            app.Run(context => WriteDownstreamAsync(context));
        });
        try
        {
            var allowedHandshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Origin", "https://a.example"));
            AssertFixtureResponse(fixture.GetProperty("allowedHandshake"), allowedHandshake);

            var disallowedHandshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Origin", "https://evil.example"));
            AssertFixtureResponse(fixture.GetProperty("disallowedHandshake"), disallowedHandshake);

            var allowedPreflight = await SendPreflightRawAsync(host, "https://a.example");
            AssertFixtureResponse(fixture.GetProperty("allowedPreflight"), allowedPreflight);

            var disallowedPreflight = await SendPreflightRawAsync(host, "https://evil.example");
            AssertFixtureResponse(fixture.GetProperty("disallowedPreflight"), disallowedPreflight);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Cors_StringOriginWithCustomMethodsAndAllowedHeaders_AppliesOnHostPollingPath()
    {
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = "https://fixed.example",
                Methods = new[] { "GET", "POST" },
                AllowedHeaders = new[] { "x-one", "x-two" },
            },
        };
        var server = CreateEchoServer(options);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            var handshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Origin", "https://other.example"));
            Assert.Equal(200, handshake.Status);
            Assert.Equal("https://fixed.example", handshake.Headers["access-control-allow-origin"]);
            Assert.Equal("Origin", handshake.Headers["vary"]);
            Assert.False(handshake.Headers.ContainsKey("access-control-allow-credentials"));

            var preflight = await SendPreflightRawAsync(host, "https://other.example");
            Assert.Equal(204, preflight.Status);
            Assert.Empty(preflight.Body);
            Assert.Equal("https://fixed.example", preflight.Headers["access-control-allow-origin"]);
            Assert.Equal("GET,POST", preflight.Headers["access-control-allow-methods"]);
            Assert.Equal("x-one,x-two", preflight.Headers["access-control-allow-headers"]);
            Assert.Equal("Origin", preflight.Headers["vary"]);
            Assert.False(preflight.Headers.ContainsKey("access-control-allow-credentials"));
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Cors_NonTargetPaths_NeverReceiveCorsHeadersForHandshakeOrPreflight()
    {
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
        };
        var server = CreateEchoServer(options);
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server);
            app.Run(context => WriteDownstreamAsync(context));
        });
        try
        {
            var otherHandshake = await SendRawHttpAsync(
                host,
                "GET",
                "/other?EIO=4&transport=polling",
                ("Origin", "https://client.example"));
            Assert.Equal(200, otherHandshake.Status);
            Assert.Equal("downstream", Encoding.UTF8.GetString(otherHandshake.Body));
            AssertNoCorsHeaders(otherHandshake);

            var otherPreflight = await SendRawHttpAsync(
                host,
                "OPTIONS",
                "/other?EIO=4&transport=polling",
                ("Origin", "https://client.example"),
                ("Access-Control-Request-Method", "GET"),
                ("Access-Control-Request-Headers", "x-custom"));
            Assert.Equal(200, otherPreflight.Status);
            Assert.Equal("downstream", Encoding.UTF8.GetString(otherPreflight.Body));
            AssertNoCorsHeaders(otherPreflight);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Cors_WebSocketUpgrade_MatchesNodeCorsHeaders_AndNeverBlocksOrigins()
    {
        var wildcardServer = CreateEchoServer(new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
        });
        try
        {
            await using var wildcardHost = await TestHttpHost.StartAsync(app => app.UseSocketIo(wildcardServer));
            foreach (var origin in new[] { "https://allowed.example", "https://evil.example" })
            {
                var accepted = await ReadRawUpgradeAsync(
                    wildcardHost,
                    "/socket.io/?EIO=4&transport=websocket",
                    ("Origin", origin));
                Assert.Equal(101, accepted.Status);
                Assert.Equal("*", accepted.Headers["access-control-allow-origin"]);
                Assert.Equal("true", accepted.Headers["access-control-allow-credentials"]);
                Assert.False(accepted.Headers.ContainsKey("vary"));
            }

            var rejected = await ReadRawUpgradeAsync(
                wildcardHost,
                "/socket.io/?EIO=3&transport=websocket",
                ("Origin", "https://allowed.example"));
            Assert.Equal(400, rejected.Status);
            Assert.StartsWith("text/html", rejected.Headers["content-type"], StringComparison.Ordinal);
            Assert.False(rejected.Headers.ContainsKey("access-control-allow-origin"));
            Assert.False(rejected.Headers.ContainsKey("access-control-allow-credentials"));
            Assert.False(rejected.Headers.ContainsKey("vary"));
        }
        finally
        {
            await wildcardServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }

        var arrayServer = CreateEchoServer(new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = new[] { "https://a.example" },
                Credentials = true,
            },
        });
        try
        {
            await using var arrayHost = await TestHttpHost.StartAsync(app => app.UseSocketIo(arrayServer));
            var allowed = await ReadRawUpgradeAsync(
                arrayHost,
                "/socket.io/?EIO=4&transport=websocket",
                ("Origin", "https://a.example"));
            Assert.Equal(101, allowed.Status);
            Assert.Equal("https://a.example", allowed.Headers["access-control-allow-origin"]);
            Assert.Equal("true", allowed.Headers["access-control-allow-credentials"]);
            Assert.Equal("Origin", allowed.Headers["vary"]);

            var disallowed = await ReadRawUpgradeAsync(
                arrayHost,
                "/socket.io/?EIO=4&transport=websocket",
                ("Origin", "https://evil.example"));
            Assert.Equal(101, disallowed.Status);
            Assert.False(disallowed.Headers.ContainsKey("access-control-allow-origin"));
            Assert.Equal("true", disallowed.Headers["access-control-allow-credentials"]);
            Assert.Equal("Origin", disallowed.Headers["vary"]);
        }
        finally
        {
            await arrayServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }

        var disabledServer = CreateEchoServer(new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = false, Credentials = true },
        });
        try
        {
            await using var disabledHost = await TestHttpHost.StartAsync(app => app.UseSocketIo(disabledServer));
            var disabled = await ReadRawUpgradeAsync(
                disabledHost,
                "/socket.io/?EIO=4&transport=websocket",
                ("Origin", "https://allowed.example"));
            Assert.Equal(101, disabled.Status);
            Assert.False(disabled.Headers.ContainsKey("access-control-allow-origin"));
            Assert.False(disabled.Headers.ContainsKey("access-control-allow-credentials"));
            Assert.False(disabled.Headers.ContainsKey("vary"));
        }
        finally
        {
            await disabledServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData(true, true)]
    [InlineData(true, false)]
    [InlineData(false, true)]
    [InlineData(false, false)]
    public async Task CompressionOptions_DoNotCompressWithoutAcceptEncoding_AndNegotiateWebSocketOnlyWhenEnabled(
        bool httpCompression,
        bool perMessageDeflate)
    {
        var options = new SocketIoServerOptions
        {
            HttpCompression = httpCompression,
            PerMessageDeflate = perMessageDeflate,
        };
        var server = CreateEchoServer(options, ackPadding: 4096);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            var handshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Origin", "https://client.example"));
            Assert.Equal(200, handshake.Status);
            Assert.False(handshake.Headers.ContainsKey("content-encoding"));
            var openBody = Encoding.UTF8.GetString(handshake.Body);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);
            using (var openDocument = JsonDocument.Parse(openBody[1..]))
            {
                var sid = openDocument.RootElement.GetProperty("sid").GetString()!;

                using (var connect = await SocketIoTestClient.PollingPostAsync(
                           host.Client,
                           "/socket.io/",
                           sid,
                           "40",
                           cts.Token))
                {
                    Assert.Equal(HttpStatusCode.OK, connect.StatusCode);
                }

                var connectAck = await SendRawHttpAsync(
                    host,
                    "GET",
                    $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}");
                Assert.Equal(200, connectAck.Status);
                Assert.False(connectAck.Headers.ContainsKey("content-encoding"));
                Assert.StartsWith("40", Encoding.UTF8.GetString(connectAck.Body), StringComparison.Ordinal);

                using (var eventPost = await SocketIoTestClient.PollingPostAsync(
                           host.Client,
                           "/socket.io/",
                           sid,
                           "421[\"ping\"]",
                           cts.Token))
                {
                    Assert.Equal(HttpStatusCode.OK, eventPost.StatusCode);
                }

                var largeAck = await SendRawHttpAsync(
                    host,
                    "GET",
                    $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}");
                Assert.Equal(200, largeAck.Status);
                Assert.False(largeAck.Headers.ContainsKey("content-encoding"));
                Assert.NotEqual(0x1f, largeAck.Body[0]);
                var largeAckText = Encoding.UTF8.GetString(largeAck.Body);
                Assert.Contains("pong:", largeAckText, StringComparison.Ordinal);
                Assert.Contains(new string('x', 4096), largeAckText, StringComparison.Ordinal);
            }

            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"ws\"]", cts.Token);
            var wsAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:ws", wsAck, StringComparison.Ordinal);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);

            var offeredCompression = await ReadRawUpgradeAsync(
                host,
                "/socket.io/?EIO=4&transport=websocket",
                ("Sec-WebSocket-Extensions", "permessage-deflate"));
            Assert.Equal(101, offeredCompression.Status);
            if (perMessageDeflate)
            {
                Assert.True(offeredCompression.Headers.TryGetValue("sec-websocket-extensions", out var extensions));
                Assert.Contains("permessage-deflate", extensions, StringComparison.OrdinalIgnoreCase);
            }
            else
            {
                Assert.False(offeredCompression.Headers.ContainsKey("sec-websocket-extensions"));
            }
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task CompressionOptions_CompressPollingGzipDeflateAndWebSocketWhenEnabled()
    {
        var options = new SocketIoServerOptions
        {
            HttpCompression = true,
            PerMessageDeflate = true,
        };
        var server = CreateEchoServer(options, ackPadding: 4096);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            var handshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Accept-Encoding", "gzip, deflate"));
            Assert.Equal(200, handshake.Status);
            Assert.False(handshake.Headers.ContainsKey("content-encoding"));
            var sid = JsonDocument.Parse(Encoding.UTF8.GetString(handshake.Body)[1..])
                .RootElement.GetProperty("sid").GetString()!;

            using (var connect = await SocketIoTestClient.PollingPostAsync(host.Client, "/socket.io/", sid, "40", cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connect.StatusCode);
            }

            var connectAck = await SendRawHttpAsync(
                host,
                "GET",
                $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}");
            Assert.Equal(200, connectAck.Status);
            Assert.False(connectAck.Headers.ContainsKey("content-encoding"));
            Assert.StartsWith("40", Encoding.UTF8.GetString(connectAck.Body), StringComparison.Ordinal);

            using (var ping = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/socket.io/",
                       sid,
                       "421[\"ping\"]",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, ping.StatusCode);
            }

            var gzip = await SendRawHttpAsync(
                host,
                "GET",
                $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}",
                ("Accept-Encoding", "gzip"));
            Assert.Equal(200, gzip.Status);
            Assert.Equal("gzip", gzip.Headers["content-encoding"]);
            Assert.Contains("Accept-Encoding", gzip.Headers["vary"], StringComparison.OrdinalIgnoreCase);
            Assert.NotEmpty(gzip.Body);
            Assert.True(gzip.Body.Length < 4096);
            string gzipText;
            using (var input = new MemoryStream(gzip.Body))
            using (var decompressor = new System.IO.Compression.GZipStream(input, System.IO.Compression.CompressionMode.Decompress))
            using (var output = new MemoryStream())
            {
                decompressor.CopyTo(output);
                gzipText = Encoding.UTF8.GetString(output.ToArray());
            }

            Assert.Contains("pong:", gzipText, StringComparison.Ordinal);
            Assert.Contains(new string('x', 4096), gzipText, StringComparison.Ordinal);

            using (var ping2 = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/socket.io/",
                       sid,
                       "422[\"ping\"]",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, ping2.StatusCode);
            }

            var deflate = await SendRawHttpAsync(
                host,
                "GET",
                $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}",
                ("Accept-Encoding", "deflate"));
            Assert.Equal(200, deflate.Status);
            Assert.Equal("deflate", deflate.Headers["content-encoding"]);
            string deflateText;
            using (var input = new MemoryStream(deflate.Body))
            using (var decompressor = new System.IO.Compression.ZLibStream(input, System.IO.Compression.CompressionMode.Decompress))
            using (var output = new MemoryStream())
            {
                decompressor.CopyTo(output);
                deflateText = Encoding.UTF8.GetString(output.ToArray());
            }

            Assert.Contains("pong:", deflateText, StringComparison.Ordinal);
            Assert.Contains(new string('x', 4096), deflateText, StringComparison.Ordinal);

            using var webSocket = new ClientWebSocket();
            webSocket.Options.DangerousDeflateOptions = new WebSocketDeflateOptions();
            await webSocket.ConnectAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            var openPacket = await SocketIoTestClient.ReceiveTextAsync(webSocket, cts.Token);
            Assert.StartsWith("0", openPacket, StringComparison.Ordinal);
            await SocketIoTestClient.SendTextAsync(webSocket, "40{}", cts.Token);
            var connectAckWs = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("40", StringComparison.Ordinal),
                cts.Token);
            Assert.StartsWith("40", connectAckWs, StringComparison.Ordinal);
            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"ws\"]", cts.Token);
            var wsAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:ws", wsAck, StringComparison.Ordinal);
            Assert.Contains(new string('x', 4096), wsAck, StringComparison.Ordinal);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task AllowRequest_RejectsPollingAndUpgrade_AndRunsOnceForAllowedWebSocket()
    {
        var calls = 0;
        var options = new SocketIoServerOptions
        {
            AllowRequest = request =>
            {
                Interlocked.Increment(ref calls);
                return request.Query.TryGetValue("deny", out var deny) && deny == "1"
                    ? EngineIoHandshakeError.Forbidden("deny-hook")
                    : null;
            },
        };
        var server = CreateEchoServer(options);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            var deniedPolling = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling&deny=1");
            Assert.Equal(403, deniedPolling.Status);
            Assert.Contains("deny-hook", Encoding.UTF8.GetString(deniedPolling.Body));
            Assert.Equal(1, Volatile.Read(ref calls));

            var deniedUpgrade = await ReadRawUpgradeAsync(
                host,
                "/socket.io/?EIO=4&transport=websocket&deny=1");
            Assert.Equal(400, deniedUpgrade.Status);
            Assert.Equal(2, Volatile.Read(ref calls));

            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket&allow=1"),
                cts.Token);
            Assert.Equal(3, Volatile.Read(ref calls));
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task CookieFalseAndServeClientFalse_AreAcceptedNoOps_NoCookieAndNoClientAssetServing()
    {
        var options = new SocketIoServerOptions
        {
            Cookie = false,
            ServeClient = false,
        };
        var server = CreateEchoServer(options);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            var handshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Origin", "https://client.example"));
            Assert.Equal(200, handshake.Status);
            Assert.False(handshake.Headers.ContainsKey("set-cookie"));
            Assert.StartsWith("0", Encoding.UTF8.GetString(handshake.Body), StringComparison.Ordinal);

            var clientAsset = await SendRawHttpAsync(host, "GET", "/socket.io/socket.io.js");
            var serveClientFixture = SocketIoOptionEffects.GetProperty("serveClient");
            Assert.Equal(serveClientFixture.GetProperty("falseStatus").GetInt32(), clientAsset.Status);
            Assert.Equal(
                serveClientFixture.GetProperty("falseBody").GetString(),
                Encoding.UTF8.GetString(clientAsset.Body));
            Assert.Equal("application/json", clientAsset.Headers["content-type"]);
            Assert.False(clientAsset.Headers.ContainsKey("set-cookie"));
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public void CookieTrueAndServeClientTrue_AreRejectedWithClearValidationErrors()
    {
        var cookie = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { Cookie = true });
        Assert.Equal("Cookie", cookie.ParamName);
        Assert.Contains("Cookie=true", cookie.Message, StringComparison.Ordinal);
        Assert.Contains("not supported", cookie.Message, StringComparison.OrdinalIgnoreCase);

        var serveClient = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { ServeClient = true });
        Assert.Equal("ServeClient", serveClient.ParamName);
        Assert.Contains("ServeClient=true", serveClient.Message, StringComparison.Ordinal);
        Assert.Contains("not supported", serveClient.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void InvalidOptionValues_ThrowClearConfigurationErrors()
    {
        var corsOrigin = Assert.Throws<ArgumentException>(() => new SocketIoCorsOptions { Origin = true });
        Assert.Equal("Origin", corsOrigin.ParamName);
        Assert.Contains("Origin", corsOrigin.Message, StringComparison.Ordinal);

        var corsMethods = Assert.Throws<ArgumentException>(
            () => new SocketIoCorsOptions { Methods = Array.Empty<string>() });
        Assert.Equal("Methods", corsMethods.ParamName);

        var corsHeaders = Assert.Throws<ArgumentException>(
            () => new SocketIoCorsOptions { AllowedHeaders = new[] { "x-ok", "" } });
        Assert.Equal("AllowedHeaders", corsHeaders.ParamName);

        var path = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { Path = "relative" });
        Assert.Equal("Path", path.ParamName);

        var buffer = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { MaxHttpBufferSize = 0 });
        Assert.Equal("MaxHttpBufferSize", buffer.ParamName);
    }

    [Fact]
    public async Task DiagnosticsAndEngineEvents_ObserveInvalidHandshakes_WithCodeAndMessage_AndNeverLogSecrets()
    {
        var diagnostics = new HostDiagnostics();
        var options = new SocketIoServerOptions { Diagnostics = diagnostics };
        var server = CreateEchoServer(options);
        var errors = new ConcurrentQueue<(int Code, string Message, bool IsUpgrade, string? ContextText)>();
        server.Engine.ConnectionError += args =>
        {
            var contextText = string.Join(
                "|",
                args.Error.Context.Select(pair => $"{pair.Key}={pair.Value}"));
            errors.Enqueue((args.CodeValue, args.Message, args.IsUpgrade, contextText));
        };
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            await AssertInvalidRequestAsync(
                host,
                HttpMethod.Get,
                $"/socket.io/?EIO=4&transport=unknown&token={SecretQueryMarker}",
                cts.Token,
                HttpStatusCode.BadRequest);
            await AssertInvalidRequestAsync(
                host,
                HttpMethod.Get,
                $"/socket.io/?EIO=3&transport=polling&auth={SecretQueryMarker}",
                cts.Token,
                HttpStatusCode.BadRequest);
            await AssertInvalidRequestAsync(
                host,
                HttpMethod.Get,
                "/socket.io/?EIO=4&transport=polling&sid=missing-sid",
                cts.Token,
                HttpStatusCode.BadRequest);
            await AssertInvalidRequestAsync(
                host,
                HttpMethod.Options,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token,
                HttpStatusCode.BadRequest);

            using (var upgradeRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       $"/socket.io/?EIO=3&transport=websocket&auth={SecretQueryMarker}"))
            {
                upgradeRequest.Headers.TryAddWithoutValidation("Connection", "Upgrade");
                upgradeRequest.Headers.TryAddWithoutValidation("Upgrade", "websocket");
                upgradeRequest.Headers.TryAddWithoutValidation("Authorization", "Bearer " + SecretHeaderMarker);
                upgradeRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                using var upgradeResponse = await host.Client.SendAsync(upgradeRequest, cts.Token);
                Assert.Equal(HttpStatusCode.BadRequest, upgradeResponse.StatusCode);
            }

            var expected = new[]
            {
                (0, "Transport unknown", false),
                (5, "Unsupported protocol version", false),
                (1, "Session ID unknown", false),
                (2, "Bad handshake method", false),
                (5, "Unsupported protocol version", true),
            };
            Assert.Equal(expected.Length, errors.Count);
            foreach (var item in expected)
            {
                Assert.Contains(errors, error => (error.Code, error.Message, error.IsUpgrade) == item);
            }

            Assert.Equal(expected.Length, diagnostics.ConnectionErrors.Count);
            foreach (var item in expected)
            {
                Assert.Contains(
                    diagnostics.ConnectionErrors,
                    error => error.Code == item.Item1 && error.Message == item.Item2 && !string.IsNullOrEmpty(error.RemoteAddress));
            }

            Assert.Empty(diagnostics.Opened);
            Assert.Empty(diagnostics.Connected);
            Assert.Equal(0, server.Engine.ClientsCount);
            AssertNoSecretMarkers(diagnostics);
            Assert.DoesNotContain(
                SecretQueryMarker,
                string.Join("\n", errors.Select(error => error.ContextText ?? string.Empty)),
                StringComparison.Ordinal);
            Assert.DoesNotContain(
                SecretHeaderMarker,
                string.Join("\n", errors.Select(error => error.ContextText ?? string.Empty)),
                StringComparison.Ordinal);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task DiagnosticsAndEngineEvents_ObservePollingConnectDisconnectAndClientsCount_WithoutSecrets()
    {
        var diagnostics = new HostDiagnostics();
        var options = new SocketIoServerOptions { Diagnostics = diagnostics };
        var server = CreateEchoServer(options);
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        var disconnected = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var engineOpened = new TaskCompletionSource<(string Sid, string Transport)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var engineClosed = new TaskCompletionSource<(string Sid, string Reason)>(TaskCreationOptions.RunContinuationsAsynchronously);

        server.OnConnection(socket =>
        {
            socket.On("disconnect", context =>
            {
                disconnected.TrySetResult(context.Args.Length > 0 ? context.Args[0] as string ?? string.Empty : string.Empty);
                return Task.CompletedTask;
            });
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });
        server.Engine.ConnectionOpened += connection =>
            engineOpened.TrySetResult((connection.Sid, connection.TransportName));
        server.Engine.ConnectionClosed += (connection, reason, _) =>
            engineClosed.TrySetResult((connection.Sid, reason));

        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var handshakeRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       $"/socket.io/?EIO=4&transport=polling&token={SecretQueryMarker}"))
            {
                handshakeRequest.Headers.TryAddWithoutValidation(
                    "Authorization",
                    "Bearer " + SecretHeaderMarker);
                handshakeRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                using var handshake = await host.Client.SendAsync(handshakeRequest, cts.Token);
                var openBody = await handshake.Content.ReadAsStringAsync(cts.Token);
                Assert.Equal(HttpStatusCode.OK, handshake.StatusCode);
                Assert.StartsWith("0", openBody, StringComparison.Ordinal);
                using var openDocument = JsonDocument.Parse(openBody[1..]);
                var sid = openDocument.RootElement.GetProperty("sid").GetString()!;

                var openedInfo = await engineOpened.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
                Assert.Equal(sid, openedInfo.Sid);
                Assert.Equal("polling", openedInfo.Transport);
                Assert.Contains((sid, "polling"), diagnostics.Opened);
                Assert.Equal(1, server.Engine.ClientsCount);

                using (var connect = await SocketIoTestClient.PollingPostAsync(
                           host.Client,
                           "/socket.io/",
                           sid,
                           "40{\"token\":\"" + SecretAuthMarker + "\"}",
                           cts.Token))
                {
                    Assert.Equal(HttpStatusCode.OK, connect.StatusCode);
                }

                var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
                Assert.Equal(SecretAuthMarker, socket.Handshake.Auth["token"]!.GetValue<string>());
                Assert.Equal("Bearer " + SecretHeaderMarker, socket.Handshake.Headers["authorization"]);
                Assert.Contains(("/", socket.Id), diagnostics.Connected);
                Assert.Equal(1, server.Engine.ClientsCount);

                using (var disconnect = await SocketIoTestClient.PollingPostAsync(
                           host.Client,
                           "/socket.io/",
                           sid,
                           "41",
                           cts.Token))
                {
                    Assert.Equal(HttpStatusCode.OK, disconnect.StatusCode);
                }

                var disconnectReason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
                Assert.Equal("client namespace disconnect", disconnectReason);
                Assert.Contains(("/", socket.Id, "client namespace disconnect"), diagnostics.Disconnected);
                Assert.Equal(1, server.Engine.ClientsCount);

                using (var engineClose = await SocketIoTestClient.PollingPostAsync(
                           host.Client,
                           "/socket.io/",
                           sid,
                           "1",
                           cts.Token))
                {
                    Assert.Equal(HttpStatusCode.OK, engineClose.StatusCode);
                }

                var closedInfo = await engineClosed.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
                Assert.Equal(sid, closedInfo.Sid);
                Assert.Equal("transport close", closedInfo.Reason);
                Assert.Contains((sid, "transport close"), diagnostics.Closed);
                Assert.Equal(0, server.Engine.ClientsCount);
            }

            AssertNoSecretMarkers(diagnostics);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task DiagnosticsAndEngineEvents_ObserveWebSocketConnectDisconnectAndClientsCount_WithoutSecrets()
    {
        var diagnostics = new HostDiagnostics();
        var options = new SocketIoServerOptions { Diagnostics = diagnostics };
        var server = CreateEchoServer(options);
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        var disconnected = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var engineOpened = new TaskCompletionSource<(string Sid, string Transport)>(TaskCreationOptions.RunContinuationsAsynchronously);
        var engineClosed = new TaskCompletionSource<(string Sid, string Reason)>(TaskCreationOptions.RunContinuationsAsynchronously);

        server.OnConnection(socket =>
        {
            socket.On("disconnect", context =>
            {
                disconnected.TrySetResult(context.Args.Length > 0 ? context.Args[0] as string ?? string.Empty : string.Empty);
                return Task.CompletedTask;
            });
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });
        server.Engine.ConnectionOpened += connection =>
            engineOpened.TrySetResult((connection.Sid, connection.TransportName));
        server.Engine.ConnectionClosed += (connection, reason, _) =>
            engineClosed.TrySetResult((connection.Sid, reason));

        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token,
                $"{{\"token\":\"{SecretAuthMarker}\"}}");

            var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            var openedInfo = await engineOpened.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.Equal("websocket", openedInfo.Transport);
            Assert.Equal(SecretAuthMarker, socket.Handshake.Auth["token"]!.GetValue<string>());
            Assert.Contains((openedInfo.Sid, "websocket"), diagnostics.Opened);
            Assert.Contains(("/", socket.Id), diagnostics.Connected);
            Assert.Equal(1, server.Engine.ClientsCount);

            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);

            var closedInfo = await engineClosed.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            var disconnectReason = await disconnected.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.Equal(openedInfo.Sid, closedInfo.Sid);
            Assert.Equal("transport close", closedInfo.Reason);
            Assert.Equal("transport close", disconnectReason);
            Assert.Contains((openedInfo.Sid, "transport close"), diagnostics.Closed);
            Assert.Contains(("/", socket.Id, "transport close"), diagnostics.Disconnected);
            Assert.Equal(0, server.Engine.ClientsCount);
            AssertNoSecretMarkers(diagnostics);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static async Task AssertCorsHandshakeAndPreflightAsync(
        string fixtureName,
        SocketIoServerOptions options)
    {
        var fixture = CorsFixture.GetProperty(fixtureName);
        var server = CreateEchoServer(options);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            var handshake = await SendRawHttpAsync(
                host,
                "GET",
                "/socket.io/?EIO=4&transport=polling",
                ("Origin", "https://client.example"));
            AssertFixtureResponse(fixture.GetProperty("handshake"), handshake);

            var preflight = await SendPreflightRawAsync(host, "https://client.example");
            AssertFixtureResponse(fixture.GetProperty("preflight"), preflight);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static async Task AssertInvalidRequestAsync(
        TestHttpHost host,
        HttpMethod method,
        string pathAndQuery,
        CancellationToken cancellationToken,
        HttpStatusCode expectedStatus)
    {
        using var request = new HttpRequestMessage(method, pathAndQuery);
        request.Headers.TryAddWithoutValidation("Authorization", "Bearer " + SecretHeaderMarker);
        request.Headers.TryAddWithoutValidation("Origin", "https://client.example");
        using var response = await host.Client.SendAsync(request, cancellationToken);
        Assert.Equal(expectedStatus, response.StatusCode);
    }

    private static async Task<RawHttpResponse> SendPreflightRawAsync(TestHttpHost host, string origin)
    {
        return await SendRawHttpAsync(
            host,
            "OPTIONS",
            "/socket.io/?EIO=4&transport=polling",
            ("Origin", origin),
            ("Access-Control-Request-Method", "GET"),
            ("Access-Control-Request-Headers", "x-custom"));
    }

    private static void AssertFixtureResponse(JsonElement expected, RawHttpResponse actual)
    {
        Assert.Equal(expected.GetProperty("status").GetInt32(), actual.Status);
        AssertHeadersEqual(FixtureHeaders(expected.GetProperty("headers")), CorsHeaderSubset(actual.Headers));

        if (!expected.TryGetProperty("body", out var expectedBody))
        {
            return;
        }

        if (expectedBody.ValueKind == JsonValueKind.Null)
        {
            Assert.Empty(actual.Body);
            return;
        }

        using var document = JsonDocument.Parse(actual.Body);
        foreach (var property in expectedBody.EnumerateObject())
        {
            Assert.True(document.RootElement.TryGetProperty(property.Name, out var actualValue));
            if (property.Value.ValueKind == JsonValueKind.Number)
            {
                Assert.Equal(property.Value.GetInt32(), actualValue.GetInt32());
            }
            else
            {
                Assert.Equal(property.Value.GetString(), actualValue.GetString());
            }
        }
    }

    private static Dictionary<string, string> FixtureHeaders(JsonElement headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var property in headers.EnumerateObject())
        {
            result[property.Name.ToLowerInvariant()] = property.Value.GetString()!;
        }

        return result;
    }

    private static Dictionary<string, string> CorsHeaderSubset(Dictionary<string, string> headers)
    {
        var result = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var pair in headers)
        {
            if (pair.Key.StartsWith("access-control-", StringComparison.OrdinalIgnoreCase)
                || string.Equals(pair.Key, "vary", StringComparison.OrdinalIgnoreCase)
                || string.Equals(pair.Key, "content-type", StringComparison.OrdinalIgnoreCase))
            {
                result[pair.Key.ToLowerInvariant()] = pair.Value;
            }
        }

        return result;
    }

    private static void AssertHeadersEqual(
        IReadOnlyDictionary<string, string> expected,
        IReadOnlyDictionary<string, string> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        foreach (var pair in expected)
        {
            Assert.True(
                actual.TryGetValue(pair.Key, out var actualValue),
                $"Missing header '{pair.Key}'. Actual headers: {string.Join(", ", actual.Select(x => $"{x.Key}={x.Value}"))}");
            Assert.Equal(pair.Value, actualValue);
        }
    }

    private static void AssertNoCorsHeaders(RawHttpResponse response)
    {
        foreach (var key in response.Headers.Keys)
        {
            Assert.False(
                key.StartsWith("access-control-", StringComparison.OrdinalIgnoreCase),
                $"Unexpected CORS header '{key}' on non-target path.");
            Assert.False(
                string.Equals(key, "vary", StringComparison.OrdinalIgnoreCase),
                "Unexpected Vary header on non-target path.");
        }
    }

    private static void AssertNoSecretMarkers(HostDiagnostics diagnostics)
    {
        var joined = string.Join("\n", diagnostics.AllValues);
        Assert.DoesNotContain(SecretHeaderMarker, joined, StringComparison.Ordinal);
        Assert.DoesNotContain(SecretQueryMarker, joined, StringComparison.Ordinal);
        Assert.DoesNotContain(SecretAuthMarker, joined, StringComparison.Ordinal);
    }

    private static async Task WriteDownstreamAsync(HttpContext context)
    {
        context.Response.StatusCode = 200;
        context.Response.ContentType = "text/plain";
        await context.Response.WriteAsync("downstream", context.RequestAborted);
    }

    private static async Task<RawHttpResponse> SendRawHttpAsync(
        TestHttpHost host,
        string method,
        string pathAndQuery,
        params (string Name, string Value)[] headers)
    {
        var builder = new StringBuilder();
        builder.Append(method).Append(' ').Append(pathAndQuery).Append(" HTTP/1.1\r\n");
        builder.Append("Host: 127.0.0.1:").Append(host.Port).Append("\r\n");
        builder.Append("Connection: close\r\n");
        foreach (var header in headers)
        {
            builder.Append(header.Name).Append(": ").Append(header.Value).Append("\r\n");
        }

        builder.Append("\r\n");
        return await SendRawRequestAsync(host.Port, builder.ToString());
    }

    private static async Task<(int Status, Dictionary<string, string> Headers)> ReadRawUpgradeAsync(
        TestHttpHost host,
        string pathAndQuery,
        params (string Name, string Value)[] headers)
    {
        var builder = new StringBuilder();
        builder.Append("GET ").Append(pathAndQuery).Append(" HTTP/1.1\r\n");
        builder.Append("Host: 127.0.0.1:").Append(host.Port).Append("\r\n");
        builder.Append("Connection: Upgrade\r\n");
        builder.Append("Upgrade: websocket\r\n");
        builder.Append("Sec-WebSocket-Version: 13\r\n");
        builder.Append("Sec-WebSocket-Key: dGhlIHNhbXBsZSBub25jZQ==\r\n");
        foreach (var header in headers)
        {
            builder.Append(header.Name).Append(": ").Append(header.Value).Append("\r\n");
        }

        builder.Append("\r\n");
        var block = await host.ReadResponseHeaderBlockAsync(builder.ToString());
        return ParseHeaderBlock(block);
    }

    private static async Task<RawHttpResponse> SendRawRequestAsync(int port, string rawRequest)
    {
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, port, cts.Token);
        await using var stream = tcp.GetStream();
        var requestBytes = Encoding.ASCII.GetBytes(rawRequest);
        await stream.WriteAsync(requestBytes, cts.Token);
        await stream.FlushAsync(cts.Token);

        var buffer = new byte[8192];
        var collected = new MemoryStream();
        var headerEnd = -1;
        while (headerEnd < 0)
        {
            var read = await stream.ReadAsync(buffer, cts.Token);
            if (read == 0)
            {
                break;
            }

            collected.Write(buffer, 0, read);
            headerEnd = FindHeaderEnd(collected.GetBuffer(), (int)collected.Length);
        }

        var all = collected.ToArray();
        if (headerEnd < 0)
        {
            headerEnd = all.Length;
        }

        var headerText = Encoding.ASCII.GetString(all, 0, headerEnd);
        var (status, headers) = ParseHeaderBlock(headerText);
        var bodyStart = Math.Min(headerEnd, all.Length);
        var body = all[bodyStart..];

        if (status is 204 or 304 || (status >= 100 && status < 200))
        {
            return new RawHttpResponse(status, headers, Array.Empty<byte>());
        }

        if (headers.TryGetValue("content-length", out var contentLengthText)
            && int.TryParse(contentLengthText, NumberStyles.None, CultureInfo.InvariantCulture, out var contentLength))
        {
            while (body.Length < contentLength)
            {
                var read = await stream.ReadAsync(buffer, cts.Token);
                if (read == 0)
                {
                    break;
                }

                var merged = new byte[body.Length + read];
                body.CopyTo(merged, 0);
                buffer.AsSpan(0, read).CopyTo(merged.AsSpan(body.Length));
                body = merged;
            }

            return new RawHttpResponse(status, headers, body[..Math.Min(body.Length, contentLength)]);
        }

        while (true)
        {
            var read = await stream.ReadAsync(buffer, cts.Token);
            if (read == 0)
            {
                break;
            }

            var merged = new byte[body.Length + read];
            body.CopyTo(merged, 0);
            buffer.AsSpan(0, read).CopyTo(merged.AsSpan(body.Length));
            body = merged;
        }

        if (headers.TryGetValue("transfer-encoding", out var transferEncoding)
            && transferEncoding.Contains("chunked", StringComparison.OrdinalIgnoreCase))
        {
            body = DecodeChunked(body);
        }

        return new RawHttpResponse(status, headers, body);
    }

    private static byte[] DecodeChunked(byte[] body)
    {
        using var decoded = new MemoryStream();
        var index = 0;
        while (index < body.Length)
        {
            var lineEnd = -1;
            for (var i = index; i + 1 < body.Length; i++)
            {
                if (body[i] == (byte)'\r' && body[i + 1] == (byte)'\n')
                {
                    lineEnd = i;
                    break;
                }
            }

            if (lineEnd < 0)
            {
                break;
            }

            var sizeLine = Encoding.ASCII.GetString(body, index, lineEnd - index);
            var semicolon = sizeLine.IndexOf(';');
            if (semicolon >= 0)
            {
                sizeLine = sizeLine[..semicolon];
            }

            var size = int.Parse(sizeLine.Trim(), NumberStyles.HexNumber, CultureInfo.InvariantCulture);
            index = lineEnd + 2;
            if (size == 0)
            {
                break;
            }

            var copyLength = Math.Min(size, body.Length - index);
            decoded.Write(body, index, copyLength);
            index += size + 2;
        }

        return decoded.ToArray();
    }

    private static (int Status, Dictionary<string, string> Headers) ParseHeaderBlock(string block)
    {
        var headerEnd = block.IndexOf("\r\n\r\n", StringComparison.Ordinal);
        var headerOnly = headerEnd >= 0 ? block[..headerEnd] : block;
        var lines = headerOnly.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        Assert.NotEmpty(lines);
        var statusParts = lines[0].Split(' ', StringSplitOptions.RemoveEmptyEntries);
        var status = int.Parse(statusParts[1], CultureInfo.InvariantCulture);
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 1; i < lines.Length; i++)
        {
            var line = lines[i];
            var colon = line.IndexOf(':');
            if (colon <= 0)
            {
                continue;
            }

            var name = line[..colon].Trim().ToLowerInvariant();
            var value = line[(colon + 1)..].Trim();
            if (headers.TryGetValue(name, out var existing))
            {
                headers[name] = existing + ", " + value;
            }
            else
            {
                headers[name] = value;
            }
        }

        return (status, headers);
    }

    private static int FindHeaderEnd(byte[] data, int length)
    {
        for (var i = 3; i < length; i++)
        {
            if (data[i - 3] == (byte)'\r'
                && data[i - 2] == (byte)'\n'
                && data[i - 1] == (byte)'\r'
                && data[i] == (byte)'\n')
            {
                return i + 1;
            }
        }

        return -1;
    }

    private static CoreSocketIoServer CreateEchoServer(
        SocketIoServerOptions options,
        string prefix = "pong",
        int ackPadding = 0)
    {
        var server = new CoreSocketIoServer(options);
        server.OnConnection(socket =>
        {
            socket.On("ping", context =>
            {
                if (context.Ack is null)
                {
                    return Task.CompletedTask;
                }

                var arg = string.Empty;
                if (context.Args.Length > 0 && context.Args[0] is string text)
                {
                    arg = text;
                }

                var payload = ackPadding > 0
                    ? $"{prefix}:{arg}{new string('x', ackPadding)}"
                    : $"{prefix}:{arg}";
                return context.Ack(new object?[] { payload });
            });
            return Task.CompletedTask;
        });
        return server;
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

    private sealed record RawHttpResponse(int Status, Dictionary<string, string> Headers, byte[] Body);

    private sealed class HostDiagnostics : ISocketIoDiagnostics
    {
        public ConcurrentQueue<(string RemoteAddress, int Code, string Message)> ConnectionErrors { get; } = new();

        public ConcurrentQueue<(string Sid, string Transport)> Opened { get; } = new();

        public ConcurrentQueue<(string Sid, string? Reason)> Closed { get; } = new();

        public ConcurrentQueue<(string Namespace, string SocketId)> Connected { get; } = new();

        public ConcurrentQueue<(string Namespace, string SocketId, string? Reason)> Disconnected { get; } = new();

        public ConcurrentQueue<string> AllValues { get; } = new();

        public void ConnectionOpened(string sid, string transport)
        {
            Opened.Enqueue((sid, transport));
            Record(sid, transport);
        }

        public void ConnectionClosed(string sid, string? reason)
        {
            Closed.Enqueue((sid, reason));
            Record(sid, reason);
        }

        public void PacketReceived(string sid, string packetType)
        {
            Record(sid, packetType);
        }

        public void PacketSent(string sid, string packetType)
        {
            Record(sid, packetType);
        }

        public void ConnectionError(string remoteAddress, int code, string message)
        {
            ConnectionErrors.Enqueue((remoteAddress, code, message));
            Record(remoteAddress, code.ToString(CultureInfo.InvariantCulture), message);
        }

        public void SocketConnected(string namespaceName, string socketId)
        {
            Connected.Enqueue((namespaceName, socketId));
            Record(namespaceName, socketId);
        }

        public void SocketDisconnected(string namespaceName, string socketId, string? reason)
        {
            Disconnected.Enqueue((namespaceName, socketId, reason));
            Record(namespaceName, socketId, reason);
        }

        public void AckTimeout(string scope)
        {
            Record(scope);
        }

        private void Record(params string?[] values)
        {
            foreach (var value in values)
            {
                if (value is not null)
                {
                    AllValues.Enqueue(value);
                }
            }
        }
    }
}
