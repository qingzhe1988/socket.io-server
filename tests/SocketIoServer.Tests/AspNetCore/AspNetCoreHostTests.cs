using System.Net;
using System.Net.Http;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Queeny.Registry.Protocol.AspNetCore;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;
using CoreSocketIoServer = Queeny.Registry.Protocol.SocketIo.SocketIoServer;

namespace Queeny.Registry.Protocol.Tests.AspNetCore;

[Trait("Category", "AspNetCoreHost")]
public sealed class AspNetCoreHostTests
{
    [Theory]
    [InlineData("/", "/")]
    [InlineData("/SDTU", "/SDTU/")]
    [InlineData("/socket.io", "/socket.io/")]
    [InlineData("/socket-tunnel", "/socket-tunnel/")]
    [InlineData("/socket", "/socket/")]
    public async Task PollingAndWebSocket_HandshakeAndEventExchange_WorkOnConfiguredPaths(
        string configuredPath,
        string requestPath)
    {
        var server = CreateEchoServer(configuredPath, "pong");
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            // Polling handshake, Socket.IO CONNECT, event + ack.
            var (sid, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                requestPath + "?EIO=4&transport=polling&t=1",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);

            using (var connectResponse = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       requestPath,
                       sid,
                       "40{\"token\":\"path\"}",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connectResponse.StatusCode);
                Assert.Equal("ok", await connectResponse.Content.ReadAsStringAsync(cts.Token));
            }

            var connectAck = await SocketIoTestClient.PollingGetTextAsync(host.Client, requestPath, sid, cts.Token);
            Assert.StartsWith("40", connectAck, StringComparison.Ordinal);

            using (var eventResponse = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       requestPath,
                       sid,
                       "421[\"ping\",\"hi\"]",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, eventResponse.StatusCode);
                Assert.Equal("ok", await eventResponse.Content.ReadAsStringAsync(cts.Token));
            }

            var ack = await SocketIoTestClient.PollingGetTextAsync(host.Client, requestPath, sid, cts.Token);
            Assert.Contains("431[", ack, StringComparison.Ordinal);
            Assert.Contains("pong:hi", ack, StringComparison.Ordinal);

            using (var closeResponse = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       requestPath,
                       sid,
                       "1",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, closeResponse.StatusCode);
            }

            // WebSocket upgrade handshake, Socket.IO CONNECT, event + ack.
            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri(requestPath + "?EIO=4&transport=websocket&t=2"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"ws\"]", cts.Token);
            var wsAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:ws", wsAck, StringComparison.Ordinal);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Theory]
    [InlineData("/socket.io/", "/socket.io")]
    [InlineData("/SDTU/", "/SDTU")]
    [InlineData("/socket/", "/SOCKET/")]
    [InlineData("/socket/", "/socket-tunnel/")]
    public async Task NonMatchingPaths_PassThroughToDownstream_WithoutValidationCorsOrSessions(
        string configuredPath,
        string requestPath)
    {
        var server = CreateEchoServer(configuredPath, "pong", cors: new SocketIoCorsOptions { Origin = "*" });
        var errors = 0;
        server.Engine.ConnectionError += _ => Interlocked.Increment(ref errors);
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server);
            app.Run(async context =>
            {
                context.Response.StatusCode = 200;
                context.Response.ContentType = "text/plain";
                await context.Response.WriteAsync("downstream:" + context.Request.Path, context.RequestAborted);
            });
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            var request = new HttpRequestMessage(HttpMethod.Get, requestPath + "?EIO=4&transport=polling");
            request.Headers.TryAddWithoutValidation("Origin", "https://client.example");
            using var response = await host.Client.SendAsync(request, cts.Token);
            var body = await response.Content.ReadAsStringAsync(cts.Token);

            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("downstream:" + requestPath, body);
            Assert.False(response.Headers.Contains("Access-Control-Allow-Origin"));
            Assert.Equal(0, server.Engine.ClientsCount);
            Assert.Equal(0, Volatile.Read(ref errors));
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task NonMatchingHttpRoutesAndWebSocketUpgrades_PassThrough_TouchedUntouched()
    {
        var server = CreateEchoServer("/socket.io/", "pong", maxHttpBufferSize: 256 * 1024);
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server);
            app.MapGet("/health", () => "healthy");
            app.MapPost("/upload", async (HttpContext context) =>
            {
                using var buffer = new MemoryStream();
                await context.Request.Body.CopyToAsync(buffer, context.RequestAborted);
                context.Response.ContentType = "text/plain";
                await context.Response.WriteAsync(buffer.Length.ToString(), context.RequestAborted);
            });
            app.Use(async (context, next) =>
            {
                if (string.Equals(context.Request.Path.Value, "/alt-ws", StringComparison.Ordinal))
                {
                    if (context.WebSockets.IsWebSocketRequest)
                    {
                        using var webSocket = await context.WebSockets.AcceptWebSocketAsync();
                        var buffer = new byte[4096];
                        while (webSocket.State == WebSocketState.Open)
                        {
                            var result = await webSocket.ReceiveAsync(buffer, context.RequestAborted);
                            if (result.MessageType == WebSocketMessageType.Close)
                            {
                                await webSocket.CloseOutputAsync(
                                    WebSocketCloseStatus.NormalClosure,
                                    null,
                                    context.RequestAborted);
                                break;
                            }

                            var received = Encoding.UTF8.GetString(buffer, 0, result.Count);
                            var reply = Encoding.UTF8.GetBytes("alt:" + received);
                            await webSocket.SendAsync(
                                reply,
                                WebSocketMessageType.Text,
                                endOfMessage: true,
                                context.RequestAborted);
                        }

                        return;
                    }

                    context.Response.StatusCode = 400;
                    await context.Response.WriteAsync("not-ws", context.RequestAborted);
                    return;
                }

                if (string.Equals(context.Request.Path.Value, "/alt-malformed", StringComparison.Ordinal))
                {
                    context.Response.StatusCode = 418;
                    context.Response.ContentType = "text/plain";
                    await context.Response.WriteAsync("alt-malformed", context.RequestAborted);
                    return;
                }

                await next();
            });
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var health = await host.Client.GetAsync("/health", cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, health.StatusCode);
                Assert.Equal("healthy", await health.Content.ReadAsStringAsync(cts.Token));
            }

            using (var uploadContent = new ByteArrayContent(new byte[300_000]))
            using (var upload = await host.Client.PostAsync("/upload", uploadContent, cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, upload.StatusCode);
                Assert.Equal("300000", await upload.Content.ReadAsStringAsync(cts.Token));
            }

            using (var altWebSocket = new ClientWebSocket())
            {
                await altWebSocket.ConnectAsync(host.ToWebSocketUri("/alt-ws"), cts.Token);
                await SocketIoTestClient.SendTextAsync(altWebSocket, "hello", cts.Token);
                var echoed = await SocketIoTestClient.ReceiveTextAsync(altWebSocket, cts.Token);
                Assert.Equal("alt:hello", echoed);
                await altWebSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
            }

            using (var malformed = new HttpRequestMessage(HttpMethod.Get, "/alt-malformed?EIO=3&transport=websocket"))
            {
                malformed.Headers.TryAddWithoutValidation("Connection", "Upgrade");
                malformed.Headers.TryAddWithoutValidation("Upgrade", "websocket");
                using var response = await host.Client.SendAsync(malformed, cts.Token);
                Assert.Equal((HttpStatusCode)418, response.StatusCode);
                Assert.Equal("alt-malformed", await response.Content.ReadAsStringAsync(cts.Token));
            }

            // Matching Socket.IO path still works after varying pass-through traffic.
            var (_, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);
            Assert.Equal(1, server.Engine.ClientsCount);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task TwoServersOnDifferentPaths_AreIsolated_AndAttachedServerCloseDoesNotStopHost()
    {
        var serverA = CreateEchoServer("/first", "A");
        var serverB = CreateEchoServer("/second", "B");
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(serverA);
            app.UseSocketIo(serverB);
            app.MapGet("/health", () => "healthy");
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            // Polling session on the first server.
            var (sid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/first/?EIO=4&transport=polling",
                cts.Token);
            using (var connect = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/first/",
                       sid,
                       "40",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connect.StatusCode);
            }

            Assert.StartsWith(
                "40",
                await SocketIoTestClient.PollingGetTextAsync(host.Client, "/first/", sid, cts.Token),
                StringComparison.Ordinal);
            using (var ping = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/first/",
                       sid,
                       "421[\"ping\",\"a\"]",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, ping.StatusCode);
            }

            var ackA = await SocketIoTestClient.PollingGetTextAsync(host.Client, "/first/", sid, cts.Token);
            Assert.Contains("A:a", ackA, StringComparison.Ordinal);

            // WebSocket session on the second server.
            using var wsB = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/second/?EIO=4&transport=websocket"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(wsB, "421[\"ping\",\"b\"]", cts.Token);
            var ackB = await SocketIoTestClient.ReceiveUntilTextAsync(
                wsB,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("B:b", ackB, StringComparison.Ordinal);

            Assert.Equal(1, serverA.Engine.ClientsCount);
            Assert.Equal(1, serverB.Engine.ClientsCount);

            // Attached server close cleans Socket.IO only; host and the other server remain alive.
            await serverA.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, serverA.Engine.ClientsCount);
            Assert.Equal(1, serverB.Engine.ClientsCount);

            using (var health = await host.Client.GetAsync("/health", cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, health.StatusCode);
                Assert.Equal("healthy", await health.Content.ReadAsStringAsync(cts.Token));
            }

            using (var closedHandshake = await host.Client.GetAsync(
                       "/first/?EIO=4&transport=polling",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.ServiceUnavailable, closedHandshake.StatusCode);
            }

            await SocketIoTestClient.SendTextAsync(wsB, "421[\"ping\",\"b2\"]", cts.Token);
            var ackB2 = await SocketIoTestClient.ReceiveUntilTextAsync(
                wsB,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("B:b2", ackB2, StringComparison.Ordinal);
            await wsB.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await serverA.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
            await serverB.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task PollingBodyLimit_256KiB_AcceptsExactMax_AndRejectsOneOverWith413()
    {
        const int limit = 262_144;
        var server = CreateEchoServer("/socket.io/", "pong", maxHttpBufferSize: limit);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            var (sid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);

            var exactPayload = BuildConnectPayload(limit);
            Assert.Equal(limit, Encoding.UTF8.GetByteCount(exactPayload));
            using (var exact = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/socket.io/",
                       sid,
                       exactPayload,
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, exact.StatusCode);
                Assert.Equal("ok", await exact.Content.ReadAsStringAsync(cts.Token));
            }

            var oneOverPayload = BuildConnectPayload(limit + 1);
            Assert.Equal(limit + 1, Encoding.UTF8.GetByteCount(oneOverPayload));
            using (var oneOver = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/socket.io/",
                       sid,
                       oneOverPayload,
                       cts.Token))
            {
                Assert.Equal((HttpStatusCode)413, oneOver.StatusCode);
                Assert.Equal(string.Empty, await oneOver.Content.ReadAsStringAsync(cts.Token));
            }
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task ChunkedPollingBodyLimit_AcceptsExactWithNoContentLength_AndRejectsOneOverWith413Empty()
    {
        const int limit = 262_144;
        var server = CreateEchoServer("/socket.io/", "pong", maxHttpBufferSize: limit);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            // Chunked polling POST under the limit is accepted without a declared Content-Length.
            var (underSid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            var underPayload = Encoding.UTF8.GetBytes("40");
            var under = await host.SendRawRequestAsync(
                BuildRawChunkedPollingPost(host, "/socket.io/", underSid, underPayload, chunkSize: 1));
            Assert.Equal(200, under.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(under.Body));
            Assert.Equal("2", under.Headers["Content-Length"]);
            Assert.Equal("text/html", under.Headers["Content-Type"]);

            // A chunked payload whose decoded body is exactly maxHttpBufferSize is accepted.
            var (exactSid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            var exactPayload = Encoding.UTF8.GetBytes(BuildConnectPayload(limit));
            Assert.Equal(limit, exactPayload.Length);
            var exact = await host.SendRawRequestAsync(
                BuildRawChunkedPollingPost(host, "/socket.io/", exactSid, exactPayload, chunkSize: 16_384));
            Assert.Equal(200, exact.StatusCode);
            Assert.Equal("ok", Encoding.UTF8.GetString(exact.Body));
            Assert.Equal("2", exact.Headers["Content-Length"]);
            Assert.Equal("text/html", exact.Headers["Content-Type"]);

            // One byte over the decoded limit returns 413 with an empty body and no Content-Type.
            var (overSid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            var oneOverPayload = Encoding.UTF8.GetBytes(BuildConnectPayload(limit + 1));
            Assert.Equal(limit + 1, oneOverPayload.Length);
            var over = await host.SendRawRequestAsync(
                BuildRawChunkedPollingPost(host, "/socket.io/", overSid, oneOverPayload, chunkSize: 16_384));
            Assert.Equal(413, over.StatusCode);
            Assert.Empty(over.Body);
            Assert.Equal("0", over.Headers["Content-Length"]);
            Assert.False(over.Headers.ContainsKey("Content-Type"));

            // Declared Content-Length over the limit still returns 413 empty.
            var (declaredSid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            using var declared = await SocketIoTestClient.PollingPostAsync(
                host.Client,
                "/socket.io/",
                declaredSid,
                BuildConnectPayload(limit + 1),
                cts.Token);
            Assert.Equal((HttpStatusCode)413, declared.StatusCode);
            Assert.Equal(string.Empty, await declared.Content.ReadAsStringAsync(cts.Token));
            Assert.Equal(0, declared.Content.Headers.ContentLength);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task ChunkedPollingPost_KestrelRequestBodyLimitException_MapsTo413Empty()
    {
        const int limit = 128;
        var server = CreateEchoServer("/socket.io/", "pong", maxHttpBufferSize: limit);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            var (sid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);

            // Valid chunked framing whose raw encoded size exceeds the host limit because of a
            // large chunk extension; Kestrel rejects the body read and the host/core seam maps it.
            var payload = Encoding.UTF8.GetBytes("40");
            var requestBytes = BuildRawChunkedPollingPost(
                host,
                "/socket.io/",
                sid,
                payload,
                chunkSize: payload.Length,
                firstChunkExtension: ";pad=" + new string('x', 1024));
            var response = await host.SendRawRequestAsync(requestBytes);
            Assert.Equal(413, response.StatusCode);
            Assert.Empty(response.Body);
            Assert.Equal("0", response.Headers["Content-Length"]);
            Assert.False(response.Headers.ContainsKey("Content-Type"));
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task BodyLimits_100MBAndUnbounded_AlignKestrelFeature_And100MBOneOverRejectsWithoutAllocation()
    {
        const int hugeLimit = 100_000_000;
        var hugeServer = CreateEchoServer("/huge/", "H", maxHttpBufferSize: hugeLimit);
        var unboundedServer = CreateEchoServer("/unbounded/", "U", maxHttpBufferSize: null);
        var featureLimits = new Dictionary<string, long?>(StringComparer.Ordinal);
        var gate = new object();

        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.Use(async (context, next) =>
            {
                await next();
                if (context.Response.StatusCode < 500)
                {
                    var feature = context.Features.Get<IHttpMaxRequestBodySizeFeature>();
                    lock (gate)
                    {
                        featureLimits[context.Request.Path.Value ?? string.Empty] = feature?.MaxRequestBodySize;
                    }
                }
            });
            app.UseSocketIo(hugeServer);
            app.UseSocketIo(unboundedServer);
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            var (hugeSid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/huge/?EIO=4&transport=polling",
                cts.Token);
            await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/unbounded/?EIO=4&transport=polling",
                cts.Token);

            lock (gate)
            {
                Assert.Equal(hugeLimit, featureLimits["/huge/"]);
                Assert.True(featureLimits.ContainsKey("/unbounded/"));
                Assert.Null(featureLimits["/unbounded/"]);
            }

            // Send only headers with Content-Length = limit + 1; the core rejects on declared length
            // before reading the body, so no large payload is allocated or transmitted.
            var rawRequest =
                $"POST /huge/?EIO=4&transport=polling&sid={Uri.EscapeDataString(hugeSid)} HTTP/1.1\r\n" +
                $"Host: 127.0.0.1:{host.Port}\r\n" +
                "Connection: close\r\n" +
                "Content-Type: text/plain\r\n" +
                $"Content-Length: {hugeLimit + 1}\r\n" +
                "\r\n";
            var responseHead = await host.ReadResponseHeaderBlockAsync(rawRequest);
            Assert.Contains(" 413 ", responseHead, StringComparison.Ordinal);
        }
        finally
        {
            await hugeServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
            await unboundedServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task BodyLimit_IsIsolatedPerServerAndDoesNotLeakToNonMatchingRoutes()
    {
        const int limitA = 262_144;
        const int limitB = 500_000;
        var serverA = CreateEchoServer("/a/", "A", maxHttpBufferSize: limitA);
        var serverB = CreateEchoServer("/b/", "B", maxHttpBufferSize: limitB);
        var featureLimits = new Dictionary<string, long?>(StringComparer.Ordinal);
        var gate = new object();

        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.Use(async (context, next) =>
            {
                await next();
                var feature = context.Features.Get<IHttpMaxRequestBodySizeFeature>();
                lock (gate)
                {
                    featureLimits[context.Request.Path.Value ?? string.Empty] = feature?.MaxRequestBodySize;
                }
            });
            app.UseSocketIo(serverA);
            app.UseSocketIo(serverB);
            app.MapPost("/upload", async (HttpContext context) =>
            {
                using var buffer = new MemoryStream();
                await context.Request.Body.CopyToAsync(buffer, context.RequestAborted);
                context.Response.ContentType = "text/plain";
                await context.Response.WriteAsync(buffer.Length.ToString(), context.RequestAborted);
            });
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            var (sidA, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/a/?EIO=4&transport=polling",
                cts.Token);
            var (sidB, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/b/?EIO=4&transport=polling",
                cts.Token);

            lock (gate)
            {
                Assert.Equal(limitA, featureLimits["/a/"]);
                Assert.Equal(limitB, featureLimits["/b/"]);
            }

            var bPayload = BuildConnectPayload(limitA + 1);
            using (var acceptedByB = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/b/",
                       sidB,
                       bPayload,
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, acceptedByB.StatusCode);
                Assert.Equal("ok", await acceptedByB.Content.ReadAsStringAsync(cts.Token));
            }

            using (var rejectedByA = await SocketIoTestClient.PollingPostAsync(
                       host.Client,
                       "/a/",
                       sidA,
                       bPayload,
                       cts.Token))
            {
                Assert.Equal((HttpStatusCode)413, rejectedByA.StatusCode);
            }

            using (var uploadContent = new ByteArrayContent(new byte[300_000]))
            using (var upload = await host.Client.PostAsync("/upload", uploadContent, cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, upload.StatusCode);
                Assert.Equal("300000", await upload.Content.ReadAsStringAsync(cts.Token));
            }

            lock (gate)
            {
                Assert.True(featureLimits.TryGetValue("/upload", out var uploadLimit));
                Assert.True(uploadLimit >= 300_000);
                Assert.NotEqual(limitA, uploadLimit);
                Assert.NotEqual(limitB, uploadLimit);
            }
        }
        finally
        {
            await serverA.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
            await serverB.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task StatusHeadersAndCors_Propagate_ForHandshakePreflightAndErrors()
    {
        var server = CreateEchoServer(
            "/socket.io/",
            "pong",
            cors: new SocketIoCorsOptions { Origin = "*", Credentials = true });
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server);
            app.MapGet("/plain", () => "plain");
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var handshakeRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       "/socket.io/?EIO=4&transport=polling"))
            {
                handshakeRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                using var handshake = await host.Client.SendAsync(handshakeRequest, cts.Token);
                var body = await handshake.Content.ReadAsStringAsync(cts.Token);
                Assert.Equal(HttpStatusCode.OK, handshake.StatusCode);
                Assert.StartsWith("0", body, StringComparison.Ordinal);
                Assert.Equal("text/plain; charset=UTF-8", handshake.Content.Headers.ContentType?.ToString());
                Assert.True(handshake.Headers.TryGetValues("cache-control", out var cacheControl));
                Assert.Contains("no-store", cacheControl);
                Assert.Equal("*", Assert.Single(handshake.Headers.GetValues("Access-Control-Allow-Origin")));
                Assert.Equal("true", Assert.Single(handshake.Headers.GetValues("Access-Control-Allow-Credentials")));
                Assert.NotNull(handshake.Content.Headers.ContentLength);
            }

            using (var preflightRequest = new HttpRequestMessage(
                       HttpMethod.Options,
                       "/socket.io/?EIO=4&transport=polling"))
            {
                preflightRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                preflightRequest.Headers.TryAddWithoutValidation("Access-Control-Request-Method", "GET");
                preflightRequest.Headers.TryAddWithoutValidation("Access-Control-Request-Headers", "x-custom");
                using var preflight = await host.Client.SendAsync(preflightRequest, cts.Token);
                Assert.Equal(HttpStatusCode.NoContent, preflight.StatusCode);
                Assert.Equal(string.Empty, await preflight.Content.ReadAsStringAsync(cts.Token));
                Assert.Equal("*", Assert.Single(preflight.Headers.GetValues("Access-Control-Allow-Origin")));
                Assert.Equal("true", Assert.Single(preflight.Headers.GetValues("Access-Control-Allow-Credentials")));
                Assert.Equal(
                    "GET,HEAD,PUT,PATCH,POST,DELETE",
                    Assert.Single(preflight.Headers.GetValues("Access-Control-Allow-Methods")));
                Assert.Equal("x-custom", Assert.Single(preflight.Headers.GetValues("Access-Control-Allow-Headers")));
                var vary = string.Join(",", preflight.Headers.GetValues("Vary"));
                Assert.Contains("Access-Control-Request-Headers", vary, StringComparison.Ordinal);
            }

            using (var plainRequest = new HttpRequestMessage(HttpMethod.Get, "/plain"))
            {
                plainRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                using var plain = await host.Client.SendAsync(plainRequest, cts.Token);
                Assert.Equal(HttpStatusCode.OK, plain.StatusCode);
                Assert.Equal("plain", await plain.Content.ReadAsStringAsync(cts.Token));
                Assert.False(plain.Headers.Contains("Access-Control-Allow-Origin"));
            }

            using (var invalidRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       "/socket.io/?EIO=3&transport=polling"))
            {
                invalidRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                using var invalid = await host.Client.SendAsync(invalidRequest, cts.Token);
                var body = await invalid.Content.ReadAsStringAsync(cts.Token);
                Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
                Assert.StartsWith("application/json", invalid.Content.Headers.ContentType?.ToString(), StringComparison.Ordinal);
                using var document = JsonDocument.Parse(body);
                Assert.Equal(5, document.RootElement.GetProperty("code").GetInt32());
                Assert.Equal("Unsupported protocol version", document.RootElement.GetProperty("message").GetString());
                Assert.Equal("*", Assert.Single(invalid.Headers.GetValues("Access-Control-Allow-Origin")));
            }
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task WebSocketUpgradeProbe_RejectionWritesHttpResponseWithoutAcceptingAndMalformedMatchingUpgradeReturns400()
    {
        var server = CreateEchoServer("/socket.io/", "pong");
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server);
            app.MapGet("/health", () => "healthy");
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var rejectedRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       "/socket.io/?EIO=3&transport=websocket"))
            {
                rejectedRequest.Headers.TryAddWithoutValidation("Connection", "Upgrade");
                rejectedRequest.Headers.TryAddWithoutValidation("Upgrade", "websocket");
                using var rejected = await host.Client.SendAsync(rejectedRequest, cts.Token);
                var body = await rejected.Content.ReadAsStringAsync(cts.Token);
                Assert.Equal(HttpStatusCode.BadRequest, rejected.StatusCode);
                Assert.StartsWith("text/html", rejected.Content.Headers.ContentType?.ToString(), StringComparison.Ordinal);
                Assert.Contains("Unsupported protocol version", body, StringComparison.Ordinal);
                Assert.Equal(0, server.Engine.ClientsCount);
            }

            using (var malformedRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       "/socket.io/?EIO=4&transport=websocket"))
            {
                malformedRequest.Headers.TryAddWithoutValidation("Connection", "Upgrade");
                malformedRequest.Headers.TryAddWithoutValidation("Upgrade", "websocket");
                using var malformed = await host.Client.SendAsync(malformedRequest, cts.Token);
                Assert.Equal(HttpStatusCode.BadRequest, malformed.StatusCode);
                Assert.Equal(0, server.Engine.ClientsCount);
            }

            using (var health = await host.Client.GetAsync("/health", cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, health.StatusCode);
            }
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task MissingWebSocketsMiddleware_ThrowsClearUseWebSocketsGuidance_AndNonMatchingUpgradePassesThrough()
    {
        var server = CreateEchoServer("/socket.io/", "pong");
        Exception? captured = null;
        await using var host = await TestHttpHost.StartAsync(
            app =>
            {
                app.Use(async (context, next) =>
                {
                    try
                    {
                        await next();
                    }
                    catch (Exception exception)
                    {
                        captured = exception;
                        context.Response.StatusCode = 500;
                        context.Response.ContentType = "text/plain";
                        await context.Response.WriteAsync(exception.Message, context.RequestAborted);
                    }
                });
                app.UseSocketIo(server);
                app.Run(async context =>
                {
                    context.Response.StatusCode = 200;
                    context.Response.ContentType = "text/plain";
                    await context.Response.WriteAsync("fallback", context.RequestAborted);
                });
            },
            useWebSockets: false);
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var webSocket = new ClientWebSocket())
            {
                var exception = await Assert.ThrowsAnyAsync<Exception>(
                    () => webSocket.ConnectAsync(
                        host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                        cts.Token));
                Assert.NotNull(exception);
            }

            Assert.NotNull(captured);
            Assert.IsType<InvalidOperationException>(captured);
            Assert.Contains("UseWebSockets", captured!.Message, StringComparison.Ordinal);

            using var nonMatching = new HttpRequestMessage(
                HttpMethod.Get,
                "/other?EIO=4&transport=websocket");
            nonMatching.Headers.TryAddWithoutValidation("Connection", "Upgrade");
            nonMatching.Headers.TryAddWithoutValidation("Upgrade", "websocket");
            using var response = await host.Client.SendAsync(nonMatching, cts.Token);
            Assert.Equal(HttpStatusCode.OK, response.StatusCode);
            Assert.Equal("fallback", await response.Content.ReadAsStringAsync(cts.Token));
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task RequestHeadersQueryAndHandshakeMetadata_AreTranslatedFromHttpContext()
    {
        var server = CreateEchoServer("/socket.io/", "pong");
        var connected = new TaskCompletionSource<SocketIoSocket>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.OnConnection(socket =>
        {
            connected.TrySetResult(socket);
            return Task.CompletedTask;
        });

        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            using (var handshakeRequest = new HttpRequestMessage(
                       HttpMethod.Get,
                       "/socket.io/?EIO=4&transport=polling&token=abc"))
            {
                handshakeRequest.Headers.TryAddWithoutValidation("X-Custom", "custom-value");
                handshakeRequest.Headers.TryAddWithoutValidation("Origin", "https://client.example");
                using var handshake = await host.Client.SendAsync(handshakeRequest, cts.Token);
                var openBody = await handshake.Content.ReadAsStringAsync(cts.Token);
                Assert.Equal(HttpStatusCode.OK, handshake.StatusCode);
                Assert.StartsWith("0", openBody, StringComparison.Ordinal);
                using var document = JsonDocument.Parse(openBody[1..]);
                var sid = document.RootElement.GetProperty("sid").GetString()!;

                using var connect = await SocketIoTestClient.PollingPostAsync(
                    host.Client,
                    "/socket.io/",
                    sid,
                    "40{\"token\":\"auth-token\"}",
                    cts.Token);
                Assert.Equal(HttpStatusCode.OK, connect.StatusCode);

                var socket = await connected.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
                Assert.Equal("custom-value", socket.Handshake.Headers["x-custom"]);
                Assert.Equal("https://client.example", socket.Handshake.Headers["origin"]);
                Assert.Equal("abc", socket.Handshake.Query["token"]);
                Assert.Equal("4", socket.Handshake.Query["EIO"]);
                Assert.Equal("polling", socket.Handshake.Query["transport"]);
                Assert.Equal("/socket.io/?EIO=4&transport=polling&token=abc", socket.Handshake.Url);
                Assert.False(string.IsNullOrEmpty(socket.Handshake.Address));
                Assert.True(socket.Handshake.Xdomain);
                Assert.Equal("auth-token", socket.Handshake.Auth["token"]!.GetValue<string>());
            }
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task PendingLongPollAndWebSocketClose_CleanUpWithoutHangOrLeak()
    {
        var server = CreateEchoServer("/socket.io/", "pong");
        var firstClosed = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        server.Engine.ConnectionClosed += (_, reason, _) => firstClosed.TrySetResult(reason);
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                       host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                       cts.Token))
            {
                await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
            }

            var closeReason = await firstClosed.Task.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.Equal("transport close", closeReason);
            Assert.Equal(0, server.Engine.ClientsCount);

            var (sid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            var pollTask = host.Client.GetAsync(
                $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}",
                cts.Token);
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
            using var pollResponse = await pollTask.WaitAsync(TimeSpan.FromSeconds(5), cts.Token);
            Assert.True(
                pollResponse.StatusCode is HttpStatusCode.OK or HttpStatusCode.BadRequest or HttpStatusCode.ServiceUnavailable,
                $"Unexpected long-poll completion status: {pollResponse.StatusCode}");
            Assert.Equal(0, server.Engine.ClientsCount);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task ActiveWebSocket_ServerCloseSendsCloseFrame_AndCompletesWithoutPeerReply()
    {
        var server = CreateEchoServer("/socket.io/", "pong");
        await using var host = await TestHttpHost.StartAsync(app => app.UseSocketIo(server));
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();
            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/socket.io/?EIO=4&transport=websocket"),
                cts.Token);

            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(0, server.Engine.ClientsCount);

            var buffer = new byte[1024];
            WebSocketReceiveResult? closeResult = null;
            while (closeResult is null)
            {
                var result = await webSocket.ReceiveAsync(buffer, cts.Token);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    closeResult = result;
                }
                else
                {
                    Assert.Equal(WebSocketMessageType.Text, result.MessageType);
                }
            }

            Assert.Equal(WebSocketCloseStatus.NormalClosure, closeResult.CloseStatus);
            Assert.Equal("Closing", closeResult.CloseStatusDescription);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task PathOverride_ScopesMiddlewareToOverriddenNormalizedPath_AndRejectsInvalidOverride()
    {
        var server = CreateEchoServer("/socket.io/", "pong");
        await using var host = await TestHttpHost.StartAsync(app =>
        {
            app.UseSocketIo(server, "/override");
            app.Run(async context =>
            {
                context.Response.StatusCode = 200;
                context.Response.ContentType = "text/plain";
                await context.Response.WriteAsync("fallback", context.RequestAborted);
            });
        });
        try
        {
            using var cts = SocketIoTestClient.NewTimeout();

            using (var defaultPath = await host.Client.GetAsync(
                       "/socket.io/?EIO=4&transport=polling",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, defaultPath.StatusCode);
                Assert.Equal("fallback", await defaultPath.Content.ReadAsStringAsync(cts.Token));
            }

            var (_, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                host.Client,
                "/override/?EIO=4&transport=polling",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);

            using var webSocket = await SocketIoTestClient.ConnectSocketIoWebSocketAsync(
                host.ToWebSocketUri("/override/?EIO=4&transport=websocket"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"override\"]", cts.Token);
            var ack = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:override", ack, StringComparison.Ordinal);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }

        var invalidServer = CreateEchoServer("/socket.io/", "pong");
        try
        {
            await Assert.ThrowsAsync<ArgumentException>(
                () => TestHttpHost.StartAsync(app => app.UseSocketIo(invalidServer, "relative")));
        }
        finally
        {
            await invalidServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static byte[] BuildRawChunkedPollingPost(
        TestHttpHost host,
        string path,
        string sid,
        byte[] payload,
        int chunkSize,
        string? firstChunkExtension = null)
    {
        using var request = new MemoryStream();
        var head =
            $"POST {path}?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)} HTTP/1.1\r\n" +
            $"Host: 127.0.0.1:{host.Port}\r\n" +
            "Connection: close\r\n" +
            "Content-Type: text/plain\r\n" +
            "Transfer-Encoding: chunked\r\n" +
            "\r\n";
        request.Write(Encoding.ASCII.GetBytes(head));

        var offset = 0;
        var firstChunk = true;
        while (offset < payload.Length)
        {
            var length = Math.Min(chunkSize, payload.Length - offset);
            var extension = firstChunk && firstChunkExtension is not null ? firstChunkExtension : string.Empty;
            request.Write(Encoding.ASCII.GetBytes($"{length:x}{extension}\r\n"));
            request.Write(payload, offset, length);
            request.Write(Encoding.ASCII.GetBytes("\r\n"));
            offset += length;
            firstChunk = false;
        }

        request.Write(Encoding.ASCII.GetBytes("0\r\n\r\n"));
        return request.ToArray();
    }

    private static string BuildConnectPayload(int length)
    {
        const string prefix = "40{\"p\":\"";
        const string suffix = "\"}";
        if (length < prefix.Length + suffix.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(length));
        }

        return prefix + new string('a', length - prefix.Length - suffix.Length) + suffix;
    }

    private static CoreSocketIoServer CreateEchoServer(
        string path = "/socket.io/",
        string prefix = "pong",
        long? maxHttpBufferSize = 1_000_000,
        SocketIoCorsOptions? cors = null)
    {
        var options = new SocketIoServerOptions
        {
            Path = path,
            MaxHttpBufferSize = maxHttpBufferSize,
            Cors = cors,
        };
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

                return context.Ack(new object?[] { $"{prefix}:{arg}" });
            });
            return Task.CompletedTask;
        });
        return server;
    }
}
