using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.TestHost;

[Trait("Category", "TestHost")]
public sealed class TestHostSmokeTests
{
    [Fact]
    public async Task AllMode_StartsReportsUrlServesHealthCgi_AndStopsCleanlyOnSigterm()
    {
        await using var host = await TestHostProcess.StartAsync(["--urls", "http://127.0.0.1:0", "--mode", "all"]);
        Assert.StartsWith("http://127.0.0.1:", host.BaseUrl, StringComparison.Ordinal);
        Assert.True(host.Port > 0);

        var health = await host.GetJsonAsync("/health");
        Assert.Equal("ok", health.GetProperty("status").GetString());
        Assert.Equal(host.Port, health.GetProperty("port").GetInt32());
        Assert.Equal("all", health.GetProperty("mode").GetString());

        var cgi = await host.PostJsonAsync("/cgi", new { cmd = "socket", action = "getServer" });
        Assert.Equal("0", cgi.GetProperty("errno").GetString());
        Assert.Equal(host.Port, cgi.GetProperty("result").GetProperty("port").GetInt32());
        Assert.True(cgi.GetProperty("result").GetProperty("running").GetBoolean());

        var state = await host.GetJsonAsync("/control/state");
        Assert.Equal("all", state.GetProperty("mode").GetString());
        Assert.Equal(host.Port, state.GetProperty("port").GetInt32());
        Assert.Equal(host.BaseUrl, state.GetProperty("url").GetString());

        await host.StopGracefullyAsync();
        Assert.True(host.HasExited);
        Assert.Equal(0, host.ExitCode);
        await AssertPortClosedAsync(host.Port);
    }

    [Fact]
    public async Task AllMode_RouterLegacyAndDedicatedNamespaces_RecordStatusAndClientsCount()
    {
        await using var host = await TestHostProcess.StartAsync(["--urls", "http://127.0.0.1:0", "--mode", "all"]);

        await using (var legacy = await host.ConnectSocketIoAsync(
                         "/SDTU/?EIO=4&transport=websocket",
                         Json(new { id = "legacy-auth" })))
        {
            await host.SendTextAsync(
                legacy.WebSocket,
                "42[\"ping\",{\"id\":\"legacy-sdtu-1\",\"name\":\"Legacy Unit\",\"version\":\"2.1.0\",\"sn\":\"sn-legacy\",\"bc\":\"SDTU\",\"configured\":true,\"localTimestamp\":1700000000000,\"adapters\":[{\"id\":\"a1\",\"name\":\"Adapter\",\"type\":\"RTU\",\"status\":\"WORKING\"}]}]");
            await WaitForStateAsync(
                host,
                state => state.GetProperty("scenarios").GetProperty("router").GetProperty("sdtus")
                    .EnumerateArray()
                    .Any(item => item.GetProperty("id").GetString() == "legacy-sdtu-1"));
        }

        await WaitForStateAsync(
            host,
            state => !state.GetProperty("scenarios").GetProperty("router").GetProperty("sdtus")
                .EnumerateArray()
                .Any(item => item.GetProperty("id").GetString() == "legacy-sdtu-1" && item.GetProperty("connected").GetBoolean()));

        await using var dedicated = await host.ConnectSocketIoAsync(
            "/socket.io/?EIO=4&transport=websocket",
            Json(new { token = "sdtu-token" }),
            @namespace: "/sdtus");
        await host.SendTextAsync(
            dedicated.WebSocket,
            "42/sdtus,[\"device.status\",{\"id\":\"sdtu-dedicated-1\",\"name\":\"Dedicated Unit\",\"version\":\"2.1.0\",\"localTimestamp\":1700000000001,\"key\":\"must-not-be-cached\",\"adapters\":[]}]");
        await host.SendTextAsync(dedicated.WebSocket, "42/sdtus,1[\"ping\"]");

        var state = await WaitForStateAsync(
            host,
            current => current.GetProperty("scenarios").GetProperty("router").GetProperty("sdtus")
                .EnumerateArray()
                .Any(item => item.GetProperty("id").GetString() == "sdtu-dedicated-1"));
        Assert.True(state.GetProperty("scenarios").GetProperty("router").GetProperty("clientsCount").GetInt32() >= 1);
        Assert.False(
            state.GetProperty("scenarios").GetProperty("router").GetProperty("sdtus")
                .EnumerateArray()
                .First(item => item.GetProperty("id").GetString() == "sdtu-dedicated-1")
                .TryGetProperty("key", out _));
    }

    [Fact]
    public async Task AllMode_Tunnel_OpenDuplicateSubdomainStreamAcksAndFetchData()
    {
        await using var host = await TestHostProcess.StartAsync(["--urls", "http://127.0.0.1:0", "--mode", "all"]);
        var tunnelAuth = Json(new
        {
            id = "tunnel-client-1",
            subdomain = "tunnel-one",
            hostname = "127.0.0.1",
            port = 9001,
            authToken = "local",
            tls = false,
            rewriteHost = false,
            allowWildcard = false,
            authorization = (object?)null,
            protocol = "http:",
        });

        await using var tunnel = await host.ConnectSocketIoAsync(
            "/socket-tunnel/?EIO=4&transport=websocket",
            tunnelAuth);
        var open = await host.ReceiveTextUntilAsync(
            tunnel.WebSocket,
            text => text.StartsWith("42[\"open\"", StringComparison.Ordinal));
        Assert.Contains("tunnel-one", open, StringComparison.Ordinal);

        var state = await WaitForStateAsync(
            host,
            current => current.GetProperty("scenarios").GetProperty("tunnel").GetProperty("tunnels")
                .EnumerateArray()
                .Any(item => item.GetProperty("subdomain").GetString() == "tunnel-one"));
        var tunnelState = state.GetProperty("scenarios").GetProperty("tunnel").GetProperty("tunnels")
            .EnumerateArray()
            .First(item => item.GetProperty("subdomain").GetString() == "tunnel-one");
        Assert.Contains("tunnel-one", tunnelState.GetProperty("rooms").EnumerateArray().Select(room => room.GetString()));
        Assert.Equal(9001, tunnelState.GetProperty("data").GetProperty("connectedServerPort").GetInt32());

        // Client-created @SSE stream: $stream(name, {$stream:id}) then binary $stream-write with ack.
        await host.SendTextAsync(
            tunnel.WebSocket,
            "421[\"$stream\",\"@SSE\",{\"$stream\":\"stream-1\"}]");
        await host.SendTextAsync(
            tunnel.WebSocket,
            "451-2[\"$stream-write\",\"stream-1\",{\"_placeholder\":true,\"num\":0},\"buffer\"]");
        await host.SendBinaryAsync(tunnel.WebSocket, [1, 2, 3, 4]);
        var writeAck = await host.ReceiveTextUntilAsync(
            tunnel.WebSocket,
            text => text.StartsWith("432[", StringComparison.Ordinal));
        Assert.Equal("432[]", writeAck);

        // Server echoes binary chunk back on $stream-write with its own ack id.
        var echoHeader = await host.ReceiveTextUntilAsync(
            tunnel.WebSocket,
            text => text.StartsWith("451-", StringComparison.Ordinal) && text.Contains("\"$stream-write\"", StringComparison.Ordinal));
        var echo = ParseHeader(echoHeader, out var attachmentCount, out var ackId);
        Assert.Equal(1, attachmentCount);
        Assert.NotNull(ackId);
        Assert.Equal("$stream-write", echo.GetProperty("event").GetString());
        var binaryFrame = await host.ReceiveFrameAsync(tunnel.WebSocket);
        Assert.Equal(WebSocketMessageType.Binary, binaryFrame.Type);
        Assert.Equal(new byte[] { 1, 2, 3, 4 }, binaryFrame.Bytes);
        await host.SendTextAsync(tunnel.WebSocket, $"43{ackId}[]");

        // Duplicate preferred subdomain emits tunnel_error then closes the connection.
        using var duplicate = await host.ConnectWebSocketAsync("/socket-tunnel/?EIO=4&transport=websocket");
        var duplicateOpen = await host.ReceiveFrameAsync(duplicate, pongOnPing: false);
        Assert.StartsWith("0", duplicateOpen.Text, StringComparison.Ordinal);
        await host.SendTextAsync(duplicate, "40" + tunnelAuth);
        var duplicateAck = await host.ReceiveTextUntilAsync(
            duplicate,
            text => text.StartsWith("40", StringComparison.Ordinal));
        Assert.StartsWith("40", duplicateAck, StringComparison.Ordinal);
        var error = await host.ReceiveTextUntilAsync(
            duplicate,
            text => text.StartsWith("42[\"tunnel_error\"", StringComparison.Ordinal));
        Assert.Contains("Preferred subdomain unavailable", error, StringComparison.Ordinal);
        var closed = await host.ReceiveFrameAsync(duplicate, pongOnPing: false);
        while (closed.Type != WebSocketMessageType.Close)
        {
            closed = await host.ReceiveFrameAsync(duplicate, pongOnPing: false);
        }

        Assert.Equal(WebSocketMessageType.Close, closed.Type);
    }

    [Fact]
    public async Task AllMode_GatewayDeviceApiRegistryRpcAndTerminal_EmitAndAck()
    {
        await using var host = await TestHostProcess.StartAsync(["--urls", "http://127.0.0.1:0", "--mode", "all"]);

        // Gateway device at path "/": extracts serial/version, joins room, emits approved, responds to control broadcast.
        await using (var device = await host.ConnectSocketIoAsync(
                         "/?EIO=4&transport=websocket",
                         Json(new { sn = "device-1", version = "1.0.0" })))
        {
            var approved = await host.ReceiveTextUntilAsync(
                device.WebSocket,
                text => text.StartsWith("42[\"approved\"", StringComparison.Ordinal));
            Assert.Equal("42[\"approved\"]", approved);

            await WaitForStateAsync(
                host,
                state => state.GetProperty("scenarios").GetProperty("gatewayDevice").GetProperty("rooms")
                    .TryGetProperty("device-1", out _));

            var broadcast = await host.PostJsonAsync("/control/emit", new
            {
                scenario = "gatewayDevice",
                room = "device-1",
                except = "nobody",
                @event = "CMD",
                args = new object?[] { new { action = "ping" } },
                timeoutMs = 1000,
                ack = true,
            });
            var delivered = await host.ReceiveTextUntilAsync(
                device.WebSocket,
                text => text.Contains("\"CMD\"", StringComparison.Ordinal));
            var cmd = ParseHeader(delivered, out _, out var cmdAckId);
            Assert.NotNull(cmdAckId);
            await host.SendTextAsync(device.WebSocket, $"43{cmdAckId}[{{\"ok\":true}}]");
            var completed = await WaitForEmitResultAsync(host, broadcast);
            Assert.True(completed.GetProperty("success").GetBoolean());
            Assert.Equal(1, completed.GetProperty("responses").GetArrayLength());

            var serverSide = await host.PostJsonAsync("/control/server-side-emit", new
            {
                scenario = "gatewayDevice",
                @event = "echo",
                args = new object?[] { "hello" },
                ack = true,
            });
            Assert.True(serverSide.GetProperty("ok").GetBoolean());
        }

        // Gateway API at /socket with CORS credentials + async middleware + subscribe/unsubscribe acks.
        using (var preflightRequest = new HttpRequestMessage(HttpMethod.Options, "/socket/?EIO=4&transport=polling"))
        {
            preflightRequest.Headers.TryAddWithoutValidation("Origin", "https://ui.example");
            preflightRequest.Headers.TryAddWithoutValidation("Access-Control-Request-Method", "GET");
            preflightRequest.Headers.TryAddWithoutValidation("Access-Control-Request-Headers", "x-custom");
            using var preflight = await host.Client.SendAsync(preflightRequest);
            Assert.Equal(HttpStatusCode.NoContent, preflight.StatusCode);
            Assert.Equal("*", preflight.Headers.GetValues("Access-Control-Allow-Origin").Single());
            Assert.Equal("true", preflight.Headers.GetValues("Access-Control-Allow-Credentials").Single());
            Assert.Equal("GET,POST,PUT,PATCH,DELETE", preflight.Headers.GetValues("Access-Control-Allow-Methods").Single());
        }

        await using (var api = await host.ConnectSocketIoAsync(
                         "/socket/?EIO=4&transport=websocket",
                         Json(new { token = "valid-token", uid = "user-1", clientType = "console-main" })))
        {
            await host.SendTextAsync(api.WebSocket, "421[\"subscribe\",{\"type\":\"MESSAGE\",\"event\":\"message\"}]");
            var subscribeAck = await host.ReceiveTextUntilAsync(
                api.WebSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal));
            Assert.Contains("\"result\":true", subscribeAck, StringComparison.Ordinal);
            await host.SendTextAsync(api.WebSocket, "422[\"unsubscribe\",{\"type\":\"MESSAGE\",\"event\":\"message\"}]");
            var unsubscribeAck = await host.ReceiveTextUntilAsync(
                api.WebSocket,
                text => text.StartsWith("432[", StringComparison.Ordinal));
            Assert.Contains("true", unsubscribeAck, StringComparison.Ordinal);

            var apiState = await host.GetJsonAsync("/control/state");
            var data = apiState.GetProperty("scenarios").GetProperty("gatewayApi").GetProperty("clients")
                .EnumerateArray()
                .First(client => client.GetProperty("socketId").GetString() == api.SocketId);
            Assert.Equal("valid-token-uid", data.GetProperty("data").GetProperty("uid").GetString());
            Assert.Equal("console-main", data.GetProperty("data").GetProperty("clientType").GetString());
        }

        // Registry at "/" with header auth sai/san/sau and serverSideEmit/fetch/ack.
        var registryHeaders = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase)
        {
            ["sai"] = TestHostTestSupport.Base64("app-1"),
            ["san"] = TestHostTestSupport.Base64("App One"),
            ["sau"] = TestHostTestSupport.Base64("http://app-1.local"),
        };
        await using (var registry = await host.ConnectSocketIoAsync(
                         "/?EIO=4&transport=websocket",
                         Json(new { token = "service-token", patterns = Array.Empty<object>(), events = new { } }),
                         registryHeaders))
        {
            await WaitForStateAsync(
                host,
                state => state.GetProperty("scenarios").GetProperty("registry").GetProperty("services")
                    .EnumerateArray()
                    .Any(service => service.GetProperty("appId").GetString() == "app-1"));

            await host.SendTextAsync(registry.WebSocket, "421[\"$SPE\",{\"latency\":7,\"tasks\":2,\"events\":{}}]");
            var pingAck = await host.ReceiveTextUntilAsync(
                registry.WebSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal));
            Assert.Equal("431[]", pingAck);

            var invoke = await host.PostJsonAsync("/control/emit", new
            {
                scenario = "registry",
                targetSocketId = registry.SocketId,
                @event = "$SIE",
                args = new object?[] { "{\"$SERVICE_ID\":\"app-1\"}" },
                timeoutMs = 1000,
                ack = true,
            });
            var invokeEvent = await host.ReceiveTextUntilAsync(
                registry.WebSocket,
                text => text.Contains("\"$SIE\"", StringComparison.Ordinal));
            var invokePacket = ParseHeader(invokeEvent, out _, out var invokeAckId);
            Assert.NotNull(invokeAckId);
            await host.SendTextAsync(registry.WebSocket, $"43{invokeAckId}[\"invoke-ok\"]");
            var invokeResult = await WaitForEmitResultAsync(host, invoke);
            Assert.True(invokeResult.GetProperty("success").GetBoolean());
            Assert.Equal("invoke-ok", invokeResult.GetProperty("args")[0].GetString());

            var fetch = await host.PostJsonAsync("/control/fetch", new
            {
                scenario = "registry",
                room = "app-1",
                timeoutMs = 1000,
            });
            Assert.Equal(1, fetch.GetProperty("sockets").GetArrayLength());

            var serverSide = await host.PostJsonAsync("/control/server-side-emit", new
            {
                scenario = "registry",
                @event = "$SPE",
                args = new object?[] { "from-test" },
                ack = false,
            });
            Assert.True(serverSide.GetProperty("ok").GetBoolean());
        }

        // RPC at /rpc/ with invoke ack callback object.
        await using (var rpc = await host.ConnectSocketIoAsync("/rpc/?EIO=4&transport=websocket"))
        {
            await host.SendTextAsync(
                rpc.WebSocket,
                "421[\"invoke\",{\"$rci\":\"run-1\",\"name\":\"echo\",\"args\":[\"hello\"]}]");
            var rpcAck = await host.ReceiveTextUntilAsync(
                rpc.WebSocket,
                text => text.StartsWith("431", StringComparison.Ordinal));
            var rpcJson = JsonDocument.Parse(rpcAck[3..]).RootElement[0].Clone();
            Assert.Equal(JsonValueKind.Null, rpcJson.GetProperty("error").ValueKind);
            Assert.Equal("hello", rpcJson.GetProperty("result").GetString());
        }

        // Terminal/electric at /SDTU: middleware, subscribe ack, server->client timeout emit ack, conn packet tracking.
        var terminalAuth = Json(new
        {
            configured = true,
            id = "terminal-1",
            version = "2.0.0",
            sn = "terminal-sn",
            key = "terminal-key",
            bc = "SDTU",
            model = "M1",
            name = "Terminal",
            isPaused = false,
            control = true,
            automation = true,
            encrypt = new { socket = false, serial = false },
        });
        await using (var terminal = await host.ConnectSocketIoAsync(
                         "/SDTU/?EIO=4&transport=websocket",
                         terminalAuth))
        {
            await host.SendTextAsync(terminal.WebSocket, "421[\"subscribe\",{\"type\":\"MESSAGE\",\"event\":\"message\"}]");
            var subscribeAck = await host.ReceiveTextUntilAsync(
                terminal.WebSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal));
            Assert.Contains("\"result\":true", subscribeAck, StringComparison.Ordinal);

            await host.SendTextAsync(terminal.WebSocket, "422[\"ping\",{\"name\":\"Terminal\",\"sdtus\":[]}]");
            var emit = await host.PostJsonAsync("/control/emit", new
            {
                scenario = "terminal",
                targetSocketId = terminal.SocketId,
                @event = "CMD",
                args = new object?[] { new { cmd = "system", action = "info" } },
                timeoutMs = 1000,
                ack = true,
            });
            var command = await host.ReceiveTextUntilAsync(
                terminal.WebSocket,
                text => text.Contains("\"CMD\"", StringComparison.Ordinal));
            var commandPacket = ParseHeader(command, out _, out var commandAckId);
            Assert.NotNull(commandAckId);
            Assert.Equal("system", commandPacket.GetProperty("args")[0].GetProperty("cmd").GetString());
            await host.SendTextAsync(terminal.WebSocket, $"43{commandAckId}[{{\"errno\":0,\"result\":{{\"ok\":true}}}}]");
            var result = await WaitForEmitResultAsync(host, emit);
            Assert.True(result.GetProperty("success").GetBoolean());
            Assert.Equal(0, result.GetProperty("args")[0].GetProperty("errno").GetInt32());

            var terminalState = await WaitForStateAsync(
                host,
                state => state.GetProperty("scenarios").GetProperty("terminal").GetProperty("sockets")
                    .EnumerateArray()
                    .Any(item => item.GetProperty("socketId").GetString() == terminal.SocketId
                        && item.GetProperty("connPackets").GetArrayLength() > 0));
            Assert.True(terminalState.GetProperty("scenarios").TryGetProperty("electric", out _));
        }
    }

    [Fact]
    public async Task ProtocolSuiteModes_ExposeExactSuitePathsConfigsAndHandlers()
    {
        await using (var eio = await TestHostProcess.StartAsync(
                         ["--mode", "eio-protocol-suite", "--urls", "http://127.0.0.1:0"]))
        {
            using (var handshake = await eio.Client.GetAsync("/engine.io/?EIO=4&transport=polling"))
            {
                Assert.Equal(HttpStatusCode.OK, handshake.StatusCode);
                var content = await handshake.Content.ReadAsStringAsync();
                Assert.StartsWith("0", content, StringComparison.Ordinal);
                var payload = JsonDocument.Parse(content[1..]).RootElement;
                Assert.Equal(300, payload.GetProperty("pingInterval").GetInt32());
                Assert.Equal(200, payload.GetProperty("pingTimeout").GetInt32());
                Assert.Equal(1_000_000, payload.GetProperty("maxPayload").GetInt64());
                Assert.Equal("websocket", payload.GetProperty("upgrades").EnumerateArray().Single().GetString());
            }

            using (var push = await eio.Client.PostAsync(
                       "/engine.io/?EIO=4&transport=polling",
                       new StringContent("4abc")))
            {
                Assert.Equal(HttpStatusCode.BadRequest, push.StatusCode);
            }

            await Assert.ThrowsAsync<WebSocketException>(async () =>
            {
                using var invalid = await eio.ConnectWebSocketAsync("/engine.io/?EIO=3&transport=websocket");
            });

            using var raw = await eio.ConnectWebSocketAsync("/engine.io/?EIO=4&transport=websocket");
            var open = await eio.ReceiveFrameAsync(raw, pongOnPing: false);
            Assert.StartsWith("0", open.Text, StringComparison.Ordinal);
            await eio.SendTextAsync(raw, "4hello");
            var echo = await eio.ReceiveTextUntilAsync(raw, text => text == "4hello");
            Assert.Equal("4hello", echo);
            await eio.SendBinaryAsync(raw, [1, 2, 3, 4]);
            var binary = await eio.ReceiveFrameAsync(raw, pongOnPing: true);
            while (binary.Type == WebSocketMessageType.Text)
            {
                binary = await eio.ReceiveFrameAsync(raw, pongOnPing: true);
            }

            Assert.Equal(new byte[] { 1, 2, 3, 4 }, binary.Bytes);

            var health = await eio.GetJsonAsync("/health");
            Assert.Equal("eio-protocol-suite", health.GetProperty("mode").GetString());
        }

        await using var sio = await TestHostProcess.StartAsync(
            ["--mode", "sio-protocol-suite", "--urls", "http://127.0.0.1:0"]);
        using (var preflight = await sio.Client.GetAsync("/socket.io/?EIO=4&transport=polling"))
        {
            Assert.Equal(HttpStatusCode.OK, preflight.StatusCode);
            var content = await preflight.Content.ReadAsStringAsync();
            Assert.StartsWith("0", content, StringComparison.Ordinal);
            var payload = JsonDocument.Parse(content[1..]).RootElement;
            Assert.Equal(300, payload.GetProperty("pingInterval").GetInt32());
            Assert.Equal(200, payload.GetProperty("pingTimeout").GetInt32());
            Assert.Equal(1_000_000, payload.GetProperty("maxPayload").GetInt64());
        }

        await using (var root = await sio.ConnectSocketIoAsync("/socket.io/?EIO=4&transport=websocket"))
        {
            var auth = await sio.ReceiveTextUntilAsync(
                root.WebSocket,
                text => text.StartsWith("42[\"auth\"", StringComparison.Ordinal));
            Assert.Equal("42[\"auth\",{}]", auth);

            await sio.SendTextAsync(root.WebSocket, "42[\"message\",1,\"2\",{\"3\":[true]}]");
            var messageBack = await sio.ReceiveTextUntilAsync(
                root.WebSocket,
                text => text.StartsWith("42[\"message-back\"", StringComparison.Ordinal));
            Assert.Equal("42[\"message-back\",1,\"2\",{\"3\":[true]}]", messageBack);

            await sio.SendTextAsync(root.WebSocket, "42456[\"message-with-ack\",1,\"2\",{\"3\":[false]}]");
            var ack = await sio.ReceiveTextUntilAsync(
                root.WebSocket,
                text => text.StartsWith("43456", StringComparison.Ordinal));
            Assert.Equal("43456[1,\"2\",{\"3\":[false]}]", ack);

            await sio.SendTextAsync(root.WebSocket, "40/custom,{\"token\":\"abc\"}");
            var customAck = await sio.ReceiveTextUntilAsync(
                root.WebSocket,
                text => text.StartsWith("40/custom,", StringComparison.Ordinal));
            Assert.StartsWith("40/custom,", customAck, StringComparison.Ordinal);
            var customAuth = await sio.ReceiveTextUntilAsync(
                root.WebSocket,
                text => text.StartsWith("42/custom,[\"auth\"", StringComparison.Ordinal));
            Assert.Equal("42/custom,[\"auth\",{\"token\":\"abc\"}]", customAuth);

            await sio.SendTextAsync(root.WebSocket, "40/random");
            var unknown = await sio.ReceiveTextUntilAsync(
                root.WebSocket,
                text => text.StartsWith("44/random", StringComparison.Ordinal));
            Assert.Equal("44/random,{\"message\":\"Invalid namespace\"}", unknown);

            await sio.SendTextAsync(root.WebSocket, "4abc");
            var closed = await sio.ReceiveFrameAsync(root.WebSocket, pongOnPing: false);
            Assert.Equal(WebSocketMessageType.Close, closed.Type);
        }

        var healthAfterMalformed = await sio.GetJsonAsync("/health");
        Assert.Equal("sio-protocol-suite", healthAfterMalformed.GetProperty("mode").GetString());
    }

    [Fact]
    public async Task ControlEndpoints_ManageManagedListenerAndReportRedisRejectionsWithoutCrash()
    {
        await using var host = await TestHostProcess.StartAsync(["--urls", "http://127.0.0.1:0", "--mode", "all"]);

        var started = await host.PostJsonAsync("/control/listener/start", new { host = "127.0.0.1", port = 0, path = "/managed/" });
        Assert.True(started.GetProperty("running").GetBoolean());
        var managedUrl = started.GetProperty("url").GetString()!;
        Assert.StartsWith("http://", managedUrl, StringComparison.Ordinal);
        var managedPort = new Uri(managedUrl).Port;

        using (var ws = new ClientWebSocket())
        {
            await ws.ConnectAsync(new Uri($"ws://127.0.0.1:{managedPort}/managed/?EIO=4&transport=websocket"), CancellationToken.None);
            var buffer = new byte[4096];
            var open = await ws.ReceiveAsync(buffer, CancellationToken.None);
            Assert.StartsWith("0", Encoding.UTF8.GetString(buffer, 0, open.Count), StringComparison.Ordinal);
            await ws.SendAsync(Encoding.UTF8.GetBytes("40"), WebSocketMessageType.Text, true, CancellationToken.None);
            await ws.SendAsync(
                Encoding.UTF8.GetBytes("421[\"echo\",\"managed\"]"),
                WebSocketMessageType.Text,
                true,
                CancellationToken.None);
            string? echo = null;
            using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
            while (echo is null)
            {
                var result = await ws.ReceiveAsync(buffer, cts.Token);
                var text = Encoding.UTF8.GetString(buffer, 0, result.Count);
                if (text.StartsWith("431[", StringComparison.Ordinal))
                {
                    echo = text;
                }
            }

            Assert.Equal("431[\"managed\"]", echo);
            await ws.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", CancellationToken.None);
        }

        var paused = await host.PostJsonAsync("/control/listener/pause", new { });
        Assert.True(paused.GetProperty("paused").GetBoolean());
        Assert.False(paused.GetProperty("running").GetBoolean());
        await AssertPortClosedAsync(managedPort);

        var restarted = await host.PostJsonAsync("/control/listener/restart", new { });
        Assert.True(restarted.GetProperty("running").GetBoolean());
        var restartedPort = restarted.GetProperty("port").GetInt32();

        var rebound = await host.PostJsonAsync("/control/listener/rebind", new { host = "127.0.0.1", port = 0, path = "/managed2/" });
        Assert.True(rebound.GetProperty("running").GetBoolean());
        Assert.Equal("/managed2/", rebound.GetProperty("path").GetString());
        Assert.NotEqual(restartedPort, rebound.GetProperty("port").GetInt32());
        await AssertPortClosedAsync(restartedPort);

        var stopped = await host.PostJsonAsync("/control/listener/stop", new { });
        Assert.False(stopped.GetProperty("running").GetBoolean());
        await AssertPortClosedAsync(rebound.GetProperty("port").GetInt32());

        // Redis adapter enablement with an invalid port fails cleanly (no Redis required in default modes).
        using (var badRedisContent = new StringContent(
                   "{\"enabled\":true,\"host\":\"127.0.0.1\",\"port\":-1}",
                   Encoding.UTF8,
                   "application/json"))
        using (var badRedis = await host.Client.PostAsync("/control/redis", badRedisContent))
        {
            Assert.Equal(HttpStatusCode.BadRequest, badRedis.StatusCode);
            Assert.Contains("port", await badRedis.Content.ReadAsStringAsync(), StringComparison.OrdinalIgnoreCase);
        }

        var redisState = await host.GetJsonAsync("/control/redis");
        Assert.False(redisState.GetProperty("enabled").GetBoolean());
        var health = await host.GetJsonAsync("/health");
        Assert.Equal("ok", health.GetProperty("status").GetString());
    }

    [Fact]
    public async Task FailureModes_InvalidModeAndOccupiedPortExitNonZeroWithClearMessage()
    {
        var invalidReady = Path.Combine(Path.GetTempPath(), $"socketio-testhost-invalid-{Guid.NewGuid():N}.ready");
        var (invalidCode, invalidOut, invalidErr) = await TestHostProcess.RunToExitAsync(
            ["--mode", "not-a-mode", "--ready-file", invalidReady]);
        Assert.NotEqual(0, invalidCode);
        Assert.Contains("mode", invalidOut + invalidErr, StringComparison.OrdinalIgnoreCase);
        Assert.False(File.Exists(invalidReady));

        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var occupiedPort = ((IPEndPoint)listener.LocalEndpoint).Port;
        var occupiedReady = Path.Combine(Path.GetTempPath(), $"socketio-testhost-busy-{Guid.NewGuid():N}.ready");
        var (busyCode, busyOut, busyErr) = await TestHostProcess.RunToExitAsync(
            ["--mode", "all", "--urls", $"http://127.0.0.1:{occupiedPort}", "--ready-file", occupiedReady]);
        Assert.NotEqual(0, busyCode);
        Assert.Contains("bind", busyOut + busyErr, StringComparison.OrdinalIgnoreCase);
        Assert.False(File.Exists(occupiedReady));
    }

    [Fact]
    public async Task MalformedClientPackets_CloseOnlyOffendingConnectionAndHostStaysAlive()
    {
        await using var host = await TestHostProcess.StartAsync(["--urls", "http://127.0.0.1:0", "--mode", "all"]);

        using (var bad = await host.ConnectWebSocketAsync("/socket.io/?EIO=4&transport=websocket"))
        {
            var open = await host.ReceiveFrameAsync(bad, pongOnPing: false);
            Assert.StartsWith("0", open.Text, StringComparison.Ordinal);
            await host.SendTextAsync(bad, "40");
            await host.ReceiveTextUntilAsync(bad, text => text.StartsWith("40", StringComparison.Ordinal));
            await host.SendTextAsync(bad, "4abc");
            var closed = await host.ReceiveFrameAsync(bad, pongOnPing: false);
            Assert.Equal(WebSocketMessageType.Close, closed.Type);
        }

        var health = await host.GetJsonAsync("/health");
        Assert.Equal("ok", health.GetProperty("status").GetString());

        await using var good = await host.ConnectSocketIoAsync("/rpc/?EIO=4&transport=websocket");
        await host.SendTextAsync(good.WebSocket, "421[\"invoke\",{\"$rci\":\"r2\",\"name\":\"ping\",\"args\":[]}]");
        var ack = await host.ReceiveTextUntilAsync(good.WebSocket, text => text.StartsWith("431", StringComparison.Ordinal));
        Assert.Contains("\"result\":\"pong\"", ack, StringComparison.Ordinal);
    }

    private static string Json(object value) => TestHostTestSupport.Json(value);

    private static async Task<JsonElement> WaitForStateAsync(
        TestHostProcess host,
        Func<JsonElement, bool> predicate,
        CancellationToken cancellationToken = default)
    {
        using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(8));
        using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
        while (!linked.IsCancellationRequested)
        {
            var state = await host.GetJsonAsync("/control/state", linked.Token);
            if (predicate(state))
            {
                return state;
            }

            // Bounded harness wait for async server-side event/state propagation.
            await Task.Delay(25, linked.Token);
        }

        throw new Xunit.Sdk.XunitException("Timed out waiting for TestHost state condition.");
    }

    private static async Task<JsonElement> WaitForEmitResultAsync(
        TestHostProcess host,
        JsonElement initial,
        CancellationToken cancellationToken = default)
    {
        if (initial.TryGetProperty("pending", out var pending) && pending.ValueKind == JsonValueKind.True)
        {
            var requestId = initial.GetProperty("requestId").GetString();
            using var timeout = new CancellationTokenSource(TimeSpan.FromSeconds(8));
            using var linked = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeout.Token);
            while (!linked.IsCancellationRequested)
            {
                var current = await host.GetJsonAsync($"/control/emit/{requestId}", linked.Token);
                if (current.TryGetProperty("pending", out var stillPending) && stillPending.ValueKind == JsonValueKind.False)
                {
                    return current;
                }

                // Bounded harness wait for control emit completion state propagation.
                await Task.Delay(25, linked.Token);
            }

            throw new Xunit.Sdk.XunitException("Timed out waiting for control emit completion.");
        }

        return initial;
    }

    private static JsonElement ParseHeader(string header, out int attachmentCount, out int? ackId)
    {
        var raw = header;
        Assert.True(raw.StartsWith("42", StringComparison.Ordinal) || raw.StartsWith("45", StringComparison.Ordinal), $"Unexpected event header '{raw}'");
        var index = 2;
        attachmentCount = 0;
        if (raw[1] == '5')
        {
            var dash = raw.IndexOf('-', index);
            Assert.True(dash > index, $"Missing attachment count in '{raw}'");
            attachmentCount = int.Parse(raw[index..dash], System.Globalization.CultureInfo.InvariantCulture);
            index = dash + 1;
        }

        ackId = null;
        var payloadStart = raw.IndexOf('[', index);
        Assert.True(payloadStart >= 0, $"Missing payload array in '{raw}'");
        if (payloadStart > index)
        {
            ackId = int.Parse(raw[index..payloadStart], System.Globalization.CultureInfo.InvariantCulture);
        }

        var payload = JsonDocument.Parse(raw[payloadStart..]).RootElement;
        var eventName = payload[0].GetString();
        return JsonDocument.Parse(JsonSerializer.Serialize(new
        {
            @event = eventName,
            args = payload.EnumerateArray().Skip(1).ToArray(),
        })).RootElement.Clone();
    }

    private static async Task AssertPortClosedAsync(int port)
    {
        var closed = false;
        for (var attempt = 0; attempt < 20; attempt++)
        {
            using var client = new TcpClient();
            try
            {
                await client.ConnectAsync(IPAddress.Loopback, port).WaitAsync(TimeSpan.FromMilliseconds(250));
                // Bounded harness wait for listener socket release after shutdown.
                await Task.Delay(25);
            }
            catch (Exception)
            {
                closed = true;
                break;
            }
        }

        Assert.True(closed, $"Port {port} is still accepting connections after listener stop.");
    }
}
