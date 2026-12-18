using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.AspNetCore.Http;
using Queeny.Registry.Protocol.AspNetCore;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;
using CoreSocketIoServer = Queeny.Registry.Protocol.SocketIo.SocketIoServer;

namespace Queeny.Registry.Protocol.Tests.AspNetCore;

[Trait("Category", "StandaloneHost")]
public sealed class StandaloneHostTests
{
    [Fact]
    public async Task HttpPortZero_ReportsBoundAddress_SupportsPollingAndWebSocket_StopClosesAndReleasesPort()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
            cts.Token);
        try
        {
            Assert.Equal(SocketIoStandaloneHostState.Running, host.State);
            Assert.True(host.IsRunning);
            Assert.True(host.IsListening);
            Assert.False(host.IsPaused);
            Assert.NotNull(host.BoundAddress);
            Assert.NotNull(host.BaseAddress);
            Assert.NotNull(host.BoundEndPoint);

            var boundUri = new Uri(host.BoundAddress!, UriKind.Absolute);
            Assert.Equal("http", boundUri.Scheme);
            Assert.Equal("127.0.0.1", boundUri.Host);
            Assert.True(host.BoundPort > 0);
            Assert.Equal(boundUri.Port, host.BoundPort);
            Assert.Equal(host.BoundPort, host.BoundEndPoint!.Port);
            Assert.Equal(host.BoundPort, host.BaseAddress!.Port);
            Assert.Equal("/socket.io/", host.Path);

            using var client = CreateHttpClient(host.BoundAddress!);
            var (sid, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/socket.io/?EIO=4&transport=polling&t=1",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);

            using (var connectResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "40",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connectResponse.StatusCode);
                Assert.Equal("ok", await connectResponse.Content.ReadAsStringAsync(cts.Token));
            }

            var connectAck = await SocketIoTestClient.PollingGetTextAsync(client, "/socket.io/", sid, cts.Token);
            Assert.StartsWith("40", connectAck, StringComparison.Ordinal);

            using (var eventResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "421[\"ping\",\"poll\"]",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, eventResponse.StatusCode);
            }

            var pollingAck = await SocketIoTestClient.PollingGetTextAsync(client, "/socket.io/", sid, cts.Token);
            Assert.Contains("431[", pollingAck, StringComparison.Ordinal);
            Assert.Contains("pong:poll", pollingAck, StringComparison.Ordinal);

            using (var closeResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "1",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, closeResponse.StatusCode);
            }

            var webSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket&t=2"),
                cts.Token);
            try
            {
                await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"ws\"]", cts.Token);
                var wsAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                    webSocket,
                    text => text.StartsWith("431[", StringComparison.Ordinal),
                    cts.Token);
                Assert.Contains("pong:ws", wsAck, StringComparison.Ordinal);
                Assert.Equal(1, host.ClientsCount);

                await host.StopAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(5));
                Assert.Equal(SocketIoStandaloneHostState.Stopped, host.State);
                Assert.False(host.IsRunning);
                Assert.False(host.IsListening);
                Assert.Null(host.BoundAddress);
                Assert.Null(host.BaseAddress);
                Assert.Null(host.BoundEndPoint);
                Assert.Equal(0, host.BoundPort);

                await AssertWebSocketClosedAsync(webSocket, cts.Token);
            }
            finally
            {
                webSocket.Dispose();
            }

            await AssertPortReleasableAsync(boundUri.Port, cts.Token);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Https_WithX509Certificate2_SupportsPollingAndWebSocket()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        using var testCertificate = TestCertificate.Create("x509-host");
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions
            {
                Host = "127.0.0.1",
                Port = 0,
                UseTls = true,
                Certificate = testCertificate.Certificate,
            },
            cts.Token);
        try
        {
            Assert.StartsWith("https://", host.BoundAddress, StringComparison.Ordinal);
            string? presentedThumbprint = null;
            using var client = CreateHttpClient(host.BoundAddress!, value => presentedThumbprint = value);

            var (sid, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);
            Assert.Equal(testCertificate.Certificate.Thumbprint, presentedThumbprint);

            using (var connectResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "40",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connectResponse.StatusCode);
            }

            using (var closeResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "1",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, closeResponse.StatusCode);
            }

            using var webSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(webSocket, "421[\"ping\",\"tls\"]", cts.Token);
            var ack = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:tls", ack, StringComparison.Ordinal);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Https_WithPemCertificateFileAndKey_SupportsPollingAndWebSocket()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        using var testCertificate = TestCertificate.Create("pem-host");
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions
            {
                Host = "127.0.0.1",
                Port = 0,
                UseTls = true,
                CertificateFile = testCertificate.CertPemPath,
                CertificateKeyFile = testCertificate.KeyPemPath,
            },
            cts.Token);
        try
        {
            string? presentedThumbprint = null;
            using var client = CreateHttpClient(host.BoundAddress!, value => presentedThumbprint = value);
            var (_, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);
            Assert.Equal(testCertificate.Certificate.Thumbprint, presentedThumbprint);

            using var webSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            Assert.Equal(WebSocketState.Open, webSocket.State);
            await webSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Https_WithPfxFile_SupportsHandshake()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        using var testCertificate = TestCertificate.Create("pfx-host");
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions
            {
                Host = "127.0.0.1",
                Port = 0,
                UseTls = true,
                PfxFile = testCertificate.PfxPath,
                CertificatePassword = testCertificate.Password,
            },
            cts.Token);
        try
        {
            string? presentedThumbprint = null;
            using var client = CreateHttpClient(host.BoundAddress!, value => presentedThumbprint = value);
            var (_, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);
            Assert.Equal(testCertificate.Certificate.Thumbprint, presentedThumbprint);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Rebind_ReloadsTlsCertificate_AndReleasesOldPort()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        using var certificateA = TestCertificate.Create("tls-reload-a");
        using var certificateB = TestCertificate.Create("tls-reload-b");
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions
            {
                Host = "127.0.0.1",
                Port = 0,
                UseTls = true,
                CertificateFile = certificateA.CertPemPath,
                CertificateKeyFile = certificateA.KeyPemPath,
            },
            cts.Token);
        try
        {
            var firstPort = host.BoundPort;
            string? seen = null;
            using (var clientA = CreateHttpClient(host.BoundAddress!, value => seen = value))
            {
                await SocketIoTestClient.PollingHandshakeAsync(
                    clientA,
                    "/socket.io/?EIO=4&transport=polling",
                    cts.Token);
            }

            Assert.Equal(certificateA.Certificate.Thumbprint, seen);

            var newPort = GetFreePort();
            await host.RebindAsync(
                new SocketIoStandaloneHostOptions
                {
                    Host = "127.0.0.1",
                    Port = newPort,
                    UseTls = true,
                    CertificateFile = certificateB.CertPemPath,
                    CertificateKeyFile = certificateB.KeyPemPath,
                },
                cts.Token);

            Assert.Equal(SocketIoStandaloneHostState.Running, host.State);
            Assert.Equal(newPort, host.BoundPort);
            Assert.Null(host.LastError);
            await AssertPortReleasableAsync(firstPort, cts.Token);

            seen = null;
            using (var clientB = CreateHttpClient(host.BoundAddress!, value => seen = value))
            {
                await SocketIoTestClient.PollingHandshakeAsync(
                    clientB,
                    "/socket.io/?EIO=4&transport=polling",
                    cts.Token);
            }

            Assert.Equal(certificateB.Certificate.Thumbprint, seen);
            Assert.NotEqual(certificateA.Certificate.Thumbprint, certificateB.Certificate.Thumbprint);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task StartOnOccupiedPort_SurfacesBindError_AndLeavesNoHost()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        using var blocker = new TcpListener(IPAddress.Loopback, 0);
        blocker.Start();
        var busyPort = ((IPEndPoint)blocker.LocalEndpoint).Port;
        var server = CreateEchoServer();
        try
        {
            var exception = await Assert.ThrowsAnyAsync<Exception>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = busyPort },
                cts.Token));
            Assert.False(string.IsNullOrWhiteSpace(exception.Message));
        }
        finally
        {
            blocker.Stop();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }

        await AssertPortReleasableAsync(busyPort, cts.Token);

        var recoveryServer = CreateEchoServer();
        var recoveryHost = await SocketIoStandaloneHost.StartAsync(
            recoveryServer,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = busyPort },
            cts.Token);
        try
        {
            Assert.Equal(busyPort, recoveryHost.BoundPort);
            Assert.True(recoveryHost.IsRunning);
        }
        finally
        {
            await recoveryHost.DisposeAsync();
            await recoveryServer.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }

        await AssertPortReleasableAsync(busyPort, cts.Token);
    }

    [Fact]
    public async Task RebindToOccupiedPort_SurfacesError_RecordsState_AndRestartRecovers()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
            cts.Token);
        try
        {
            var oldPort = host.BoundPort;
            using var blocker = new TcpListener(IPAddress.Loopback, 0);
            blocker.Start();
            var busyPort = ((IPEndPoint)blocker.LocalEndpoint).Port;

            var exception = await Assert.ThrowsAnyAsync<Exception>(() => host.RebindAsync(
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = busyPort },
                cts.Token));
            Assert.False(string.IsNullOrWhiteSpace(exception.Message));
            Assert.False(string.IsNullOrWhiteSpace(host.LastError));
            Assert.Equal(SocketIoStandaloneHostState.Faulted, host.State);
            Assert.False(host.IsRunning);
            Assert.Null(host.BoundAddress);
            await AssertPortReleasableAsync(oldPort, cts.Token);

            await Assert.ThrowsAnyAsync<Exception>(() => host.RestartAsync(cts.Token));
            Assert.Equal(SocketIoStandaloneHostState.Faulted, host.State);
            Assert.False(string.IsNullOrWhiteSpace(host.LastError));

            blocker.Stop();
            await host.RestartAsync(cts.Token);
            Assert.Equal(SocketIoStandaloneHostState.Running, host.State);
            Assert.True(host.IsRunning);
            Assert.Equal(busyPort, host.BoundPort);
            Assert.Null(host.LastError);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Pause_StopsAcceptingAndClosesConnections_RestartResumes()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var port = GetFreePort();
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = port },
            cts.Token);
        try
        {
            var webSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            try
            {
                Assert.Equal(1, host.ClientsCount);
                await host.PauseAsync(cts.Token);
                Assert.Equal(SocketIoStandaloneHostState.Paused, host.State);
                Assert.True(host.IsPaused);
                Assert.False(host.IsRunning);
                Assert.False(host.IsListening);
                Assert.Null(host.BoundAddress);
                await AssertWebSocketClosedAsync(webSocket, cts.Token);
            }
            finally
            {
                webSocket.Dispose();
            }

            await AssertTcpConnectFailsAsync(port, cts.Token);
            await AssertPortReleasableAsync(port, cts.Token);

            await host.RestartAsync(cts.Token);
            Assert.Equal(SocketIoStandaloneHostState.Running, host.State);
            Assert.False(host.IsPaused);
            Assert.True(host.IsRunning);
            Assert.Equal(port, host.BoundPort);
            Assert.NotNull(host.BoundAddress);

            using var restartedWs = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(restartedWs, "421[\"ping\",\"resumed\"]", cts.Token);
            var ack = await SocketIoTestClient.ReceiveUntilTextAsync(
                restartedWs,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:resumed", ack, StringComparison.Ordinal);
            await restartedWs.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Rebind_ChangesHostPortPath_AndClosesOldConnections()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer("/socket.io/");
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
            cts.Token);
        try
        {
            var oldPort = host.BoundPort;
            var webSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            try
            {
                var newPort = GetFreePort();
                await host.RebindAsync(
                    new SocketIoStandaloneHostOptions
                    {
                        Host = "localhost",
                        Port = newPort,
                        Path = "/custom",
                    },
                    cts.Token);

                Assert.Equal(SocketIoStandaloneHostState.Running, host.State);
                Assert.Equal(newPort, host.BoundPort);
                Assert.Equal("/custom/", host.Path);
                Assert.Equal("localhost", host.Options.Host);
                await AssertWebSocketClosedAsync(webSocket, cts.Token);
                await AssertPortReleasableAsync(oldPort, cts.Token);
            }
            finally
            {
                webSocket.Dispose();
            }

            using var client = CreateHttpClient(host.BoundAddress!);
            using (var oldPath = await client.GetAsync("/socket.io/?EIO=4&transport=polling", cts.Token))
            {
                Assert.Equal(HttpStatusCode.NotFound, oldPath.StatusCode);
            }

            var (_, openBody) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/custom/?EIO=4&transport=polling",
                cts.Token);
            Assert.StartsWith("0", openBody, StringComparison.Ordinal);

            using var newWebSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/custom/?EIO=4&transport=websocket"),
                cts.Token);
            await SocketIoTestClient.SendTextAsync(newWebSocket, "421[\"ping\",\"rebind\"]", cts.Token);
            var ack = await SocketIoTestClient.ReceiveUntilTextAsync(
                newWebSocket,
                text => text.StartsWith("431[", StringComparison.Ordinal),
                cts.Token);
            Assert.Contains("pong:rebind", ack, StringComparison.Ordinal);
            await newWebSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "done", cts.Token);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task AttachedServerCloseAsync_DoesNotStopStandaloneHost()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
            cts.Token);
        try
        {
            var boundAddress = host.BoundAddress;
            var boundPort = host.BoundPort;

            await server.CloseAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(5));

            Assert.Equal(SocketIoStandaloneHostState.Running, host.State);
            Assert.True(host.IsRunning);
            Assert.True(host.IsListening);
            Assert.Equal(boundAddress, host.BoundAddress);
            Assert.Equal(boundPort, host.BoundPort);

            using var client = CreateHttpClient(boundAddress!);
            using (var response = await client.GetAsync("/not-socket-io", cts.Token))
            {
                Assert.Equal(HttpStatusCode.NotFound, response.StatusCode);
            }

            await host.StopAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(SocketIoStandaloneHostState.Stopped, host.State);
            Assert.Null(host.BoundAddress);
            await AssertPortReleasableAsync(boundPort, cts.Token);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task InvalidCertPortHostOrPath_FailsClearly_WithNoListenerLeft()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer();
        try
        {
            var port = GetFreePort();

            var missingCert = await Assert.ThrowsAsync<FileNotFoundException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions
                {
                    Host = "127.0.0.1",
                    Port = port,
                    UseTls = true,
                    CertificateFile = Path.Combine(Path.GetTempPath(), $"missing-{Guid.NewGuid():N}.pem"),
                    CertificateKeyFile = Path.Combine(Path.GetTempPath(), $"missing-{Guid.NewGuid():N}.key"),
                },
                cts.Token));
            Assert.False(string.IsNullOrWhiteSpace(missingCert.Message));
            await AssertPortReleasableAsync(port, cts.Token);

            var noCert = await Assert.ThrowsAsync<InvalidOperationException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = port, UseTls = true },
                cts.Token));
            Assert.Contains("certificate", noCert.Message, StringComparison.OrdinalIgnoreCase);
            await AssertPortReleasableAsync(port, cts.Token);

            using var certWithoutKey = TestCertificate.Create("no-key");
            var certOnlyPath = Path.Combine(Path.GetTempPath(), $"cert-only-{Guid.NewGuid():N}.pem");
            await File.WriteAllTextAsync(certOnlyPath, certWithoutKey.CertPem, cts.Token);
            try
            {
                var noKey = await Assert.ThrowsAsync<InvalidOperationException>(() => SocketIoStandaloneHost.StartAsync(
                    server,
                    new SocketIoStandaloneHostOptions
                    {
                        Host = "127.0.0.1",
                        Port = port,
                        UseTls = true,
                        CertificateFile = certOnlyPath,
                    },
                    cts.Token));
                Assert.Contains("private key", noKey.Message, StringComparison.OrdinalIgnoreCase);
                await AssertPortReleasableAsync(port, cts.Token);
            }
            finally
            {
                File.Delete(certOnlyPath);
            }

            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = -1 },
                cts.Token));
            await Assert.ThrowsAsync<ArgumentOutOfRangeException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 70_000 },
                cts.Token));
            await Assert.ThrowsAsync<ArgumentException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "not a valid host name", Port = port },
                cts.Token));
            await Assert.ThrowsAsync<ArgumentException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = port, Path = "relative" },
                cts.Token));
            await AssertPortReleasableAsync(port, cts.Token);
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task ClientsCountAndConnectionErrorHooks_ReflectLifecycle()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer();
        var errors = new List<int>();
        var errorSeen = new TaskCompletionSource<int>(TaskCreationOptions.RunContinuationsAsynchronously);
        var closedSeen = new TaskCompletionSource<string>(TaskCreationOptions.RunContinuationsAsynchronously);
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
            cts.Token);
        try
        {
            host.ConnectionError += args =>
            {
                lock (errors)
                {
                    errors.Add(args.CodeValue);
                }

                errorSeen.TrySetResult(args.CodeValue);
            };
            host.ConnectionClosed += (_, reason, _) => closedSeen.TrySetResult(reason);

            using var client = CreateHttpClient(host.BoundAddress!);
            using (var invalid = await client.GetAsync("/socket.io/?EIO=3&transport=polling", cts.Token))
            {
                Assert.Equal(HttpStatusCode.BadRequest, invalid.StatusCode);
            }

            var code = await errorSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.Equal(5, code);
            Assert.Equal(0, host.ClientsCount);

            var (sid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            Assert.Equal(1, host.ClientsCount);

            using (var connectResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "40",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connectResponse.StatusCode);
            }

            using (var closeResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "1",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, closeResponse.StatusCode);
            }

            var reason = await closedSeen.Task.WaitAsync(TimeSpan.FromSeconds(5));
            Assert.False(string.IsNullOrWhiteSpace(reason));
            Assert.Equal(0, host.ClientsCount);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task Stop_WithPendingPollingAndActiveWebSocket_ClosesWithoutHang_AndDisposeIsIdempotent()
    {
        using var cts = SocketIoTestClient.NewTimeout();
        var server = CreateEchoServer();
        var host = await SocketIoStandaloneHost.StartAsync(
            server,
            new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
            cts.Token);
        try
        {
            var port = host.BoundPort;
            using var client = CreateHttpClient(host.BoundAddress!);
            var (sid, _) = await SocketIoTestClient.PollingHandshakeAsync(
                client,
                "/socket.io/?EIO=4&transport=polling",
                cts.Token);
            using (var connectResponse = await SocketIoTestClient.PollingPostAsync(
                       client,
                       "/socket.io/",
                       sid,
                       "40",
                       cts.Token))
            {
                Assert.Equal(HttpStatusCode.OK, connectResponse.StatusCode);
            }

            var connectAck = await SocketIoTestClient.PollingGetTextAsync(client, "/socket.io/", sid, cts.Token);
            Assert.StartsWith("40", connectAck, StringComparison.Ordinal);

            var pendingGet = client.GetAsync(
                $"/socket.io/?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}",
                cts.Token);

            var webSocket = await ConnectSocketIoWebSocketAsync(
                BuildWebSocketUri(host.BoundAddress!, "/socket.io/?EIO=4&transport=websocket"),
                cts.Token);
            try
            {
                await host.StopAsync(cts.Token).WaitAsync(TimeSpan.FromSeconds(5));
                await AssertWebSocketClosedAsync(webSocket, cts.Token);
            }
            finally
            {
                webSocket.Dispose();
            }

            try
            {
                using var response = await pendingGet.WaitAsync(TimeSpan.FromSeconds(5));
            }
            catch (HttpRequestException)
            {
            }
            catch (OperationCanceledException) when (!cts.IsCancellationRequested)
            {
            }

            await AssertPortReleasableAsync(port, cts.Token);

            await host.DisposeAsync();
            await host.DisposeAsync();
            await host.StopAsync(cts.Token);
            Assert.Equal(SocketIoStandaloneHostState.Stopped, host.State);
        }
        finally
        {
            await host.DisposeAsync();
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    [Fact]
    public async Task StartAsync_PreCanceledToken_ThrowsWithoutStartingHost()
    {
        var server = CreateEchoServer();
        try
        {
            using var canceled = new CancellationTokenSource();
            canceled.Cancel();
            await Assert.ThrowsAnyAsync<OperationCanceledException>(() => SocketIoStandaloneHost.StartAsync(
                server,
                new SocketIoStandaloneHostOptions { Host = "127.0.0.1", Port = 0 },
                canceled.Token));
        }
        finally
        {
            await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(5));
        }
    }

    private static CoreSocketIoServer CreateEchoServer(string path = "/socket.io/")
    {
        var server = new CoreSocketIoServer(new SocketIoServerOptions { Path = path });
        server.OnConnection(socket =>
        {
            socket.On("ping", context =>
            {
                if (context.Ack is null)
                {
                    return Task.CompletedTask;
                }

                var arg = context.Args.Length > 0 && context.Args[0] is string text ? text : string.Empty;
                return context.Ack(new object?[] { $"pong:{arg}" });
            });
            return Task.CompletedTask;
        });
        return server;
    }

    private static HttpClient CreateHttpClient(string baseAddress, Action<string?>? captureThumbprint = null)
    {
        var handler = new HttpClientHandler();
        if (baseAddress.StartsWith("https://", StringComparison.OrdinalIgnoreCase))
        {
            handler.ServerCertificateCustomValidationCallback = (_, certificate, _, _) =>
            {
                captureThumbprint?.Invoke(certificate?.Thumbprint);
                return true;
            };
        }

        var normalized = baseAddress.EndsWith('/') ? baseAddress : baseAddress + "/";
        return new HttpClient(handler)
        {
            BaseAddress = new Uri(normalized, UriKind.Absolute),
            Timeout = TimeSpan.FromSeconds(10),
        };
    }

    private static Uri BuildWebSocketUri(string boundAddress, string pathAndQuery)
    {
        var uri = new Uri(boundAddress, UriKind.Absolute);
        var builder = new UriBuilder(uri)
        {
            Scheme = uri.Scheme == Uri.UriSchemeHttps ? "wss" : "ws",
            Path = string.Empty,
        };
        var authority = builder.Uri.GetLeftPart(UriPartial.Authority);
        return new Uri(authority + pathAndQuery, UriKind.Absolute);
    }

    private static async Task<WebSocket> ConnectSocketIoWebSocketAsync(Uri uri, CancellationToken cancellationToken)
    {
        var webSocket = new ClientWebSocket();
        if (string.Equals(uri.Scheme, "wss", StringComparison.OrdinalIgnoreCase))
        {
            webSocket.Options.RemoteCertificateValidationCallback = (_, _, _, _) => true;
        }

        try
        {
            await webSocket.ConnectAsync(uri, cancellationToken).ConfigureAwait(false);
            var openPacket = await SocketIoTestClient.ReceiveTextAsync(webSocket, cancellationToken).ConfigureAwait(false);
            Assert.StartsWith("0", openPacket, StringComparison.Ordinal);
            await SocketIoTestClient.SendTextAsync(webSocket, "40", cancellationToken).ConfigureAwait(false);
            var connectAck = await SocketIoTestClient.ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("40", StringComparison.Ordinal),
                cancellationToken).ConfigureAwait(false);
            Assert.StartsWith("40", connectAck, StringComparison.Ordinal);
            return webSocket;
        }
        catch
        {
            webSocket.Dispose();
            throw;
        }
    }

    private static async Task AssertWebSocketClosedAsync(WebSocket webSocket, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        var buffer = new byte[4096];
        while (true)
        {
            if (webSocket.State is WebSocketState.Closed or WebSocketState.Aborted or WebSocketState.None)
            {
                return;
            }

            try
            {
                var result = await webSocket.ReceiveAsync(buffer, timeout.Token).ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    return;
                }
            }
            catch (WebSocketException)
            {
                return;
            }
            catch (ObjectDisposedException)
            {
                return;
            }
        }
    }

    private static async Task AssertPortReleasableAsync(int port, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        using var listener = new TcpListener(IPAddress.Loopback, port);
        listener.Start();
        listener.Stop();
        await Task.CompletedTask;
    }

    private static async Task AssertTcpConnectFailsAsync(int port, CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        using var client = new TcpClient();
        await Assert.ThrowsAnyAsync<SocketException>(async () =>
        {
            await client.ConnectAsync(IPAddress.Loopback, port, timeout.Token).ConfigureAwait(false);
        }).WaitAsync(TimeSpan.FromSeconds(5));
    }

    private static int GetFreePort()
    {
        using var listener = new TcpListener(IPAddress.Loopback, 0);
        listener.Start();
        var port = ((IPEndPoint)listener.LocalEndpoint).Port;
        listener.Stop();
        return port;
    }

    private sealed class TestCertificate : IDisposable
    {
        private readonly string _directory;
        private bool _disposed;

        private TestCertificate(
            X509Certificate2 certificate,
            string directory,
            string certPemPath,
            string keyPemPath,
            string pfxPath,
            string certPem,
            string password)
        {
            Certificate = certificate;
            _directory = directory;
            CertPemPath = certPemPath;
            KeyPemPath = keyPemPath;
            PfxPath = pfxPath;
            CertPem = certPem;
            Password = password;
        }

        public X509Certificate2 Certificate { get; }

        public string CertPemPath { get; }

        public string KeyPemPath { get; }

        public string PfxPath { get; }

        public string CertPem { get; }

        public string Password { get; }

        public static TestCertificate Create(string commonName)
        {
            var directory = Path.Combine(Path.GetTempPath(), $"socketio-standalone-{Guid.NewGuid():N}");
            Directory.CreateDirectory(directory);
            try
            {
                using var rsa = RSA.Create(2048);
                var request = new CertificateRequest(
                    $"CN={commonName}",
                    rsa,
                    HashAlgorithmName.SHA256,
                    RSASignaturePadding.Pkcs1);
                request.CertificateExtensions.Add(new X509BasicConstraintsExtension(false, false, 0, false));
                request.CertificateExtensions.Add(new X509KeyUsageExtension(
                    X509KeyUsageFlags.DigitalSignature | X509KeyUsageFlags.KeyEncipherment,
                    false));
                var san = new SubjectAlternativeNameBuilder();
                san.AddIpAddress(IPAddress.Loopback);
                san.AddDnsName("localhost");
                request.CertificateExtensions.Add(san.Build());

                using var generated = request.CreateSelfSigned(
                    DateTimeOffset.UtcNow.AddMinutes(-5),
                    DateTimeOffset.UtcNow.AddDays(2));
                var certPem = generated.ExportCertificatePem();
                var keyPem = rsa.ExportPkcs8PrivateKeyPem();
                const string password = "socketio-test-password";
                var pfx = generated.Export(X509ContentType.Pfx, password);

                var certPemPath = Path.Combine(directory, "cert.pem");
                var keyPemPath = Path.Combine(directory, "key.pem");
                var pfxPath = Path.Combine(directory, "cert.pfx");
                File.WriteAllText(certPemPath, certPem);
                File.WriteAllText(keyPemPath, keyPem);
                File.WriteAllBytes(pfxPath, pfx);

                var certificate = X509Certificate2.CreateFromPem(certPem, keyPem);
                return new TestCertificate(
                    certificate,
                    directory,
                    certPemPath,
                    keyPemPath,
                    pfxPath,
                    certPem,
                    password);
            }
            catch
            {
                try
                {
                    Directory.Delete(directory, recursive: true);
                }
                catch
                {
                }

                throw;
            }
        }

        public void Dispose()
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            Certificate.Dispose();
            try
            {
                Directory.Delete(_directory, recursive: true);
            }
            catch
            {
            }
        }
    }
}
