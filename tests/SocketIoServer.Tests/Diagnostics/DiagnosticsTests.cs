using System.Collections.Concurrent;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.Diagnostics;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Queeny.Registry.Protocol.Tests.EngineIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.Diagnostics;

[Trait("Category", "Diagnostics")]
public sealed class DiagnosticsTests
{
    [Fact]
    public async Task NoOpDiagnostics_IsDefaultAndConnectionLifecycleIsSafe()
    {
        var time = new ManualTimeProvider();
        var options = new SocketIoServerOptions { TimeProvider = time };

        var diagnostics = Assert.IsType<NoOpSocketIoDiagnostics>(options.Diagnostics);
        Assert.Same(NoOpSocketIoDiagnostics.Instance, diagnostics);
        Assert.Same(NoOpSocketIoDiagnostics.Instance, NoOpSocketIoDiagnostics.Instance);

        diagnostics.ConnectionOpened("sid", "polling");
        diagnostics.ConnectionClosed("sid", "ping timeout");
        diagnostics.PacketReceived("sid", "message");
        diagnostics.PacketSent("sid", "pong");
        diagnostics.ConnectionError("127.0.0.1", 3, "Bad request");
        diagnostics.SocketConnected("/", "sid");
        diagnostics.SocketDisconnected("/", "sid", "transport close");
        diagnostics.AckTimeout("socket");

        var transport = new RecordingConnectionTransport("polling");
        await using var connection = new EngineIoConnection("sid-noop", transport, options, "127.0.0.1");
        transport.Connection = connection;

        await connection.OpenAsync();
        await connection.ReceivePacketAsync(new EngineIoPacket(EngineIoPacketType.Message, "2[\"evt\"]"));
        await connection.HandleTransportCloseAsync();

        Assert.True(connection.IsClosed);
    }

    [Fact]
    public async Task InjectedDiagnostics_RecordsConnectionPacketAndSocketLifecycleHooks()
    {
        var diagnostics = new CapturingDiagnostics();
        await using var fixture = await SocketFixture.CreateAsync(diagnostics);
        var socket = await fixture.ConnectSocketAsync();

        await socket.EmitAsync("hello", new object?[] { "world" });
        await fixture.Connection.HandleTransportCloseAsync();
        await fixture.Client!.ShutdownTask.WaitAsync(TimeSpan.FromSeconds(5));

        Assert.Contains(("engine-sid-diag-001", "websocket"), diagnostics.Opened);
        Assert.Contains(("engine-sid-diag-001", "message"), diagnostics.Received);
        Assert.Contains(("engine-sid-diag-001", "message"), diagnostics.Sent);
        Assert.Contains(("/", socket.Id), diagnostics.Connected);
        Assert.Contains(("/", socket.Id, "transport close"), diagnostics.Disconnected);
        Assert.Contains(("engine-sid-diag-001", "transport close"), diagnostics.Closed);
    }

    [Fact]
    public async Task AckTimeout_SocketTimeout_InvokesDiagnosticsWithSocketScope()
    {
        var diagnostics = new CapturingDiagnostics();
        await using var fixture = await SocketFixture.CreateAsync(diagnostics);
        var socket = await fixture.ConnectSocketAsync();

        var ackTask = socket.EmitWithAckAsync("question", Array.Empty<object?>(), 100);
        Assert.Equal(1, socket.PendingAckCount);

        fixture.Time.AdvanceMilliseconds(99);
        Assert.False(ackTask.IsCompleted);

        fixture.Time.AdvanceMilliseconds(1);
        var result = await ackTask;

        Assert.True(result.TimedOut);
        Assert.Equal(new[] { "socket" }, diagnostics.AckTimeouts.ToArray());
    }

    [Fact]
    public async Task AckTimeout_BroadcastTimeout_InvokesDiagnosticsWithBroadcastScope()
    {
        var diagnostics = new CapturingDiagnostics();
        await using var fixture = await SocketFixture.CreateAsync(diagnostics);
        var socket = await fixture.ConnectSocketAsync();

        var ackTask = fixture.Server.To(socket.Id)
            .Timeout(100)
            .EmitWithAckAsync("question", Array.Empty<object?>());
        fixture.Time.AdvanceMilliseconds(100);
        var result = await ackTask;

        Assert.True(result.TimedOut);
        Assert.Equal(new[] { "broadcast" }, diagnostics.AckTimeouts.ToArray());
    }

    [Fact]
    public async Task AckTimeout_ServerSideEmitTimeout_InvokesDiagnosticsWithServerSideEmitScope()
    {
        var time = new ManualTimeProvider();
        var diagnostics = new CapturingDiagnostics();
        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            Diagnostics = diagnostics,
            AdapterFactory = @namespace => new SilentServerSideEmitAdapter(@namespace, time),
        };
        var server = new SocketIoServer(options);

        var emitTask = server.Sockets.ServerSideEmitWithAckAsync("evt", Array.Empty<object?>(), 100);
        time.AdvanceMilliseconds(100);
        var result = await emitTask;

        Assert.False(result.IsSuccess);
        Assert.Equal(new[] { "serverSideEmit" }, diagnostics.AckTimeouts.ToArray());
    }

    [Fact]
    public void CoreSources_ExcludeStaticMetricsCouplingTodoMarkersAndForbiddenProjectReferences()
    {
        var root = FindRepoRoot();
        var coreRoot = Path.Combine(root, "src", "SocketIoServer");
        var legacyMetricsPath = Path.GetFullPath(Path.Combine(coreRoot, "Metrics", "RegistryMetrics.cs"));
        Assert.True(File.Exists(legacyMetricsPath), "Legacy Metrics/RegistryMetrics.cs must remain intact.");

        var files = Directory
            .EnumerateFiles(coreRoot, "*.cs", SearchOption.AllDirectories)
            .Where(path => !IsBuildOutput(path))
            .Where(path => !string.Equals(Path.GetFullPath(path), legacyMetricsPath, StringComparison.Ordinal))
            .ToArray();

        Assert.NotEmpty(files);
        foreach (var file in files)
        {
            var source = File.ReadAllText(file);
            var relative = Path.GetRelativePath(root, file);
            Assert.True(
                !source.Contains("RegistryMetrics", StringComparison.Ordinal),
                $"{relative} must not reference static metrics (RegistryMetrics); use injected ISocketIoDiagnostics.");
            Assert.True(
                !source.Contains("TODO", StringComparison.Ordinal),
                $"{relative} contains an obsolete TODO marker.");
            Assert.True(
                !source.Contains("FIXME", StringComparison.Ordinal),
                $"{relative} contains an obsolete FIXME marker.");
        }

        var coreProject = File.ReadAllText(Path.Combine(coreRoot, "SocketIoServer.csproj"));
        Assert.DoesNotContain("<PackageReference", coreProject, StringComparison.Ordinal);
        Assert.DoesNotContain("<ProjectReference", coreProject, StringComparison.Ordinal);
        Assert.DoesNotContain("<FrameworkReference", coreProject, StringComparison.Ordinal);
    }

    private static bool IsBuildOutput(string path)
    {
        var parts = path.Split(Path.DirectorySeparatorChar, Path.AltDirectorySeparatorChar);
        return parts.Contains("bin", StringComparer.Ordinal) || parts.Contains("obj", StringComparer.Ordinal);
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

    private sealed class CapturingDiagnostics : ISocketIoDiagnostics
    {
        public ConcurrentQueue<(string Sid, string Transport)> Opened { get; } = new();

        public ConcurrentQueue<(string Sid, string? Reason)> Closed { get; } = new();

        public ConcurrentQueue<(string Sid, string PacketType)> Received { get; } = new();

        public ConcurrentQueue<(string Sid, string PacketType)> Sent { get; } = new();

        public ConcurrentQueue<(string RemoteAddress, int Code, string Message)> Errors { get; } = new();

        public ConcurrentQueue<(string Namespace, string SocketId)> Connected { get; } = new();

        public ConcurrentQueue<(string Namespace, string SocketId, string? Reason)> Disconnected { get; } = new();

        public ConcurrentQueue<string> AckTimeouts { get; } = new();

        public void ConnectionOpened(string sid, string transport) => Opened.Enqueue((sid, transport));

        public void ConnectionClosed(string sid, string? reason) => Closed.Enqueue((sid, reason));

        public void PacketReceived(string sid, string packetType) => Received.Enqueue((sid, packetType));

        public void PacketSent(string sid, string packetType) => Sent.Enqueue((sid, packetType));

        public void ConnectionError(string remoteAddress, int code, string message) =>
            Errors.Enqueue((remoteAddress, code, message));

        public void SocketConnected(string namespaceName, string socketId) =>
            Connected.Enqueue((namespaceName, socketId));

        public void SocketDisconnected(string namespaceName, string socketId, string? reason) =>
            Disconnected.Enqueue((namespaceName, socketId, reason));

        public void AckTimeout(string scope) => AckTimeouts.Enqueue(scope);
    }

    private sealed class SilentServerSideEmitAdapter : InMemoryAdapter
    {
        public SilentServerSideEmitAdapter(IAdapterNamespace @namespace, TimeProvider timeProvider)
            : base(@namespace, timeProvider)
        {
        }

        public override Task ServerSideEmit(
            ServerSideEmitPacket packet,
            CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            return Task.CompletedTask;
        }
    }

    private sealed class SocketFixture : IAsyncDisposable
    {
        private SocketFixture(
            ManualTimeProvider time,
            RecordingConnectionTransport transport,
            EngineIoConnection connection,
            SocketIoServerOptions options,
            SocketIoServer server)
        {
            Time = time;
            Transport = transport;
            Connection = connection;
            Options = options;
            Server = server;
        }

        public ManualTimeProvider Time { get; }

        public RecordingConnectionTransport Transport { get; }

        public EngineIoConnection Connection { get; }

        public SocketIoServerOptions Options { get; }

        public SocketIoServer Server { get; }

        public SocketIoClient? Client { get; private set; }

        public static async Task<SocketFixture> CreateAsync(CapturingDiagnostics diagnostics)
        {
            var time = new ManualTimeProvider();
            var transport = new RecordingConnectionTransport("websocket");
            var options = new SocketIoServerOptions
            {
                TimeProvider = time,
                ConnectTimeout = 5_000,
                Diagnostics = diagnostics,
            };
            var server = new SocketIoServer(options);
            var connection = new EngineIoConnection(
                "engine-sid-diag-001",
                transport,
                options,
                "127.0.0.1");
            transport.Connection = connection;
            await connection.OpenAsync();
            return new SocketFixture(time, transport, connection, options, server);
        }

        public async Task<SocketIoSocket> ConnectSocketAsync()
        {
            Client = new SocketIoClient(Connection, Options, Server);
            await Connection.ReceivePacketAsync(
                new EngineIoPacket(EngineIoPacketType.Message, "0{}"));
            var socket = Client.GetSocket("/");
            Assert.NotNull(socket);
            return socket!;
        }

        public async ValueTask DisposeAsync()
        {
            if (Client is not null)
            {
                await Client.DisposeAsync();
            }

            await Connection.DisposeAsync();
        }
    }
}
