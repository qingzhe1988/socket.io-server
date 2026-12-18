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

    [Fact]
    public void CoreSources_ExcludeStaticMutableGlobals()
    {
        var root = FindRepoRoot();
        var coreRoot = Path.Combine(root, "src", "SocketIoServer");
        var legacyMetricsPath = Path.GetFullPath(Path.Combine(coreRoot, "Metrics", "RegistryMetrics.cs"));
        var violations = new List<string>();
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
            foreach (var (line, name) in FindStaticMutableFields(source))
            {
                violations.Add(
                    $"{relative}:{line}: static mutable field '{name}' is forbidden in core sources; " +
                    "use instance/adapter-owned state or an injected source.");
            }
        }

        Assert.True(
            violations.Count == 0,
            "Core sources must not declare static mutable fields:" + Environment.NewLine +
            string.Join(Environment.NewLine, violations));
    }

    [Fact]
    public void StaticMutableFieldAudit_FlagsMutableStatics_AndAllowsReadonlyConstantsAndInstanceState()
    {
        const string source = """
            namespace Demo;

            public sealed class Sample
            {
                private const int ConstantValue = 1;
                private static readonly int ReadonlyScalar = 2;
                private static readonly int[] ReadonlyArray = System.Array.Empty<int>();
                private int _instance;
                public static int Property { get; set; }
                public static int Method() => 1;
                private static int _mutableScalar;
                private static int[] _mutableArray = new int[1];
                internal static System.Collections.Generic.Dictionary<string, int> MutableMap = new();
                private static
                    int _multiLine;
                public void Run()
                {
                    System.Func<int, int> func = static value => value + 1;
                    static int Local() => 1;
                    var text = "private static int _notAField;";
                    // private static int _commentedOut;
                    /* private static int _alsoCommentedOut; */
                }
            }
            """;

        var fields = FindStaticMutableFields(source);

        Assert.Equal(
            new[] { "_mutableScalar", "_mutableArray", "MutableMap", "_multiLine" },
            fields.Select(field => field.Name).ToArray());
        Assert.Equal(new[] { 11, 12, 13, 14 }, fields.Select(field => field.Line).ToArray());
    }

    private static IReadOnlyList<(int Line, string Name)> FindStaticMutableFields(string source)
    {
        var tokens = Tokenize(source);
        var results = new List<(int Line, string Name)>();
        var modifiers = new HashSet<string>(StringComparer.Ordinal)
        {
            "public", "private", "protected", "internal", "static", "readonly", "volatile",
            "new", "unsafe", "extern", "const", "required", "file", "sealed", "abstract",
            "partial", "virtual", "override", "async", "fixed",
        };
        var nonFieldKeywords = new HashSet<string>(StringComparer.Ordinal)
        {
            "class", "struct", "interface", "record", "enum", "delegate", "event",
            "operator", "implicit", "explicit", "this",
        };

        for (var index = 0; index < tokens.Count; index++)
        {
            if (!string.Equals(tokens[index].Text, "static", StringComparison.Ordinal))
            {
                continue;
            }

            var start = index;
            while (start > 0 && modifiers.Contains(tokens[start - 1].Text))
            {
                start--;
            }

            if (start > 0 && tokens[start - 1].Text is not ("{" or "}" or ";" or "]"))
            {
                continue;
            }

            var skip = false;
            for (var modifierIndex = start; modifierIndex < index; modifierIndex++)
            {
                if (tokens[modifierIndex].Text is "readonly" or "const")
                {
                    skip = true;
                }
            }

            var next = index + 1;
            while (next < tokens.Count && modifiers.Contains(tokens[next].Text))
            {
                if (tokens[next].Text is "readonly" or "const")
                {
                    skip = true;
                }

                next++;
            }

            if (skip || next >= tokens.Count || nonFieldKeywords.Contains(tokens[next].Text))
            {
                continue;
            }

            var isField = false;
            var identifierCount = 0;
            var angleDepth = 0;
            var parenDepth = 0;
            var bracketDepth = 0;
            var name = string.Empty;
            for (var tokenIndex = next; tokenIndex < tokens.Count; tokenIndex++)
            {
                var text = tokens[tokenIndex].Text;
                if (angleDepth == 0 && parenDepth == 0 && bracketDepth == 0)
                {
                    if (nonFieldKeywords.Contains(text))
                    {
                        break;
                    }

                    if (text == "(")
                    {
                        if (identifierCount == 0)
                        {
                            parenDepth++;
                            continue;
                        }

                        break;
                    }

                    if (text is "{" or "=>" or "}")
                    {
                        break;
                    }

                    if (text is "=" or ";" or ",")
                    {
                        isField = identifierCount >= 2;
                        break;
                    }
                }

                if (text == "(")
                {
                    parenDepth++;
                }
                else if (text == ")" && parenDepth > 0)
                {
                    parenDepth--;
                }
                else if (text == "[")
                {
                    bracketDepth++;
                }
                else if (text == "]" && bracketDepth > 0)
                {
                    bracketDepth--;
                }
                else if (text == "<" && parenDepth == 0 && bracketDepth == 0)
                {
                    angleDepth++;
                }
                else if (text == ">" && angleDepth > 0 && parenDepth == 0 && bracketDepth == 0)
                {
                    angleDepth--;
                }

                if (IsIdentifier(text) && angleDepth == 0 && bracketDepth == 0)
                {
                    identifierCount++;
                    if (parenDepth == 0)
                    {
                        name = text;
                    }
                }
            }

            if (isField)
            {
                results.Add((tokens[index].Line, name));
            }
        }

        return results;
    }

    private static bool IsIdentifier(string text) =>
        text.Length > 0 && (char.IsLetter(text[0]) || text[0] is '_' or '@');

    private static List<SourceToken> Tokenize(string source)
    {
        var tokens = new List<SourceToken>();
        var line = 1;
        var index = 0;
        var lineStart = true;
        while (index < source.Length)
        {
            var ch = source[index];
            if (ch == '\n')
            {
                line++;
                index++;
                lineStart = true;
                continue;
            }

            if (char.IsWhiteSpace(ch))
            {
                index++;
                continue;
            }

            if (lineStart && ch == '#')
            {
                while (index < source.Length && source[index] != '\n')
                {
                    index++;
                }

                continue;
            }

            lineStart = false;
            if (ch == '/' && index + 1 < source.Length && source[index + 1] == '/')
            {
                while (index < source.Length && source[index] != '\n')
                {
                    index++;
                }

                continue;
            }

            if (ch == '/' && index + 1 < source.Length && source[index + 1] == '*')
            {
                index += 2;
                while (index < source.Length)
                {
                    if (source[index] == '\n')
                    {
                        line++;
                    }

                    if (source[index] == '*' && index + 1 < source.Length && source[index + 1] == '/')
                    {
                        index += 2;
                        break;
                    }

                    index++;
                }

                continue;
            }

            if (ch == '"')
            {
                index = SkipQuotedString(source, index + 1, ref line, verbatim: false, interpolated: false);
                continue;
            }

            if (ch == '\'')
            {
                index = SkipCharLiteral(source, index + 1, ref line);
                continue;
            }

            if (ch == '@' && index + 1 < source.Length && source[index + 1] == '"')
            {
                index = SkipQuotedString(source, index + 2, ref line, verbatim: true, interpolated: false);
                continue;
            }

            if (ch == '$' && index + 1 < source.Length && source[index + 1] == '"')
            {
                index = SkipQuotedString(source, index + 2, ref line, verbatim: false, interpolated: true);
                continue;
            }

            if (ch == '$' && index + 2 < source.Length && source[index + 1] == '@' && source[index + 2] == '"')
            {
                index = SkipQuotedString(source, index + 3, ref line, verbatim: true, interpolated: true);
                continue;
            }

            if (ch == '@' && index + 2 < source.Length && source[index + 1] == '$' && source[index + 2] == '"')
            {
                index = SkipQuotedString(source, index + 3, ref line, verbatim: true, interpolated: true);
                continue;
            }

            if (char.IsLetter(ch) || ch == '_' || ch == '@')
            {
                var start = index;
                if (ch == '@')
                {
                    index++;
                }

                while (index < source.Length
                    && (char.IsLetterOrDigit(source[index]) || source[index] == '_'))
                {
                    index++;
                }

                tokens.Add(new SourceToken(source[start..index], line));
                continue;
            }

            if (char.IsDigit(ch))
            {
                while (index < source.Length
                    && (char.IsLetterOrDigit(source[index]) || source[index] is '_' or '.'))
                {
                    index++;
                }

                continue;
            }

            if (ch == '=' && index + 1 < source.Length && source[index + 1] == '>')
            {
                tokens.Add(new SourceToken("=>", line));
                index += 2;
                continue;
            }

            tokens.Add(new SourceToken(ch.ToString(), line));
            index++;
        }

        return tokens;
    }

    private static int SkipQuotedString(
        string source,
        int index,
        ref int line,
        bool verbatim,
        bool interpolated)
    {
        while (index < source.Length)
        {
            var ch = source[index];
            if (interpolated && ch == '{')
            {
                if (index + 1 < source.Length && source[index + 1] == '{')
                {
                    index += 2;
                    continue;
                }

                index++;
                var depth = 1;
                while (index < source.Length && depth > 0)
                {
                    var inner = source[index];
                    if (inner == '\n')
                    {
                        line++;
                        index++;
                        continue;
                    }

                    if (inner == '"')
                    {
                        index = SkipQuotedString(source, index + 1, ref line, verbatim: false, interpolated: false);
                        continue;
                    }

                    if (inner == '\'')
                    {
                        index = SkipCharLiteral(source, index + 1, ref line);
                        continue;
                    }

                    if (inner == '$' && index + 1 < source.Length && source[index + 1] == '"')
                    {
                        index = SkipQuotedString(source, index + 2, ref line, verbatim: false, interpolated: true);
                        continue;
                    }

                    if (inner == '@' && index + 1 < source.Length && source[index + 1] == '"')
                    {
                        index = SkipQuotedString(source, index + 2, ref line, verbatim: true, interpolated: false);
                        continue;
                    }

                    if (inner == '{')
                    {
                        depth++;
                    }
                    else if (inner == '}')
                    {
                        depth--;
                    }

                    index++;
                }

                continue;
            }

            if (interpolated && ch == '}' && index + 1 < source.Length && source[index + 1] == '}')
            {
                index += 2;
                continue;
            }

            if (!verbatim && ch == '\\')
            {
                if (index + 1 < source.Length && source[index + 1] == '\n')
                {
                    line++;
                }

                index += 2;
                continue;
            }

            if (verbatim && ch == '"' && index + 1 < source.Length && source[index + 1] == '"')
            {
                index += 2;
                continue;
            }

            if (ch == '"')
            {
                return index + 1;
            }

            if (ch == '\n')
            {
                line++;
            }

            index++;
        }

        return index;
    }

    private static int SkipCharLiteral(string source, int index, ref int line)
    {
        while (index < source.Length)
        {
            var ch = source[index];
            if (ch == '\\')
            {
                index += 2;
                continue;
            }

            if (ch == '\'')
            {
                return index + 1;
            }

            if (ch == '\n')
            {
                line++;
                return index;
            }

            index++;
        }

        return index;
    }

    private readonly record struct SourceToken(string Text, int Line);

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
