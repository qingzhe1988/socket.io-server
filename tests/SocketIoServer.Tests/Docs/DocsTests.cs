using Xunit;

namespace SocketIo.Protocol.Tests.Docs;

[Trait("Category", "Docs")]
public sealed class DocsTests
{
    private const string ReadmeZh = "README.md";
    private const string ReadmeEn = "README.en.md";

    [Fact]
    public void ArchitectureAndFeatures_AreDocumented()
    {
        AssertSections(
        [
            new SectionCheck("architecture/projects", ["SocketIoServer", "SocketIoServer.AspNetCore", "SocketIoServer.Redis", "SocketIoServer.Tests", "SocketIoServer.TestHost", "tests/interop", "docs/DESIGN.md", "docs/PERFORMANCE.md", "docs/RELEASING.md", "CHANGELOG.md", "verify-project-boundaries.sh", "PackageReference", "FrameworkReference Microsoft.AspNetCore.App", "StackExchange.Redis 3.6.0", "SocketIo.Protocol", "IAdapter", "EngineIoServer", "SocketIoClient", "SocketIoNamespace", "SocketIoSocket", "InMemoryAdapter", "RedisClassicAdapter"]),
            new SectionCheck("engine.io features", ["Engine.IO v4.1", "EIO=4", "polling", "WebSocket", "long-polling", "2probe", "3probe", "upgradeTimeout", "allowUpgrades", "pingInterval", "pingTimeout", "connectTimeout", "MaxHttpBufferSize", "262144", "100000000", "104857600", "Infinity", "HttpRequestBodyTimeout", "MaxBufferedChunks", "HttpCompression", "PerMessageDeflate", "AllowRequest", "AllowRequestAsync", "EngineIoMiddleware", "InitialPacket", "gzip", "deflate", "permessage-deflate", "Accept-Encoding", "Engine.ClientsCount", "socket.Conn.RemoteAddress", "socket.Conn.Packet", "TimeProvider"]),
            new SectionCheck("socket.io features", ["Socket.IO v5", "Of(name)", "server.Use", "namespace.Use", "CONNECT_ERROR", "OnAny", "PrependAny", "OffAny", "ListenersAny", "OnAnyOutgoing", "PrependAnyOutgoing", "OffAnyOutgoing", "ListenersAnyOutgoing", "socket.use", "emitWithAck", "SendAsync", "WriteAsync", "EmitWithAckAsync", "JoinAsync", "LeaveAsync", "Except", "Local", "Timeout", "FetchSocketsAsync", "DisconnectSocketsAsync", "SocketsJoinAsync", "SocketsLeaveAsync", "ConnectionStateRecovery", "SessionAwareAdapter", "pid", "offset", "Recovered", "PrivateSessionId", "ServerSideEmitAsync", "ServerSideEmitWithAckAsync", "OnServerSideEvent", "SetAdapter", "CloseAsync", "Handshake", "SocketIoSocket"]),
            new SectionCheck("redis classic features", ["RedisClassicAdapterFactory.Create", "SetAdapter", "Key", "RequestsTimeout", "5000", "PublishOnSpecificResponseChannel", "notepack", "0x7b", "RequestType 0-9", "PUBSUB NUMSUB", "8.1.0", "8.3.0", "keyPrefix", "TimeProvider.System"]),
            new SectionCheck("host features", ["UseSocketIo", "UseWebSockets", "SocketIoStandaloneHost.StartAsync", "BoundAddress", "BoundPort", "RebindAsync", "PauseAsync", "RestartAsync", "StopAsync", "DisposeAsync", "TLS", "CORS", "IHttpMaxRequestBodySizeFeature", "404", "ISocketIoDiagnostics", "SocketIoStandaloneHostOptions"]),
            new SectionCheck("nuget packages", ["Qingzhe1988.SocketIoServer", "Qingzhe1988.SocketIoServer.AspNetCore", "Qingzhe1988.SocketIoServer.Redis", "dotnet add package Qingzhe1988.SocketIoServer", "dotnet add package Qingzhe1988.SocketIoServer.AspNetCore", "dotnet add package Qingzhe1988.SocketIoServer.Redis", "README.nuget.md", "LICENSE", "1.2.1", "net10.0"], ["非官方"], ["unofficial"]),
            new SectionCheck("headings", [], ["NuGet 包", "架构与项目", "支持的功能", "使用示例", "配置与选项", "有意偏离", "已验证的客户端与版本矩阵", "构建、测试与前提", "非目标与明确不做的功能", "运行与运维说明"], ["NuGet packages", "Architecture and projects", "Supported features", "Usage examples", "Configuration and options", "Intentional deviations", "Verified client and version matrix", "Build, test and prerequisites", "Non-goals and dropped features", "Operational notes"]),
        ]);
    }

    [Fact]
    public void UsageAndOptions_AreDocumented()
    {
        AssertSections(
        [
            new SectionCheck("usage examples", ["```csharp", "```bash", "app.UseSocketIo(server);", "SocketIoStandaloneHost.StartAsync(", "RedisClassicAdapterFactory.Create(", "server.OnConnection", "socket.EmitWithAckAsync", "server.To(", "server.Of(", "server.SetAdapter(", "UseWebSockets"]),
            new SectionCheck("server options/defaults", ["SocketIoServerOptions", "\"/socket.io/\"", "AddTrailingSlash", "\"polling\"", "\"websocket\"", "1000000", "25000", "20000", "10000", "45000", "30000", "HttpCompression", "PerMessageDeflate", "AllowRequest", "AllowRequestAsync", "InitialPacket", "ConnectionStateRecovery", "MaxDisconnectionDuration", "SkipMiddlewares", "MaxRetainedPackets", "MaxRetainedBytes", "MaxRetainedSessions", "Cookie", "ServeClient", "Cors", "AdapterFactory", "TimeProvider", "Diagnostics"]),
            new SectionCheck("cors/redis/host options", ["SocketIoCorsOptions", "AllowedHeaders", "Credentials", "GET, HEAD, PUT, PATCH, POST, DELETE", "RedisClassicAdapterOptions", "SocketIoStandaloneHostOptions", "CertificateFile", "CertificateKeyFile", "CertificatePassword", "PfxFile", "X509Certificate2"]),
            new SectionCheck("intentional deviations", ["ServeClient", "false", "true", "ArgumentException", "HttpCompression", "PerMessageDeflate", "permessage-deflate", "AllowRequest", "ConnectionStateRecovery", "notepack parser", "EmitWithAckAsync", "emitWithAck", "MaxHttpBufferSize = null", "Infinity"], ["有意的非 Node 默认值", "拒绝"], ["intentional non-Node default", "rejected"]),
        ]);
    }

    [Fact]
    public void VerifiedMatrixAndCommands_AreDocumented()
    {
        AssertSections(
        [
            new SectionCheck("verified client/version matrix", ["socket.io-client", "4.4.1", "4.6.0", "4.6.1", "4.6.2", "4.7.0", "4.7.2", "4.8.1", "4.8.3", "4.8.4", "engine.io-client", "6.6.9", "@socket.io/redis-adapter", "8.1.0", "8.3.0", "ioredis", "5.3.1", "25/25", "32/32", "57/57", "565/565", "8/8", "397/397", "24/24", "26/26", "Playwright", "1.54.1", "Chromium", "withCredentials: true", "/SDTU", "/socket.io", "/socket-tunnel", "/socket", "c239eb5d8945cee40a696a26e4aca00016f9565f", "redis:7.4-alpine"]),
            new SectionCheck("prerequisites and test commands", [".NET SDK 10.0.401", "Node >= 20", "v24.18.0", "npm >= 9", "11.16.0", "Docker 29.3.0", "redis:7.4-alpine", "Playwright 1.54.1 Chromium", "dotnet build SocketIoServer.slnx", "dotnet test tests/SocketIoServer.Tests", "dotnet test tests/SocketIoServer.Tests --filter Category=Docs", "bash scripts/verify-project-boundaries.sh", "npm ci --prefix tests/interop", "node tests/interop/verify-prereqs.mjs", "tests/interop/node_modules/.bin/playwright install chromium", "node tests/interop/protocol-suites/run-all.mjs", "node tests/interop/clients/run-all.mjs", "node tests/interop/tunnel-stream.mjs", "node tests/interop/browser/run-browser.mjs", "bash tests/interop/scripts/redis-up.sh", "node tests/interop/redis-cluster/run-all.mjs", "bash tests/interop/scripts/redis-down.sh", "SOCKETIO_TEST_REDIS_PORT", "dotnet run --project tests/SocketIoServer.TestHost", "--ready-file", "npm test --prefix tests/interop"]),
        ]);
    }

    [Fact]
    public void NonGoalsAndOperations_AreDocumented()
    {
        AssertSections(
        [
            new SectionCheck("non-goals", ["WebTransport", "Engine.IO v3", "EIO3", "allowEIO3", "parser-v3", "JSONP", "Socket.IO v2", "dynamic namespaces", "ParentNamespace", "cleanupEmptyChildNamespaces", "Redis sharded adapter", "SSUBSCRIBE", "SPUBLISH", "ClusterAdapter", "ClusterAdapterWithHeartbeat", "serveClient", "Cookie=true", "allSockets", "notepack", "scoket.io-client", "SocketIOClient", "TunnelProxy", "SignalR", "attachApp", "Node cluster", "NuGet"], ["OS 特定 API", "自定义 Redis parser"], ["OS-specific", "custom parser"]),
            new SectionCheck("operational notes", ["sticky sessions", "400", "CORS", "Origin = false", "Origin = \"*\"", "Credentials = true", "withCredentials: true", "Vary: Origin", "TLS", "Handshake.Auth", "Headers", "Query", "SocketIoMiddlewareException", "ISocketIoDiagnostics", "X509Certificate2", "CertificateFile", "CertificateKeyFile", "PfxFile", "CloseAsync", "StopAsync", "DisposeAsync", "BoundAddress", "server shutting down", "ConnectionMultiplexer.Dispose()", "SIGTERM", "ready file", "socketio-test-redis-", "node_modules"], ["不内置鉴权", "受信网络", "不记录"], ["No built-in authentication", "trusted network", "not logged"]),
        ]);
    }

    [Fact]
    public void StaleClaimsAndTemplateContent_AreAbsent()
    {
        var root = FindRepoRoot();
        string[] forbidden =
        [
            "不含传输层", "纯协议层", "完全自包含", "零外部依赖",
            "protocol layer without a transport", "pure protocol layer", "fully self-contained", "zero external dependencies",
            "Readme_XXX.md", "Readme\\_XXX.md", "Gitee 官方博客", "Gitee blog", "Gitee Feature", "Gitee 封面人物", "Gitee 最有价值开源项目", "TODO",
        ];
        foreach (var file in new[] { ReadmeZh, ReadmeEn })
        {
            var text = File.ReadAllText(Path.Combine(root, file));
            var found = forbidden.Where(claim => text.Contains(claim, StringComparison.Ordinal)).ToArray();
            Assert.True(found.Length == 0, $"{file} contains stale claims/template text: {string.Join(", ", found)}");
        }
    }

    private static void AssertSections(IReadOnlyList<SectionCheck> checks)
    {
        var root = FindRepoRoot();
        var failures = new List<string>();
        foreach (var file in new[] { ReadmeZh, ReadmeEn })
        {
            var chinese = file == ReadmeZh;
            var text = File.ReadAllText(Path.Combine(root, file));
            foreach (var check in checks)
            {
                var tokens = check.Common
                    .Concat(chinese ? check.ZhTokens ?? [] : check.EnTokens ?? [])
                    .Distinct(StringComparer.Ordinal);
                var missing = tokens.Where(token => !text.Contains(token, StringComparison.Ordinal)).ToArray();
                if (missing.Length > 0)
                {
                    failures.Add($"{file} missing section '{check.Name}': {string.Join(", ", missing)}");
                }
            }
        }

        Assert.True(failures.Count == 0, string.Join(Environment.NewLine, failures));
    }

    private static string FindRepoRoot()
    {
        foreach (var start in new[] { AppContext.BaseDirectory, Environment.CurrentDirectory })
        {
            var directory = new DirectoryInfo(Path.GetFullPath(start));
            while (directory is not null)
            {
                if (File.Exists(Path.Combine(directory.FullName, "SocketIoServer.slnx"))
                    && File.Exists(Path.Combine(directory.FullName, ReadmeZh))
                    && File.Exists(Path.Combine(directory.FullName, ReadmeEn)))
                {
                    return directory.FullName;
                }

                directory = directory.Parent;
            }
        }

        throw new InvalidOperationException(
            $"Could not locate repository root from '{AppContext.BaseDirectory}' or '{Environment.CurrentDirectory}'.");
    }

    private sealed record SectionCheck(
        string Name,
        string[] Common,
        string[]? ZhTokens = null,
        string[]? EnTokens = null);
}
