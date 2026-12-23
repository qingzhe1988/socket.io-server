using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Microsoft.Extensions.DependencyInjection;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.AspNetCore;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.TestHostApp;

internal sealed class TestHostRuntime : IAsyncDisposable
{
    private readonly Func<IReadOnlyList<AdapterNamespaceTarget>> _redisTargets;
    private readonly Dictionary<string, Task<Dictionary<string, object?>>> _pendingEmits = new(StringComparer.Ordinal);
    private readonly SemaphoreSlim _shutdownGate = new(1, 1);
    private bool _shutdownComplete;
    private long _nextEmitRequestId;
    private bool _routerPaused;

    public TestHostRuntime(TestHostOptions options)
    {
        Options = options;
        Managed = new ManagedListenerController();

        switch (options.Mode)
        {
            case "all":
            {
                Router = new RouterScenario(CreateSharedSdtuServer());
                Tunnel = new TunnelScenario();
                var sharedRoot = CreateSharedRootServer();
                GatewayDevice = new GatewayDeviceScenario(sharedRoot);
                Registry = new RegistryScenario(sharedRoot);
                GatewayApi = new GatewayApiScenario(options);
                Rpc = new RpcScenario();
                Terminal = new TerminalElectricScenario(electricOnly: false, sharedServer: Router.LegacyServer);
                break;
            }
            case "router":
                Router = new RouterScenario();
                break;
            case "tunnel":
                Tunnel = new TunnelScenario();
                break;
            case "gateway-device":
                GatewayDevice = new GatewayDeviceScenario();
                break;
            case "gateway-api":
                GatewayApi = new GatewayApiScenario(options);
                break;
            case "registry":
                Registry = new RegistryScenario();
                break;
            case "rpc":
                Rpc = new RpcScenario();
                break;
            case "terminal":
            case "terminal-electric":
                Terminal = new TerminalElectricScenario(electricOnly: false);
                break;
            case "electric":
                Terminal = new TerminalElectricScenario(electricOnly: true);
                break;
            case "eio-protocol-suite":
                EioSuite = new EioProtocolSuiteScenario();
                break;
            case "sio-protocol-suite":
                SioSuite = new SioProtocolSuiteScenario();
                break;
            case "features":
                Feature = new FeatureScenario();
                break;
            default:
                throw new ArgumentException($"Invalid mode '{options.Mode}'.");
        }

        _redisTargets = BuildRedisTargets;
        Redis = new RedisAdapterController(_redisTargets);
    }

    public TestHostOptions Options { get; }
    public RouterScenario? Router { get; }
    public TunnelScenario? Tunnel { get; }
    public GatewayDeviceScenario? GatewayDevice { get; }
    public GatewayApiScenario? GatewayApi { get; }
    public RegistryScenario? Registry { get; }
    public RpcScenario? Rpc { get; }
    public TerminalElectricScenario? Terminal { get; }
    public EioProtocolSuiteScenario? EioSuite { get; }
    public SioProtocolSuiteScenario? SioSuite { get; }
    public FeatureScenario? Feature { get; }
    public ManagedListenerController Managed { get; }
    public RedisAdapterController Redis { get; }

    public string BoundUrl { get; private set; } = string.Empty;
    public int BoundPort { get; private set; }
    public string[] Urls { get; private set; } = Array.Empty<string>();

    public IReadOnlyList<SocketIoServer> ScenarioServers => GetScenarioServers();

    public void ConfigurePipeline(WebApplication app)
    {
        app.Use(async (context, next) =>
        {
            var path = context.Request.Path.Value ?? "/";
            if (path == "/health" || path == "/cgi" || path.StartsWith("/cgi/", StringComparison.Ordinal)
                || path.StartsWith("/control", StringComparison.Ordinal))
            {
                await HandleControlAsync(context).ConfigureAwait(false);
                return;
            }

            await next().ConfigureAwait(false);
        });

        app.UseWebSockets();

        if (EioSuite is not null)
        {
            app.UseRawEngineIo(EioSuite.Engine);
            app.Run(context =>
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                context.Response.ContentType = "application/json";
                return context.Response.WriteAsync("{\"error\":\"not found\"}");
            });
            return;
        }

        if (SioSuite is not null)
        {
            app.UseSocketIo(SioSuite.Server);
            app.Run(context =>
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                context.Response.ContentType = "application/json";
                return context.Response.WriteAsync("{\"error\":\"not found\"}");
            });
            return;
        }

        if (Feature is not null)
        {
            app.UseSocketIo(Feature.Server);
            app.UseSocketIo(Feature.InitialServer, "/initial/");
        }

        if (Terminal is not null)
        {
            app.UseSocketIo(Terminal.Server);
        }

        if (Router is not null)
        {
            if (Terminal is not null && ReferenceEquals(Terminal.Server, Router.LegacyServer))
            {
                // Combined /SDTU listener already mounted above.
            }
            else
            {
                app.UseSocketIo(Router.LegacyServer);
            }

            app.UseSocketIo(Router.DedicatedServer);
        }

        if (Tunnel is not null)
        {
            app.UseSocketIo(Tunnel.Server);
        }

        if (GatewayApi is not null)
        {
            app.UseSocketIo(GatewayApi.Server);
        }

        if (Rpc is not null)
        {
            app.UseSocketIo(Rpc.Server);
            app.UseSocketIo(Rpc.Server, "/LCCR_RPC/");
        }

        if (GatewayDevice is not null)
        {
            app.UseSocketIo(GatewayDevice.Server);
        }

        app.Run(context =>
        {
            context.Response.StatusCode = StatusCodes.Status404NotFound;
            context.Response.ContentType = "application/json";
            return context.Response.WriteAsync("{\"error\":\"not found\"}");
        });
    }

    public void BindAddresses(WebApplication app)
    {
        string? address = null;
        try
        {
            var server = app.Services.GetRequiredService<IServer>();
            var feature = server.Features.Get<IServerAddressesFeature>();
            address = feature?.Addresses.FirstOrDefault(item => !string.IsNullOrWhiteSpace(item));
        }
        catch
        {
        }

        if (string.IsNullOrWhiteSpace(address))
        {
            throw new InvalidOperationException("The TestHost listener did not report a bound address.");
        }

        if (!Uri.TryCreate(address, UriKind.Absolute, out var uri) || uri.Port <= 0)
        {
            throw new InvalidOperationException($"The TestHost listener reported an invalid bound address '{address}'.");
        }

        if (uri.Host is "0.0.0.0" or "::")
        {
            var builder = new UriBuilder(uri)
            {
                Host = "127.0.0.1",
            };
            uri = builder.Uri;
        }

        BoundUrl = uri.GetLeftPart(UriPartial.Authority).TrimEnd('/');
        BoundPort = uri.Port;
        Urls = [BoundUrl];
    }

    public async Task StartManagedIfRequestedAsync(int? managedPort)
    {
        if (managedPort is null)
        {
            return;
        }

        await Managed.StartAsync("127.0.0.1", managedPort.Value, "/socket.io/").ConfigureAwait(false);
    }

    public async Task InitializeRedisAsync()
    {
        if (!Options.Redis.Enabled)
        {
            return;
        }

        await Redis.EnableAsync(
            Options.Redis.Host,
            Options.Redis.Port,
            Options.Redis.Key,
            Options.Redis.PublishOnSpecificResponseChannel,
            Options.Redis.RequestsTimeout,
            connectTimeoutMs: 3000).ConfigureAwait(false);
    }

    public void ConfigureShutdown(WebApplication app)
    {
        app.Lifetime.ApplicationStopping.Register(() =>
        {
            try
            {
                Task.Run(ShutdownResourcesAsync).Wait(TimeSpan.FromSeconds(6));
            }
            catch
            {
            }
        });
        app.Lifetime.ApplicationStopped.Register(RemoveReadyFile);
    }

    public void WriteReady()
    {
        Console.WriteLine($"[testhost] mode={Options.Mode} listening on {BoundUrl}");
        if (Options.ManagedPort is not null)
        {
            var managed = Managed.GetState();
            Console.WriteLine($"[testhost] managed listener: {managed["url"]} path={managed["path"]}");
        }

        Console.WriteLine($"READY {BoundUrl}");
        Console.Out.Flush();

        if (!string.IsNullOrWhiteSpace(Options.ReadyFile))
        {
            var fullPath = Path.GetFullPath(Options.ReadyFile);
            var directory = Path.GetDirectoryName(fullPath);
            if (!string.IsNullOrEmpty(directory))
            {
                Directory.CreateDirectory(directory);
            }

            var temp = fullPath + ".tmp-" + Environment.ProcessId;
            File.WriteAllText(temp, BoundUrl + Environment.NewLine);
            File.Move(temp, fullPath, overwrite: true);
        }
    }

    public void RemoveReadyFile()
    {
        if (string.IsNullOrWhiteSpace(Options.ReadyFile))
        {
            return;
        }

        try
        {
            if (File.Exists(Options.ReadyFile))
            {
                File.Delete(Options.ReadyFile);
            }
        }
        catch
        {
        }
    }

    public async Task ShutdownResourcesAsync()
    {
        if (_shutdownComplete)
        {
            return;
        }

        await _shutdownGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_shutdownComplete)
            {
                return;
            }

            _shutdownComplete = true;
            try
            {
                await Managed.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }

            foreach (var server in GetScenarioServers())
            {
                try
                {
                    await server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(3)).ConfigureAwait(false);
                }
                catch
                {
                }
            }

            if (EioSuite is not null)
            {
                try
                {
                    await EioSuite.Engine.CloseAsync().WaitAsync(TimeSpan.FromSeconds(3)).ConfigureAwait(false);
                }
                catch
                {
                }
            }

            try
            {
                await Redis.CloseClientsAsync().ConfigureAwait(false);
            }
            catch
            {
            }
        }
        finally
        {
            _shutdownGate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await ShutdownResourcesAsync().ConfigureAwait(false);
    }

    private async Task HandleControlAsync(HttpContext context)
    {
        var path = context.Request.Path.Value ?? "/";
        var method = context.Request.Method;
        try
        {
            if (path == "/health" && HttpMethods.IsGet(method))
            {
                var payload = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["status"] = "ok",
                    ["mode"] = Options.Mode,
                    ["url"] = BoundUrl,
                    ["port"] = BoundPort,
                    ["urls"] = Urls,
                };
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, payload).ConfigureAwait(false);
                return;
            }

            if (path == "/cgi" || path.StartsWith("/cgi/", StringComparison.Ordinal))
            {
                await HandleCgiAsync(context, path).ConfigureAwait(false);
                return;
            }

            if (path == "/control/state" && HttpMethods.IsGet(method))
            {
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, await GetStateAsync().ConfigureAwait(false))
                    .ConfigureAwait(false);
                return;
            }

            if (path == "/control/listener/start" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                var state = await Managed.StartAsync(
                    ScenarioJson.GetString(body, "host"),
                    ScenarioJson.GetInt(body, "port"),
                    ScenarioJson.GetString(body, "path")).ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, state).ConfigureAwait(false);
                return;
            }

            if (path == "/control/listener/stop" && HttpMethods.IsPost(method))
            {
                var state = await Managed.StopAsync().ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, state).ConfigureAwait(false);
                return;
            }

            if (path == "/control/listener/pause" && HttpMethods.IsPost(method))
            {
                var state = await Managed.PauseAsync().ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, state).ConfigureAwait(false);
                return;
            }

            if (path == "/control/listener/restart" && HttpMethods.IsPost(method))
            {
                var state = await Managed.RestartAsync().ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, state).ConfigureAwait(false);
                return;
            }

            if (path == "/control/listener/rebind" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                var state = await Managed.RebindAsync(
                    ScenarioJson.GetString(body, "host"),
                    ScenarioJson.GetInt(body, "port"),
                    ScenarioJson.GetString(body, "path")).ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, state).ConfigureAwait(false);
                return;
            }

            if (path == "/control/redis")
            {
                if (HttpMethods.IsGet(method))
                {
                    await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, Redis.GetState()).ConfigureAwait(false);
                    return;
                }

                if (HttpMethods.IsDelete(method))
                {
                    var disabled = await Redis.DisableAsync().ConfigureAwait(false);
                    await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, disabled).ConfigureAwait(false);
                    return;
                }

                if (HttpMethods.IsPost(method))
                {
                    var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                    var enabled = ScenarioJson.GetBool(body, "enabled", true);
                    if (!enabled)
                    {
                        var disabled = await Redis.DisableAsync().ConfigureAwait(false);
                        await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, disabled).ConfigureAwait(false);
                        return;
                    }

                    var host = ScenarioJson.GetString(body, "host") ?? Options.Redis.Host;
                    var port = ParseRedisControlPort(body, Options.Redis.Port);
                    var key = ScenarioJson.GetString(body, "key") ?? Options.Redis.Key;
                    var specific = ScenarioJson.GetBool(body, "publishOnSpecificResponseChannel", Options.Redis.PublishOnSpecificResponseChannel);
                    var requestsTimeout = ScenarioJson.GetInt(body, "requestsTimeout") ?? Options.Redis.RequestsTimeout;
                    var connectTimeout = ScenarioJson.GetInt(body, "connectTimeoutMs") ?? 2000;

                    try
                    {
                        var state = await Redis.EnableAsync(
                            host,
                            port,
                            key,
                            specific,
                            requestsTimeout,
                            connectTimeout).ConfigureAwait(false);
                        await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, state).ConfigureAwait(false);
                    }
                    catch (Exception exception) when (exception is not ArgumentException)
                    {
                        await ControlHttp.WriteErrorAsync(
                            context,
                            StatusCodes.Status503ServiceUnavailable,
                            $"Redis connection failed: {exception.Message}").ConfigureAwait(false);
                    }

                    return;
                }
            }

            if (path == "/control/emit" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                var requestId = Interlocked.Increment(ref _nextEmitRequestId).ToString(System.Globalization.CultureInfo.InvariantCulture);
                var initialState = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["pending"] = true,
                    ["requestId"] = requestId,
                };
                lock (_pendingEmits)
                {
                    _pendingEmits[requestId] = ExecuteControlEmitAsync(body);
                }

                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, initialState).ConfigureAwait(false);
                return;
            }

            if (path.StartsWith("/control/emit/", StringComparison.Ordinal) && HttpMethods.IsGet(method))
            {
                var requestId = path["/control/emit/".Length..];
                Task<Dictionary<string, object?>>? task;
                lock (_pendingEmits)
                {
                    _pendingEmits.TryGetValue(requestId, out task);
                }

                if (task is null)
                {
                    await ControlHttp.WriteErrorAsync(context, StatusCodes.Status404NotFound, "Unknown emit request id.").ConfigureAwait(false);
                    return;
                }

                if (!task.IsCompleted)
                {
                    await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["pending"] = true,
                        ["requestId"] = requestId,
                    }).ConfigureAwait(false);
                    return;
                }

                var result = await task.ConfigureAwait(false);
                result["pending"] = false;
                result["requestId"] = requestId;
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, result).ConfigureAwait(false);
                return;
            }

            if (path == "/control/fetch" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                var result = await ExecuteControlFetchAsync(body).ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, result).ConfigureAwait(false);
                return;
            }

            if (path == "/control/server-side-emit" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                var result = await ExecuteControlServerSideEmitAsync(body).ConfigureAwait(false);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, result).ConfigureAwait(false);
                return;
            }

            if (path == "/control/router/auth" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                if (Router is null)
                {
                    await ControlHttp.WriteErrorAsync(context, StatusCodes.Status404NotFound, "Router scenario is not enabled in this mode.").ConfigureAwait(false);
                    return;
                }

                Router.SetAuth(
                    ScenarioJson.GetString(body, "username"),
                    ScenarioJson.GetString(body, "password"),
                    ScenarioJson.GetString(body, "clientId"));
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, Router.GetState()).ConfigureAwait(false);
                return;
            }

            if (path == "/control/registry/token" && HttpMethods.IsPost(method))
            {
                var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
                if (Registry is null)
                {
                    await ControlHttp.WriteErrorAsync(context, StatusCodes.Status404NotFound, "Registry scenario is not enabled in this mode.").ConfigureAwait(false);
                    return;
                }

                Registry.SetToken(ScenarioJson.GetString(body, "token"));
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, await Registry.GetStateAsync().ConfigureAwait(false)).ConfigureAwait(false);
                return;
            }

            if (path.StartsWith("/control/tunnel/stream/", StringComparison.Ordinal) && HttpMethods.IsPost(method))
            {
                await HandleTunnelStreamControlAsync(context, path).ConfigureAwait(false);
                return;
            }

            await ControlHttp.WriteErrorAsync(context, StatusCodes.Status404NotFound, $"Unknown control endpoint '{path}'.").ConfigureAwait(false);
        }
        catch (ArgumentException exception)
        {
            await ControlHttp.WriteErrorAsync(context, StatusCodes.Status400BadRequest, exception.Message).ConfigureAwait(false);
        }
        catch (InvalidOperationException exception)
        {
            await ControlHttp.WriteErrorAsync(context, StatusCodes.Status409Conflict, exception.Message).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            await ControlHttp.WriteErrorAsync(context, StatusCodes.Status500InternalServerError, exception.Message).ConfigureAwait(false);
        }
    }

    private async Task HandleCgiAsync(HttpContext context, string path)
    {
        if (path == "/cgi/login")
        {
            await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["errno"] = "0",
                ["result"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["token"] = "test-token",
                    ["secret"] = "test-secret",
                },
            }).ConfigureAwait(false);
            return;
        }

        if (!HttpMethods.IsPost(context.Request.Method))
        {
            await ControlHttp.WriteErrorAsync(context, StatusCodes.Status405MethodNotAllowed, "Use POST for /cgi.").ConfigureAwait(false);
            return;
        }

        using var body = await JsonDocument.ParseAsync(context.Request.Body, cancellationToken: context.RequestAborted).ConfigureAwait(false);
        var action = ScenarioJson.GetString(body.RootElement, "action");
        Dictionary<string, object?> result;
        switch (action)
        {
            case "listSdtus":
            {
                var sdtus = new List<Dictionary<string, object?>>();
                if (Router is not null)
                {
                    var state = Router.GetState();
                    if (state.TryGetValue("sdtus", out var raw) && raw is IEnumerable<Dictionary<string, object?>> entries)
                    {
                        foreach (var entry in entries)
                        {
                            sdtus.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                            {
                                ["uuid"] = entry.GetValueOrDefault("id"),
                                ["id"] = entry.GetValueOrDefault("id"),
                                ["name"] = entry.GetValueOrDefault("name"),
                                ["version"] = entry.GetValueOrDefault("version"),
                                ["sn"] = entry.GetValueOrDefault("sn"),
                                ["connected"] = entry.GetValueOrDefault("connected"),
                                ["adapters"] = entry.GetValueOrDefault("adapters"),
                            });
                        }
                    }
                }

                result = new Dictionary<string, object?>(StringComparer.Ordinal);
                await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["errno"] = "0",
                    ["result"] = sdtus,
                }).ConfigureAwait(false);
                return;
            }
            case "pauseServer":
                _routerPaused = true;
                break;
            case "restartServer":
            case "updateServer":
                _routerPaused = false;
                break;
            default:
                break;
        }

        result = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["hostname"] = Options.Host,
            ["port"] = BoundPort,
            ["path"] = "/socket.io",
            ["paused"] = _routerPaused,
            ["running"] = !_routerPaused,
            ["connectedClients"] = Router?.ClientsCount ?? BoundaryClientsCount(),
            ["lastError"] = null,
            ["mode"] = Options.Mode,
        };
        await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["errno"] = "0",
            ["result"] = result,
        }).ConfigureAwait(false);
    }

    private async Task HandleTunnelStreamControlAsync(HttpContext context, string path)
    {
        if (Tunnel is null)
        {
            await ControlHttp.WriteErrorAsync(context, StatusCodes.Status404NotFound, "Tunnel scenario is not enabled in this mode.").ConfigureAwait(false);
            return;
        }

        var body = await ControlHttp.ReadJsonObjectAsync(context).ConfigureAwait(false);
        var socketId = ScenarioJson.GetString(body, "socketId");
        var subdomain = ScenarioJson.GetString(body, "subdomain");
        var streamId = ScenarioJson.GetString(body, "streamId") ?? "stream-" + Guid.NewGuid().ToString("N")[..8];
        Dictionary<string, object?> result;
        switch (path)
        {
            case "/control/tunnel/stream/open":
                result = await Tunnel.OpenServerStreamAsync(
                    socketId,
                    subdomain,
                    streamId,
                    ScenarioJson.GetString(body, "event") ?? "@SSE").ConfigureAwait(false);
                break;
            case "/control/tunnel/stream/write":
                result = await Tunnel.WriteServerStreamAsync(
                    socketId,
                    subdomain,
                    streamId,
                    ScenarioJson.GetString(body, "data"),
                    ScenarioJson.GetString(body, "dataBase64"),
                    ScenarioJson.GetString(body, "encoding"),
                    ScenarioJson.GetInt(body, "timeoutMs") ?? 3000).ConfigureAwait(false);
                break;
            case "/control/tunnel/stream/end":
                result = await Tunnel.EndServerStreamAsync(socketId, subdomain, streamId).ConfigureAwait(false);
                break;
            default:
                await ControlHttp.WriteErrorAsync(context, StatusCodes.Status404NotFound, $"Unknown tunnel stream endpoint '{path}'.").ConfigureAwait(false);
                return;
        }

        await ControlHttp.WriteJsonAsync(context, StatusCodes.Status200OK, result).ConfigureAwait(false);
    }

    private async Task<Dictionary<string, object?>> GetStateAsync()
    {
        var scenarios = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (Router is not null)
        {
            scenarios["router"] = Router.GetState();
        }

        if (Tunnel is not null)
        {
            scenarios["tunnel"] = await Tunnel.GetStateAsync().ConfigureAwait(false);
        }

        if (GatewayDevice is not null)
        {
            scenarios["gatewayDevice"] = GatewayDevice.GetState();
        }

        if (GatewayApi is not null)
        {
            scenarios["gatewayApi"] = await GatewayApi.GetStateAsync().ConfigureAwait(false);
        }

        if (Registry is not null)
        {
            scenarios["registry"] = await Registry.GetStateAsync().ConfigureAwait(false);
        }

        if (Rpc is not null)
        {
            scenarios["rpc"] = Rpc.GetState();
        }

        if (Terminal is not null)
        {
            var terminalState = await Terminal.GetStateAsync().ConfigureAwait(false);
            if (Options.Mode is "all" or "terminal" or "terminal-electric")
            {
                scenarios["terminal"] = terminalState;
            }

            if (Options.Mode is "all" or "electric" or "terminal-electric")
            {
                scenarios["electric"] = terminalState;
            }
        }

        if (EioSuite is not null)
        {
            scenarios["eioProtocolSuite"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["path"] = EioSuite.Engine.Options.NormalizedPath,
                ["pingInterval"] = EioSuite.Engine.Options.PingInterval,
                ["pingTimeout"] = EioSuite.Engine.Options.PingTimeout,
                ["maxPayload"] = EioSuite.Engine.Options.MaxHttpBufferSize,
                ["clientsCount"] = EioSuite.Engine.ClientsCount,
            };
        }

        if (SioSuite is not null)
        {
            scenarios["sioProtocolSuite"] = new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["path"] = SioSuite.Server.Options.NormalizedPath,
                ["connectTimeout"] = SioSuite.Server.Options.ConnectTimeout,
                ["pingInterval"] = SioSuite.Server.Options.PingInterval,
                ["pingTimeout"] = SioSuite.Server.Options.PingTimeout,
                ["maxPayload"] = SioSuite.Server.Options.MaxHttpBufferSize,
                ["namespaces"] = new[] { "/", "/custom" },
                ["clientsCount"] = SioSuite.ClientsCount,
            };
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["mode"] = Options.Mode,
            ["url"] = BoundUrl,
            ["port"] = BoundPort,
            ["urls"] = Urls,
            ["scenarios"] = scenarios,
            ["redis"] = Redis.GetState(),
            ["managedListener"] = Managed.GetState(),
        };
    }

    private Task<Dictionary<string, object?>> ExecuteControlEmitAsync(JsonElement body)
    {
        return Task.Run(async () =>
        {
            try
            {
                var scenarioName = ScenarioJson.GetString(body, "scenario");
                var effectiveScenario = scenarioName ?? (Options.Mode == "all" ? "gateway-device" : Options.Mode);
                var target = ResolveTarget(scenarioName, ScenarioJson.GetString(body, "namespace"));
                var eventName = ScenarioJson.GetString(body, "event")
                    ?? throw new ArgumentException("Control emit requires 'event'.");
                var args = ScenarioJson.GetArgs(body);
                var ack = ScenarioJson.GetBool(body, "ack", true);
                var timeoutMs = ScenarioJson.GetInt(body, "timeoutMs") ?? 2000;
                var targetSocketId = ScenarioJson.GetString(body, "targetSocketId");
                if (!string.IsNullOrWhiteSpace(targetSocketId))
                {
                    var socket = FindSocket(target.Server, target.Namespace, targetSocketId);
                    if (socket is null)
                    {
                        return ErrorResult($"Socket '{targetSocketId}' not found.");
                    }

                    // Registry-like consumers use server.to(socketId).timeout(ms).emit(event, ..., ack);
                    // every socket auto-joins its own id room, so route that path through the broadcast
                    // operator + adapter acknowledgement aggregation. Terminal/electric commands use the
                    // socket-level timeout emit path by default.
                    var viaBroadcast = ScenarioJson.GetBool(
                        body,
                        "broadcast",
                        string.Equals(effectiveScenario, "registry", StringComparison.OrdinalIgnoreCase));
                    if (ack && viaBroadcast)
                    {
                        var result = await target.Namespace
                            .In(targetSocketId)
                            .Timeout(timeoutMs)
                            .EmitWithAckAsync(eventName, args)
                            .ConfigureAwait(false);
                        return new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = true,
                            ["ack"] = true,
                            ["success"] = result.IsSuccess,
                            ["timedOut"] = result.TimedOut,
                            ["error"] = result.Error,
                            ["responses"] = result.Responses.Select(item => (object)item).ToArray(),
                            ["args"] = result.ResponseCount > 0 ? result.Responses[0] : Array.Empty<object?>(),
                        };
                    }

                    if (ack)
                    {
                        var result = await socket.EmitWithAckAsync(eventName, args, timeoutMs).ConfigureAwait(false);
                        return new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = true,
                            ["ack"] = true,
                            ["success"] = result.IsSuccess,
                            ["timedOut"] = result.TimedOut,
                            ["error"] = result.Error,
                            ["args"] = result.Args,
                        };
                    }

                    await socket.EmitAsync(eventName, args).ConfigureAwait(false);
                    return new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["ok"] = true,
                        ["ack"] = false,
                    };
                }

                var room = ScenarioJson.GetString(body, "room");
                var except = ScenarioJson.GetString(body, "except");
                var local = ScenarioJson.GetBool(body, "local");
                var op = string.IsNullOrWhiteSpace(room)
                    ? (local ? target.Namespace.Local() : target.Namespace.Local())
                    : target.Namespace.In(room);
                if (local)
                {
                    op = op.Local();
                }

                if (!string.IsNullOrWhiteSpace(except))
                {
                    op = op.Except(except);
                }

                if (ack)
                {
                    var result = await op.Timeout(timeoutMs).EmitWithAckAsync(eventName, args).ConfigureAwait(false);
                    return new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["ok"] = true,
                        ["ack"] = true,
                        ["success"] = result.IsSuccess,
                        ["timedOut"] = result.TimedOut,
                        ["error"] = result.Error,
                        ["responses"] = result.Responses.Select(item => (object)item).ToArray(),
                    };
                }

                var emitted = await op.EmitAsync(eventName, args).ConfigureAwait(false);
                return new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["ok"] = true,
                    ["ack"] = false,
                    ["emitted"] = emitted,
                };
            }
            catch (Exception exception)
            {
                return ErrorResult(exception.Message);
            }
        });
    }

    private async Task<Dictionary<string, object?>> ExecuteControlFetchAsync(JsonElement body)
    {
        try
        {
            var target = ResolveTarget(ScenarioJson.GetString(body, "scenario"), ScenarioJson.GetString(body, "namespace"));
            var room = ScenarioJson.GetString(body, "room");
            var timeoutMs = ScenarioJson.GetInt(body, "timeoutMs") ?? 2000;
            IReadOnlyList<ISocketIoRemoteSocket> sockets;
            if (!string.IsNullOrWhiteSpace(room))
            {
                sockets = await target.Namespace.In(room).Timeout(timeoutMs).FetchSocketsAsync().ConfigureAwait(false);
            }
            else
            {
                sockets = await target.Namespace.FetchSocketsAsync(timeoutMs).ConfigureAwait(false);
            }

            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["ok"] = true,
                ["sockets"] = sockets.Select(ScenarioJson.SerializeSocket).ToArray(),
            };
        }
        catch (Exception exception)
        {
            return ErrorResult(exception.Message);
        }
    }

    private async Task<Dictionary<string, object?>> ExecuteControlServerSideEmitAsync(JsonElement body)
    {
        try
        {
            var target = ResolveTarget(ScenarioJson.GetString(body, "scenario"), null);
            var eventName = ScenarioJson.GetString(body, "event")
                ?? throw new ArgumentException("Server-side emit requires 'event'.");
            var args = ScenarioJson.GetArgs(body);
            var ack = ScenarioJson.GetBool(body, "ack");
            var timeoutMs = ScenarioJson.GetInt(body, "timeoutMs");
            if (ack)
            {
                var result = timeoutMs.HasValue
                    ? await target.Server.ServerSideEmitWithAckAsync(eventName, args, timeoutMs.Value).ConfigureAwait(false)
                    : await target.Server.ServerSideEmitWithAckAsync(eventName, args).ConfigureAwait(false);
                return new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["ok"] = result.IsSuccess,
                    ["error"] = result.Error,
                    ["responses"] = result.Responses,
                };
            }

            await target.Server.ServerSideEmitAsync(eventName, args).ConfigureAwait(false);
            return new Dictionary<string, object?>(1, StringComparer.Ordinal) { ["ok"] = true };
        }
        catch (Exception exception)
        {
            return ErrorResult(exception.Message);
        }
    }

    private static Dictionary<string, object?> ErrorResult(string message) => new(StringComparer.Ordinal)
    {
        ["ok"] = false,
        ["error"] = message,
    };

    private (SocketIoServer Server, SocketIoNamespace Namespace) ResolveTarget(string? scenario, string? @namespace)
    {
        scenario ??= Options.Mode switch
        {
            "all" => "gateway-device",
            "router" => "router",
            "gateway-device" => "gateway-device",
            "gateway-api" => "gateway-api",
            _ => Options.Mode,
        };

        SocketIoServer? server = null;
        switch (scenario.ToLowerInvariant())
        {
            case "router":
                server = Router?.DedicatedServer;
                break;
            case "routerlegacy":
            case "router-legacy":
                server = Router?.LegacyServer;
                break;
            case "tunnel":
                server = Tunnel?.Server;
                break;
            case "gatewaydevice":
            case "gateway-device":
                server = GatewayDevice?.Server;
                break;
            case "gatewayapi":
            case "gateway-api":
                server = GatewayApi?.Server;
                break;
            case "registry":
                server = Registry?.Server;
                break;
            case "rpc":
                server = Rpc?.Server;
                break;
            case "terminal":
            case "electric":
            case "terminal-electric":
                server = Terminal?.Server;
                break;
            case "sio-protocol-suite":
                server = SioSuite?.Server;
                break;
            case "managed":
                server = Managed.CurrentServer;
                break;
            default:
                throw new ArgumentException($"Unknown scenario '{scenario}'.");
        }

        if (server is null)
        {
            throw new InvalidOperationException($"Scenario '{scenario}' is not enabled in mode '{Options.Mode}'.");
        }

        var targetNamespace = string.IsNullOrWhiteSpace(@namespace) || @namespace == "/"
            ? server.Sockets
            : server.Of(@namespace);
        return (server, targetNamespace);
    }

    private static SocketIoSocket? FindSocket(SocketIoServer server, SocketIoNamespace @namespace, string socketId)
    {
        if (@namespace.Sockets.TryGetValue(socketId, out var socket))
        {
            return socket;
        }

        if (server.Sockets.Sockets.TryGetValue(socketId, out socket))
        {
            return socket;
        }

        if (server.Options.NormalizedPath == "/" && !ReferenceEquals(server.Sockets, @namespace)
            && server.Sockets.Sockets.TryGetValue(socketId, out socket))
        {
            return socket;
        }

        return null;
    }

    private static int ParseRedisControlPort(JsonElement body, int defaultPort)
    {
        if (!body.TryGetProperty("port", out var portElement))
        {
            return defaultPort;
        }

        if (!portElement.TryGetInt32(out var port))
        {
            throw new ArgumentException("Redis port must be an integer between 1 and 65535.");
        }

        if (port is < 1 or > 65535)
        {
            throw new ArgumentException("Redis port must be between 1 and 65535.");
        }

        return port;
    }

    private List<AdapterNamespaceTarget> BuildRedisTargets()
    {
        var result = new List<AdapterNamespaceTarget>();
        var seen = new HashSet<SocketIoNamespace>();
        void Add(SocketIoServer? server)
        {
            if (server is null)
            {
                return;
            }

            if (seen.Add(server.Sockets))
            {
                result.Add(new AdapterNamespaceTarget(server, server.Sockets));
            }
        }

        Add(Router?.LegacyServer);
        Add(Router?.DedicatedServer);
        if (Router is not null)
        {
            var sdtusNamespace = Router.DedicatedServer.Of("/sdtus");
            if (seen.Add(sdtusNamespace))
            {
                result.Add(new AdapterNamespaceTarget(Router.DedicatedServer, sdtusNamespace));
            }
        }

        Add(Tunnel?.Server);
        Add(GatewayDevice?.Server);
        Add(GatewayApi?.Server);
        Add(Registry?.Server);
        Add(Rpc?.Server);
        Add(Terminal?.Server);
        Add(SioSuite?.Server);
        Add(Feature?.Server);
        Add(Feature?.InitialServer);
        if (SioSuite is not null)
        {
            var custom = SioSuite.Server.Of("/custom");
            if (seen.Add(custom))
            {
                result.Add(new AdapterNamespaceTarget(SioSuite.Server, custom));
            }
        }

        Add(Managed.CurrentServer);
        return result;
    }

    private List<SocketIoServer> GetScenarioServers()
    {
        var servers = new List<SocketIoServer>();
        var seen = new HashSet<SocketIoServer>();
        void Add(SocketIoServer? server)
        {
            if (server is not null && seen.Add(server))
            {
                servers.Add(server);
            }
        }

        Add(Router?.LegacyServer);
        Add(Router?.DedicatedServer);
        Add(Tunnel?.Server);
        Add(GatewayDevice?.Server);
        Add(GatewayApi?.Server);
        Add(Registry?.Server);
        Add(Rpc?.Server);
        Add(Terminal?.Server);
        Add(SioSuite?.Server);
        Add(Feature?.Server);
        Add(Feature?.InitialServer);
        return servers;
    }

    private int BoundaryClientsCount()
    {
        var count = 0;
        foreach (var server in GetScenarioServers())
        {
            count += server.Engine.ClientsCount;
        }

        return count;
    }

    private static SocketIoServer CreateSharedSdtuServer()
    {
        return new SocketIoServer(new SocketIoServerOptions
        {
            Path = "/SDTU",
            Transports = ["websocket", "polling"],
            MaxHttpBufferSize = 256 * 1024,
            Cors = new SocketIoCorsOptions { Origin = false },
        });
    }

    private static SocketIoServer CreateSharedRootServer()
    {
        return new SocketIoServer(new SocketIoServerOptions
        {
            Path = "/",
            Transports = ["websocket", "polling"],
            ConnectTimeout = 30_000,
            PingTimeout = 60_000,
            PingInterval = 30_000,
            UpgradeTimeout = 10_000,
            MaxHttpBufferSize = 100_000_000,
            PerMessageDeflate = true,
            HttpCompression = true,
            Cookie = false,
            ServeClient = false,
            Cors = new SocketIoCorsOptions { Origin = false },
        });
    }
}
