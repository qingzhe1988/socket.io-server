using System.Text;
using System.Text.Json;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class RegistryScenario
{
    private readonly object _gate = new();
    private readonly Dictionary<string, ServiceEntry> _services = new(StringComparer.Ordinal);
    private readonly List<Dictionary<string, object?>> _serverSideEvents = new();
    private readonly bool _sharedRoot;
    private string? _requiredToken;

    public RegistryScenario(SocketIoServer? sharedServer = null)
    {
        _sharedRoot = sharedServer is not null;
        if (sharedServer is not null)
        {
            Server = sharedServer;
        }
        else
        {
            var options = new SocketIoServerOptions
            {
                Path = "/",
                Transports = ["websocket"],
                MaxHttpBufferSize = 104_857_600,
                PingTimeout = 60_000,
                AllowUpgrades = true,
                HttpCompression = true,
                PerMessageDeflate = false,
                Cookie = false,
                ServeClient = false,
            };
            Server = new SocketIoServer(options);
        }

        Server.Sockets.Use(Middleware);
        Server.Sockets.OnConnection(HandleConnection);
        RegisterServerSideHandlers();
    }

    public SocketIoServer Server { get; }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    public void SetToken(string? token)
    {
        lock (_gate)
        {
            _requiredToken = string.IsNullOrEmpty(token) ? null : token;
        }
    }

    public async Task<Dictionary<string, object?>> GetStateAsync()
    {
        string? token;
        lock (_gate)
        {
            token = _requiredToken;
        }

        int serverCount = 1;
        try
        {
            serverCount = await Server.Sockets.Adapter.ServerCountAsync().ConfigureAwait(false);
        }
        catch
        {
        }

        lock (_gate)
        {
            var services = _services.Values
                .OrderBy(service => service.SocketId, StringComparer.Ordinal)
                .Select(service =>
                {
                    var rooms = Server.Sockets.Sockets.TryGetValue(service.SocketId, out var socket)
                        ? socket.Rooms.OrderBy(room => room, StringComparer.Ordinal).ToArray()
                        : Array.Empty<string>();
                    return new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["socketId"] = service.SocketId,
                        ["appId"] = service.AppId,
                        ["appName"] = service.AppName,
                        ["appURL"] = service.AppURL,
                        ["patterns"] = service.Patterns,
                        ["events"] = service.Events,
                        ["latency"] = service.Latency,
                        ["tasks"] = service.Tasks,
                        ["rooms"] = rooms,
                    };
                })
                .ToArray();
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["clientsCount"] = ClientsCount,
                ["tokenRequired"] = token is not null,
                ["services"] = services,
                ["rooms"] = Server.Sockets.Adapter.Rooms
                    .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                    .ToDictionary(
                        pair => pair.Key,
                        pair => (object?)pair.Value.OrderBy(id => id, StringComparer.Ordinal).ToArray(),
                        StringComparer.Ordinal),
                ["adapter"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["serverCount"] = serverCount,
                },
                ["serverSideEvents"] = _serverSideEvents.TakeLast(100).ToArray(),
            };
        }
    }

    private async Task Middleware(SocketIoSocket socket, SocketIoMiddlewareNext next)
    {
        await Task.Yield();
        var headers = socket.Handshake.Headers;
        var hasRegistryHeaders = headers.ContainsKey("sai") || headers.ContainsKey("san") || headers.ContainsKey("sau");
        if (_sharedRoot && !hasRegistryHeaders)
        {
            await next().ConfigureAwait(false);
            return;
        }

        if (!TryDecodeHeaders(headers, out _, out _, out _, out var error))
        {
            await next(new SocketIoMiddlewareException(error ?? "Invalid client handshake")).ConfigureAwait(false);
            return;
        }

        string? token;
        lock (_gate)
        {
            token = _requiredToken;
        }

        if (token is not null && ScenarioJson.GetAuthString(socket.Handshake, "token") != token)
        {
            await next(new SocketIoMiddlewareException("Incorrect token")).ConfigureAwait(false);
            return;
        }

        await next().ConfigureAwait(false);
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        var headers = socket.Handshake.Headers;
        var hasRegistryHeaders = headers.ContainsKey("sai") || headers.ContainsKey("san") || headers.ContainsKey("sau");
        if (_sharedRoot && !hasRegistryHeaders)
        {
            return Task.CompletedTask;
        }

        if (!TryDecodeHeaders(headers, out var appId, out var appName, out var appUrl, out _))
        {
            return Task.CompletedTask;
        }

        var auth = ScenarioJson.TryDictionary(socket.Handshake.Auth);
        var patterns = auth is not null && auth.TryGetValue("patterns", out var patternsValue)
            ? ScenarioJson.ToArgs(patternsValue)
            : Array.Empty<object?>();
        var events = auth is not null && auth.TryGetValue("events", out var eventsValue)
            ? eventsValue
            : new Dictionary<string, object?>(StringComparer.Ordinal);

        socket.Data = new JsonObject
        {
            ["appId"] = appId,
            ["appName"] = appName,
            ["appURL"] = appUrl,
            ["patterns"] = JsonSerializer.SerializeToNode(patterns),
        };

        socket.On("$SPE", async context =>
        {
            var ping = context.Args.Length > 0 ? ScenarioJson.TryDictionary(context.Args[0]) : null;
            ServiceEntry? updated = null;
            lock (_gate)
            {
                if (_services.TryGetValue(socket.Id, out var existing))
                {
                    if (ping is not null)
                    {
                        existing.Latency = ScenarioJson.GetInt(ping, "latency") ?? existing.Latency;
                        existing.Tasks = ScenarioJson.GetInt(ping, "tasks") ?? existing.Tasks;
                        if (ping.TryGetValue("events", out var newEvents) && newEvents is not null)
                        {
                            existing.Events = newEvents;
                        }
                    }

                    updated = existing;
                }
            }

            if (updated is not null)
            {
                _ = EmitServerSideSafeAsync("$SUE", BuildServiceInfo(updated));
            }

            if (context.Ack is not null)
            {
                await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
            }
        });

        socket.On("$SDIPE", async context =>
        {
            var packet = context.Args.Length > 0 ? context.Args[0] : null;
            string? serviceId = null;
            if (packet is string raw)
            {
                try
                {
                    using var document = JsonDocument.Parse(raw);
                    serviceId = ScenarioJson.GetString(document.RootElement, "$SERVICE_ID");
                }
                catch
                {
                }
            }

            string[] urls;
            lock (_gate)
            {
                urls = _services.Values
                    .Where(service => serviceId is null || service.AppId == serviceId)
                    .Select(service => service.AppURL)
                    .OrderBy(url => url, StringComparer.Ordinal)
                    .ToArray();
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[] { JsonSerializer.Serialize(urls) }).ConfigureAwait(false);
            }
        });

        socket.On("$FSE", async context =>
        {
            string payload;
            lock (_gate)
            {
                var byApp = new Dictionary<string, object?>(StringComparer.Ordinal);
                foreach (var group in _services.Values.GroupBy(service => service.AppId, StringComparer.Ordinal))
                {
                    byApp[group.Key] = group
                        .OrderBy(service => service.SocketId, StringComparer.Ordinal)
                        .Select(service => new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["socketId"] = service.SocketId,
                            ["appId"] = service.AppId,
                            ["appName"] = service.AppName,
                            ["appURL"] = service.AppURL,
                            ["events"] = service.Events,
                            ["latency"] = service.Latency,
                            ["tasks"] = service.Tasks,
                        })
                        .ToArray();
                }

                payload = JsonSerializer.Serialize(byApp);
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[] { payload }).ConfigureAwait(false);
            }
        });

        socket.On("$SIE", async context =>
        {
            if (context.Ack is not null)
            {
                var payload = context.Args.Length > 0 ? context.Args[0] : null;
                await context.Ack(new object?[] { payload }).ConfigureAwait(false);
            }
        });

        socket.On("$SPIE", async context =>
        {
            if (context.Ack is not null)
            {
                var payload = context.Args.Length > 0 ? context.Args[0] : null;
                await context.Ack(new object?[] { payload }).ConfigureAwait(false);
            }
        });

        socket.On("disconnect", disconnectContext =>
        {
            ServiceEntry? removed = null;
            lock (_gate)
            {
                if (_services.TryGetValue(socket.Id, out var entry))
                {
                    removed = entry;
                    _services.Remove(socket.Id);
                }
            }

            if (removed is not null)
            {
                var offline = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["socketId"] = removed.SocketId,
                    ["appId"] = removed.AppId,
                    ["appName"] = "OFFLINE",
                    ["appURL"] = string.Empty,
                    ["patterns"] = Array.Empty<object?>(),
                    ["events"] = new Dictionary<string, object?>(StringComparer.Ordinal),
                    ["latency"] = 0,
                    ["tasks"] = 0,
                };
                _ = EmitServerSideSafeAsync("$SOFFE", offline);
            }

            return Task.CompletedTask;
        });

        _ = RegisterServiceAsync(socket, appId, appName, appUrl, patterns, events);
        return Task.CompletedTask;
    }

    private async Task RegisterServiceAsync(
        SocketIoSocket socket,
        string appId,
        string appName,
        string appUrl,
        object?[] patterns,
        object? events)
    {
        try
        {
            await socket.JoinAsync(appId).ConfigureAwait(false);
            await socket.JoinAsync(socket.Id).ConfigureAwait(false);
            ServiceEntry entry;
            lock (_gate)
            {
                entry = new ServiceEntry
                {
                    SocketId = socket.Id,
                    AppId = appId,
                    AppName = appName,
                    AppURL = appUrl,
                    Patterns = patterns,
                    Events = events,
                };
                _services[socket.Id] = entry;
            }

            await EmitServerSideSafeAsync("$SONE", BuildServiceInfo(entry)).ConfigureAwait(false);
        }
        catch (Exception)
        {
            try
            {
                await socket.DisconnectAsync(close: true).ConfigureAwait(false);
            }
            catch
            {
            }
        }
    }

    private void RegisterServerSideHandlers()
    {
        void Record(string eventName, ServerSideEventContext context, bool ack)
        {
            lock (_gate)
            {
                _serverSideEvents.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["event"] = eventName,
                    ["args"] = context.Args,
                    ["ack"] = ack,
                });
                if (_serverSideEvents.Count > 200)
                {
                    _serverSideEvents.RemoveRange(0, _serverSideEvents.Count - 200);
                }
            }
        }

        foreach (var eventName in new[] { "$SONE", "$SOFFE", "$SUE", "$SPE" })
        {
            var captured = eventName;
            Server.Sockets.OnServerSideEvent(captured, context =>
            {
                Record(captured, context, ack: false);
                return Task.CompletedTask;
            });
        }

        if (!_sharedRoot)
        {
            Server.Sockets.OnServerSideEvent("echo", context =>
            {
                Record("echo", context, ack: true);
                var response = context.Args.Length > 0 ? context.Args[0] : null;
                return context.Ack(new object?[] { response });
            });
        }
    }

    private async Task EmitServerSideSafeAsync(string eventName, params object?[] args)
    {
        try
        {
            await Server.ServerSideEmitAsync(eventName, args).ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static Dictionary<string, object?> BuildServiceInfo(ServiceEntry entry)
    {
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["socketId"] = entry.SocketId,
            ["appId"] = entry.AppId,
            ["appName"] = entry.AppName,
            ["appURL"] = entry.AppURL,
            ["patterns"] = entry.Patterns,
            ["events"] = entry.Events,
            ["latency"] = entry.Latency,
            ["tasks"] = entry.Tasks,
        };
    }

    private static bool TryDecodeHeaders(
        IReadOnlyDictionary<string, string> headers,
        out string appId,
        out string appName,
        out string appUrl,
        out string? error)
    {
        appId = string.Empty;
        appName = string.Empty;
        appUrl = string.Empty;
        error = null;

        if (!headers.TryGetValue("sai", out var sai)
            || !headers.TryGetValue("san", out var san)
            || !headers.TryGetValue("sau", out var sau))
        {
            error = "Invalid client handshake: missing sai/san/sau headers";
            return false;
        }

        try
        {
            appId = Encoding.UTF8.GetString(Convert.FromBase64String(sai));
            appName = Encoding.UTF8.GetString(Convert.FromBase64String(san));
            appUrl = Encoding.UTF8.GetString(Convert.FromBase64String(sau));
        }
        catch (FormatException)
        {
            error = "Invalid client handshake: sai/san/sau headers must be base64";
            return false;
        }

        if (string.IsNullOrWhiteSpace(appId) || string.IsNullOrWhiteSpace(appName) || string.IsNullOrWhiteSpace(appUrl))
        {
            error = "Invalid client handshake: empty decoded header value";
            return false;
        }

        return true;
    }

    private sealed class ServiceEntry
    {
        public string SocketId { get; init; } = string.Empty;
        public string AppId { get; init; } = string.Empty;
        public string AppName { get; init; } = string.Empty;
        public string AppURL { get; init; } = string.Empty;
        public object?[] Patterns { get; init; } = Array.Empty<object?>();
        public object? Events { get; set; } = new Dictionary<string, object?>(StringComparer.Ordinal);
        public int Latency { get; set; }
        public int Tasks { get; set; }
    }
}
