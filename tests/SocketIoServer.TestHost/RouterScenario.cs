using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class RouterScenario
{
    private readonly object _gate = new();
    private readonly Dictionary<string, SdtuRecord> _records = new(StringComparer.Ordinal);
    private readonly Dictionary<string, HashSet<string>> _socketIdsBySdtu = new(StringComparer.Ordinal);
    private RouterAuth _auth = new();

    public RouterScenario(SocketIoServer? sharedLegacyServer = null)
    {
        const int maxBufferBytes = 256 * 1024;

        if (sharedLegacyServer is not null)
        {
            LegacyServer = sharedLegacyServer;
        }
        else
        {
            var legacyOptions = new SocketIoServerOptions
            {
                Path = "/SDTU",
                Transports = ["websocket", "polling"],
                MaxHttpBufferSize = maxBufferBytes,
                Cors = new SocketIoCorsOptions { Origin = false },
            };
            LegacyServer = new SocketIoServer(legacyOptions);
        }

        ConfigureNamespace(LegacyServer.Sockets);

        var dedicatedOptions = new SocketIoServerOptions
        {
            Path = "/socket.io",
            Transports = ["websocket", "polling"],
            MaxHttpBufferSize = maxBufferBytes,
            Cors = new SocketIoCorsOptions { Origin = false },
        };
        DedicatedServer = new SocketIoServer(dedicatedOptions);
        ConfigureNamespace(DedicatedServer.Sockets);
        ConfigureNamespace(DedicatedServer.Of("/sdtus"));
    }

    public SocketIoServer LegacyServer { get; }

    public SocketIoServer DedicatedServer { get; }

    public IReadOnlyList<SocketIoServer> Servers => [LegacyServer, DedicatedServer];

    public int ClientsCount => LegacyServer.Engine.ClientsCount + DedicatedServer.Engine.ClientsCount;

    public void SetAuth(string? username, string? password, string? clientId)
    {
        lock (_gate)
        {
            _auth = new RouterAuth
            {
                Username = string.IsNullOrEmpty(username) ? null : username,
                Password = string.IsNullOrEmpty(password) ? null : password,
                ClientId = string.IsNullOrEmpty(clientId) ? null : clientId,
            };
        }
    }

    public Dictionary<string, object?> GetState()
    {
        lock (_gate)
        {
            var sdtus = _records.Values
                .OrderBy(record => record.Id, StringComparer.Ordinal)
                .Select(record => new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["id"] = record.Id,
                    ["name"] = record.Name,
                    ["version"] = record.Version,
                    ["build"] = record.Build,
                    ["sn"] = record.Sn,
                    ["bc"] = record.Bc,
                    ["model"] = record.Model,
                    ["configured"] = record.Configured,
                    ["localTimestamp"] = record.LocalTimestamp,
                    ["receivedAt"] = record.ReceivedAt,
                    ["adapters"] = record.Adapters,
                    ["connected"] = _socketIdsBySdtu.TryGetValue(record.Id, out var ids) && ids.Count > 0,
                    ["sockets"] = _socketIdsBySdtu.TryGetValue(record.Id, out ids)
                        ? ids.OrderBy(id => id, StringComparer.Ordinal).ToArray()
                        : Array.Empty<string>(),
                })
                .ToArray();

            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["clientsCount"] = ClientsCount,
                ["legacyClientsCount"] = LegacyServer.Engine.ClientsCount,
                ["dedicatedClientsCount"] = DedicatedServer.Engine.ClientsCount,
                ["sdtus"] = sdtus,
                ["auth"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["username"] = _auth.Username,
                    ["passwordConfigured"] = _auth.Password is not null,
                    ["clientId"] = _auth.ClientId,
                },
            };
        }
    }

    private void ConfigureNamespace(SocketIoNamespace @namespace)
    {
        @namespace.Use(Middleware);
        @namespace.OnConnection(HandleConnection);
    }

    private Task Middleware(SocketIoSocket socket, SocketIoMiddlewareNext next)
    {
        var handshake = socket.Handshake;
        if (ScenarioJson.GetAuthBool(handshake, "deny")
            || ScenarioJson.ReadHeader(handshake, "x-sdtu-deny") is "1" or "true")
        {
            return next(new SocketIoMiddlewareException("SDTU connection rejected by test middleware"));
        }

        RouterAuth auth;
        lock (_gate)
        {
            auth = _auth;
        }

        if (auth.Username is not null || auth.Password is not null || auth.ClientId is not null)
        {
            var valid = (auth.ClientId is null || ScenarioJson.GetAuthString(handshake, "clientId") == auth.ClientId)
                && (auth.Username is null || ScenarioJson.GetAuthString(handshake, "username") == auth.Username)
                && (auth.Password is null || ScenarioJson.GetAuthString(handshake, "password") == auth.Password);
            if (!valid)
            {
                return next(new SocketIoMiddlewareException("Invalid SDTU Socket.IO credentials"));
            }
        }

        // Loopback tests model the router's mockHardware configuration where local connections are
        // treated as downlink addresses; the downlink header lets tests exercise rejection deterministically.
        if (ScenarioJson.ReadHeader(handshake, "x-downlink") == "external")
        {
            return next(new SocketIoMiddlewareException("SDTU connection must originate from the downlink network"));
        }

        return next();
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        void Accept(SocketIoEventContext context)
        {
            AcceptStatus(socket, context.Args.Length > 0 ? context.Args[0] : null);
        }

        socket.On("device.status", context =>
        {
            Accept(context);
            return Task.CompletedTask;
        });
        socket.On("ping", context =>
        {
            Accept(context);
            return Task.CompletedTask;
        });
        socket.On("disconnect", _ =>
        {
            lock (_gate)
            {
                foreach (var entry in _socketIdsBySdtu.Values)
                {
                    entry.Remove(socket.Id);
                }

                foreach (var key in _socketIdsBySdtu.Where(pair => pair.Value.Count == 0).Select(pair => pair.Key).ToArray())
                {
                    _socketIdsBySdtu.Remove(key);
                }
            }

            return Task.CompletedTask;
        });
        return Task.CompletedTask;
    }

    private void AcceptStatus(SocketIoSocket socket, object? payload)
    {
        var source = ScenarioJson.TryDictionary(payload);
        if (source is null)
        {
            return;
        }

        var id = ScenarioJson.GetString(source, "id");
        var name = ScenarioJson.GetString(source, "name");
        if (string.IsNullOrWhiteSpace(id) || string.IsNullOrWhiteSpace(name))
        {
            return;
        }

        var timestamp = ScenarioJson.GetLong(source, "localTimestamp") ?? 0;
        if (timestamp <= 0)
        {
            return;
        }

        var adapters = new List<Dictionary<string, object?>>();
        if (source.TryGetValue("adapters", out var adaptersValue) && adaptersValue is not null)
        {
            var items = ScenarioJson.ToArgs(adaptersValue);
            foreach (var item in items)
            {
                var adapter = ScenarioJson.TryDictionary(item);
                if (adapter is null)
                {
                    continue;
                }

                var adapterId = ScenarioJson.GetString(adapter, "id");
                var adapterName = ScenarioJson.GetString(adapter, "name");
                if (string.IsNullOrWhiteSpace(adapterId) || string.IsNullOrWhiteSpace(adapterName))
                {
                    continue;
                }

                adapters.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["id"] = adapterId,
                    ["name"] = adapterName,
                    ["type"] = ScenarioJson.GetString(adapter, "type"),
                    ["bc"] = ScenarioJson.GetString(adapter, "bc"),
                    ["version"] = ScenarioJson.GetString(adapter, "version"),
                    ["status"] = ScenarioJson.GetString(adapter, "status"),
                    ["configured"] = ScenarioJson.GetBool(adapter, "configured"),
                    ["connected"] = ScenarioJson.GetBool(adapter, "connected"),
                });
            }
        }

        var record = new SdtuRecord
        {
            Id = id.Trim(),
            Name = name.Trim(),
            Version = ScenarioJson.GetString(source, "version"),
            Build = ScenarioJson.GetString(source, "build"),
            Sn = ScenarioJson.GetString(source, "sn"),
            Bc = ScenarioJson.GetString(source, "bc"),
            Model = ScenarioJson.GetString(source, "model"),
            Configured = ScenarioJson.GetBool(source, "configured"),
            LocalTimestamp = timestamp,
            ReceivedAt = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
            Adapters = adapters.ToArray(),
        };

        lock (_gate)
        {
            _records[record.Id] = record;
            if (!_socketIdsBySdtu.TryGetValue(record.Id, out var sockets))
            {
                sockets = new HashSet<string>(StringComparer.Ordinal);
                _socketIdsBySdtu[record.Id] = sockets;
            }

            sockets.Add(socket.Id);
        }
    }

    private sealed class RouterAuth
    {
        public string? Username { get; init; }
        public string? Password { get; init; }
        public string? ClientId { get; init; }
    }

    private sealed class SdtuRecord
    {
        public string Id { get; init; } = string.Empty;
        public string Name { get; init; } = string.Empty;
        public string? Version { get; init; }
        public string? Build { get; init; }
        public string? Sn { get; init; }
        public string? Bc { get; init; }
        public string? Model { get; init; }
        public bool? Configured { get; init; }
        public long LocalTimestamp { get; init; }
        public long ReceivedAt { get; init; }
        public Dictionary<string, object?>[] Adapters { get; init; } = Array.Empty<Dictionary<string, object?>>();
    }
}
