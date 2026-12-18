using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class TerminalElectricScenario
{
    private readonly object _gate = new();
    private readonly Dictionary<string, TerminalSocketEntry> _sockets = new(StringComparer.Ordinal);
    private readonly List<Dictionary<string, object?>> _serverSideEvents = new();
    private readonly bool _electricOnly;
    private readonly bool _sharedServer;

    public TerminalElectricScenario(bool electricOnly = false, SocketIoServer? sharedServer = null)
    {
        _electricOnly = electricOnly;
        _sharedServer = sharedServer is not null;
        if (sharedServer is not null)
        {
            Server = sharedServer;
        }
        else if (electricOnly)
        {
            Server = new SocketIoServer(new SocketIoServerOptions
            {
                Path = "/SDTU",
                Transports = ["websocket"],
                PingInterval = 25_000,
                PingTimeout = 6_000,
                MaxHttpBufferSize = 100_000_000,
                AllowUpgrades = true,
                PerMessageDeflate = false,
                HttpCompression = true,
                Cookie = false,
                ServeClient = false,
                Cors = new SocketIoCorsOptions
                {
                    Origin = "*",
                    Methods = ["GET", "POST", "PUT", "PATCH", "DELETE"],
                    Credentials = true,
                },
            });
        }
        else
        {
            Server = new SocketIoServer(new SocketIoServerOptions
            {
                Path = "/SDTU",
                Transports = ["websocket", "polling"],
                MaxHttpBufferSize = null,
                Cookie = false,
                ServeClient = false,
            });
        }

        Server.Sockets.Use(Middleware);
        Server.Sockets.OnConnection(HandleConnection);
        if (!_sharedServer)
        {
            Server.Sockets.OnServerSideEvent("echo", context =>
            {
                lock (_gate)
                {
                    _serverSideEvents.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["event"] = context.EventName,
                        ["args"] = context.Args,
                        ["ack"] = true,
                    });
                }

                var response = context.Args.Length > 0 ? context.Args[0] : null;
                return context.Ack(new object?[] { response });
            });
        }
    }

    public SocketIoServer Server { get; }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    public bool ElectricOnly => _electricOnly;

    public async Task<Dictionary<string, object?>> GetStateAsync()
    {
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
            var sockets = _sockets.Values
                .OrderBy(entry => entry.SocketId, StringComparer.Ordinal)
                .Select(entry => new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["socketId"] = entry.SocketId,
                    ["connected"] = entry.Connected,
                    ["auth"] = entry.SafeAuth,
                    ["rooms"] = Server.Sockets.Sockets.TryGetValue(entry.SocketId, out var socket)
                        ? socket.Rooms.OrderBy(room => room, StringComparer.Ordinal).ToArray()
                        : Array.Empty<string>(),
                    ["connPackets"] = entry.ConnPackets.TakeLast(100).ToArray(),
                    ["events"] = entry.Events.TakeLast(100).ToArray(),
                    ["disconnectReason"] = entry.DisconnectReason,
                })
                .ToArray();
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["clientsCount"] = ClientsCount,
                ["rooms"] = Server.Sockets.Adapter.Rooms
                    .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                    .ToDictionary(
                        pair => pair.Key,
                        pair => (object?)pair.Value.OrderBy(id => id, StringComparer.Ordinal).ToArray(),
                        StringComparer.Ordinal),
                ["sockets"] = sockets,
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
        var handshake = socket.Handshake;
        if (ScenarioJson.GetAuthBool(handshake, "deny")
            || ScenarioJson.GetAuthBool(handshake, "invalid")
            || string.Equals(ScenarioJson.GetAuthString(handshake, "token"), "invalid", StringComparison.OrdinalIgnoreCase)
            || ScenarioJson.ReadHeader(handshake, "x-sdtu-deny") is "1" or "true")
        {
            await next(new SocketIoMiddlewareException("Device validation failed")).ConfigureAwait(false);
            return;
        }

        await next().ConfigureAwait(false);
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        var handshake = socket.Handshake;
        var auth = ScenarioJson.TryDictionary(handshake.Auth);
        var safeAuth = new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["id"] = ScenarioJson.GetString(auth, "id"),
            ["sn"] = ScenarioJson.GetString(auth, "sn"),
            ["name"] = ScenarioJson.GetString(auth, "name"),
            ["version"] = ScenarioJson.GetString(auth, "version"),
            ["bc"] = ScenarioJson.GetString(auth, "bc"),
            ["model"] = ScenarioJson.GetString(auth, "model"),
            ["configured"] = ScenarioJson.GetBool(auth, "configured"),
            ["isPaused"] = ScenarioJson.GetBool(auth, "isPaused"),
            ["control"] = ScenarioJson.GetBool(auth, "control"),
            ["automation"] = ScenarioJson.GetBool(auth, "automation"),
        };

        var entry = new TerminalSocketEntry
        {
            SocketId = socket.Id,
            Connected = true,
            SafeAuth = safeAuth,
            Handshake = handshake,
        };
        lock (_gate)
        {
            _sockets[socket.Id] = entry;
        }

        void OnPacket(EngineIoPacket packet)
        {
            lock (_gate)
            {
                entry.ConnPackets.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["type"] = PacketTypeName(packet.Type),
                    ["binary"] = packet.IsBinary,
                    ["length"] = packet.IsBinary ? packet.BinaryData!.Length : packet.Data.Length,
                });
                if (entry.ConnPackets.Count > 200)
                {
                    entry.ConnPackets.RemoveRange(0, entry.ConnPackets.Count - 200);
                }
            }
        }

        socket.Conn.Packet += OnPacket;

        socket.OnAny(context =>
        {
            lock (_gate)
            {
                entry.Events.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["event"] = context.EventName,
                    ["argCount"] = context.Args.Length,
                    ["hasAck"] = context.Ack is not null,
                });
                if (entry.Events.Count > 200)
                {
                    entry.Events.RemoveRange(0, entry.Events.Count - 200);
                }
            }

            return Task.CompletedTask;
        });

        socket.On("ping", async context =>
        {
            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["errno"] = 0,
                        ["result"] = new Dictionary<string, object?>(StringComparer.Ordinal) { ["status"] = "ok" },
                    },
                }).ConfigureAwait(false);
            }
        });

        socket.On("subscribe", async context =>
        {
            var request = context.Args.Length > 0 ? ScenarioJson.TryDictionary(context.Args[0]) : null;
            var type = ScenarioJson.GetString(request, "type");
            if (string.IsNullOrWhiteSpace(type))
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[]
                    {
                        null,
                        new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["result"] = false,
                            ["data"] = "subscribe.type is required",
                        },
                    }).ConfigureAwait(false);
                }

                return;
            }

            var rooms = BuildRoomKeys(type, request, safeAuth);
            foreach (var room in rooms)
            {
                await socket.JoinAsync(room).ConfigureAwait(false);
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    null,
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["result"] = rooms.Count > 0,
                        ["data"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["res"] = rooms.Count > 0,
                            ["data"] = rooms,
                        },
                    },
                }).ConfigureAwait(false);
            }
        });

        socket.On("unsubscribe", async context =>
        {
            var request = context.Args.Length > 0 ? ScenarioJson.TryDictionary(context.Args[0]) : null;
            var rooms = BuildRoomKeys(ScenarioJson.GetString(request, "type") ?? string.Empty, request, safeAuth);
            foreach (var room in rooms)
            {
                await socket.LeaveAsync(room).ConfigureAwait(false);
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[] { null, true }).ConfigureAwait(false);
            }
        });

        socket.On("echo", async context =>
        {
            if (context.Ack is not null)
            {
                await context.Ack(context.Args).ConfigureAwait(false);
            }
        });

        socket.On("CMD", async context =>
        {
            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["errno"] = 0,
                        ["result"] = context.Args.Length > 0 ? context.Args[0] : null,
                    },
                }).ConfigureAwait(false);
            }
        });

        socket.On("disconnect", context =>
        {
            socket.Conn.Packet -= OnPacket;
            lock (_gate)
            {
                entry.Connected = false;
                entry.DisconnectReason = context.Args.Length > 0 ? context.Args[0] as string : null;
            }

            return Task.CompletedTask;
        });

        return Task.CompletedTask;
    }

    private static List<string> BuildRoomKeys(
        string type,
        Dictionary<string, object?>? request,
        Dictionary<string, object?> auth)
    {
        if (request is not null && ScenarioJson.GetString(request, "room") is { Length: > 0 } explicitRoom)
        {
            return [explicitRoom];
        }

        var parts = new List<string> { type.ToUpperInvariant() };
        if (request is not null)
        {
            AddIfPresent(parts, ScenarioJson.GetString(request, "event"));
            AddIfPresent(parts, ScenarioJson.GetString(request, "oid"));
            AddIfPresent(parts, ScenarioJson.GetString(request, "uid"));
            AddIfPresent(parts, ScenarioJson.GetString(request, "key"));
            if (request.TryGetValue("sn", out var snValue) && snValue is not null)
            {
                foreach (var sn in ScenarioJson.ToArgs(snValue))
                {
                    AddIfPresent(parts, Convert.ToString(sn, System.Globalization.CultureInfo.InvariantCulture));
                }
            }
        }

        if (parts.Count == 1)
        {
            AddIfPresent(parts, ScenarioJson.GetString(auth, "id"));
            AddIfPresent(parts, ScenarioJson.GetString(auth, "sn"));
        }

        return [string.Join("&", parts)];
    }

    private static void AddIfPresent(List<string> parts, string? value)
    {
        if (!string.IsNullOrWhiteSpace(value))
        {
            parts.Add(value);
        }
    }

    private static string PacketTypeName(EngineIoPacketType type) => type switch
    {
        EngineIoPacketType.Open => "open",
        EngineIoPacketType.Close => "close",
        EngineIoPacketType.Ping => "ping",
        EngineIoPacketType.Pong => "pong",
        EngineIoPacketType.Message => "message",
        EngineIoPacketType.Upgrade => "upgrade",
        EngineIoPacketType.Noop => "noop",
        _ => "unknown",
    };

    private sealed class TerminalSocketEntry
    {
        public string SocketId { get; init; } = string.Empty;
        public bool Connected { get; set; }
        public Dictionary<string, object?> SafeAuth { get; init; } = new(StringComparer.Ordinal);
        public SocketIoHandshake Handshake { get; init; } = new();
        public string? DisconnectReason { get; set; }
        public List<Dictionary<string, object?>> ConnPackets { get; } = new();
        public List<Dictionary<string, object?>> Events { get; } = new();
    }
}
