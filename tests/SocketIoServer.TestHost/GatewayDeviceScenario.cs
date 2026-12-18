using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class GatewayDeviceScenario
{
    private static readonly HashSet<string> ControlEventNames = new(StringComparer.Ordinal)
    {
        "echo",
        "broadcast",
        "fetch",
        "join",
        "leave",
        "server-side-emit",
        "ping",
    };

    private readonly object _gate = new();
    private readonly Dictionary<string, DeviceEntry> _devices = new(StringComparer.Ordinal);
    private readonly List<Dictionary<string, object?>> _events = new();
    private readonly List<Dictionary<string, object?>> _serverSideEvents = new();
    private readonly bool _sharedRoot;

    public GatewayDeviceScenario(SocketIoServer? sharedServer = null)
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
            };
            Server = new SocketIoServer(options);
        }

        RegisterServerSideHandlers();
        Server.Sockets.OnConnection(HandleConnection);
    }

    public SocketIoServer Server { get; }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    public Dictionary<string, object?> GetState()
    {
        lock (_gate)
        {
            var rooms = Server.Sockets.Adapter.Rooms
                .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                .ToDictionary(
                    pair => pair.Key,
                    pair => (object?)pair.Value.OrderBy(id => id, StringComparer.Ordinal).ToArray(),
                    StringComparer.Ordinal);
            var devices = _devices.Values
                .OrderBy(device => device.SocketId, StringComparer.Ordinal)
                .Select(device => new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["socketId"] = device.SocketId,
                    ["serialNumber"] = device.SerialNumber,
                    ["version"] = device.Version,
                    ["room"] = device.SerialNumber,
                    ["handshake"] = ScenarioJson.SerializeHandshake(device.Handshake),
                })
                .ToArray();
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["clientsCount"] = ClientsCount,
                ["rooms"] = rooms,
                ["devices"] = devices,
                ["events"] = _events.TakeLast(100).ToArray(),
                ["serverSideEvents"] = _serverSideEvents.TakeLast(100).ToArray(),
            };
        }
    }

    private void RegisterServerSideHandlers()
    {
        Server.Sockets.OnServerSideEvent("device-online-count", context =>
        {
            var serial = context.Args.Length > 0 ? context.Args[0] as string : null;
            var count = 0;
            if (!string.IsNullOrEmpty(serial) && Server.Sockets.Adapter.Rooms.TryGetValue(serial, out var ids))
            {
                count = ids.Count;
            }

            RecordServerSideEvent(context.EventName, context.Args, ack: true);
            return context.Ack(new object?[] { count });
        });
        Server.Sockets.OnServerSideEvent("device.onlineCount", context =>
        {
            var serial = context.Args.Length > 0 ? context.Args[0] as string : null;
            var count = 0;
            if (!string.IsNullOrEmpty(serial) && Server.Sockets.Adapter.Rooms.TryGetValue(serial, out var ids))
            {
                count = ids.Count;
            }

            RecordServerSideEvent(context.EventName, context.Args, ack: true);
            return context.Ack(new object?[] { count });
        });
        Server.Sockets.OnServerSideEvent("ONLINE_CLIENT_SNAPSHOT", context =>
        {
            var clients = Server.Sockets.Sockets.Values
                .Where(socket => ScenarioJson.GetJsonString(socket.Data, "clientType") == "console-main")
                .Select(socket => new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["uid"] = ScenarioJson.GetJsonString(socket.Data, "uid"),
                    ["account"] = ScenarioJson.GetJsonString(socket.Data, "account"),
                    ["name"] = ScenarioJson.GetJsonString(socket.Data, "name"),
                    ["oid"] = ScenarioJson.GetJsonString(socket.Data, "oid"),
                    ["connectedAt"] = ScenarioJson.GetJsonString(socket.Data, "connectedAt"),
                    ["connectionIp"] = ScenarioJson.GetJsonString(socket.Data, "connectionIp"),
                    ["loginIp"] = ScenarioJson.GetJsonString(socket.Data, "loginIp"),
                })
                .ToArray();
            RecordServerSideEvent(context.EventName, context.Args, ack: true);
            return context.Ack(new object?[] { clients });
        });
        Server.Sockets.OnServerSideEvent("DEVICE_DATA_ROOM_OWNER", context =>
        {
            RecordServerSideEvent(context.EventName, context.Args, ack: false);
            return Task.CompletedTask;
        });
        Server.Sockets.OnServerSideEvent("DEVICE_DATA_ROOM_SNAPSHOT_REQUEST", context =>
        {
            RecordServerSideEvent(context.EventName, context.Args, ack: false);
            return Task.CompletedTask;
        });
        Server.Sockets.OnServerSideEvent("DEVICE_DATA_ROOM_SNAPSHOT", context =>
        {
            RecordServerSideEvent(context.EventName, context.Args, ack: false);
            return Task.CompletedTask;
        });
        Server.Sockets.OnServerSideEvent("echo", context =>
        {
            RecordServerSideEvent(context.EventName, context.Args, ack: true);
            var response = context.Args.Length > 0 ? context.Args[0] : null;
            return context.Ack(new object?[] { response });
        });
        Server.Sockets.OnServerSideEvent("server.ping", context =>
        {
            RecordServerSideEvent(context.EventName, context.Args, ack: true);
            var response = context.Args.Length > 0 ? context.Args[0] : "pong";
            return context.Ack(new object?[] { response });
        });
    }

    private void RecordServerSideEvent(string eventName, object?[] args, bool ack)
    {
        lock (_gate)
        {
            _serverSideEvents.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["event"] = eventName,
                ["args"] = args,
                ["ack"] = ack,
            });
            if (_serverSideEvents.Count > 200)
            {
                _serverSideEvents.RemoveRange(0, _serverSideEvents.Count - 200);
            }
        }
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        if (_sharedRoot && ScenarioJson.ReadHeader(socket.Handshake, "sai") is not null)
        {
            return Task.CompletedTask;
        }

        var handshake = socket.Handshake;
        var serial = ExtractSerialNumber(handshake);
        var version = ExtractVersion(handshake);

        if (!string.IsNullOrWhiteSpace(serial))
        {
            var existingData = socket.Data;
            existingData["serialNumber"] = serial;
            existingData["version"] = version;
            existingData["sn"] = serial;
            existingData["interactive"] = true;
            socket.Data = existingData;
        }

        lock (_gate)
        {
            _devices[socket.Id] = new DeviceEntry
            {
                SocketId = socket.Id,
                SerialNumber = serial,
                Version = version,
                Handshake = handshake,
            };
        }

        socket.OnAny(context =>
        {
            RecordEvent(socket.Id, context);
            if (context.Ack is not null
                && !ControlEventNames.Contains(context.EventName)
                && context.EventName is not "connect" and not "disconnect" and not "disconnecting")
            {
                return context.Ack(context.Args);
            }

            return Task.CompletedTask;
        });

        socket.On("disconnect", _ =>
        {
            lock (_gate)
            {
                _devices.Remove(socket.Id);
            }

            return Task.CompletedTask;
        });

        RegisterControlEventHandlers(socket);

        if (string.IsNullOrWhiteSpace(serial))
        {
            return Task.CompletedTask;
        }

        _ = RegisterDeviceAsync(socket, serial, version);
        return Task.CompletedTask;
    }

    private async Task RegisterDeviceAsync(SocketIoSocket socket, string serial, string version)
    {
        try
        {
            await socket.JoinAsync(serial).ConfigureAwait(false);

            if (MajorVersion(version) == 1)
            {
                await socket.EmitAsync("approved", Array.Empty<object?>()).ConfigureAwait(false);
            }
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

    private void RegisterControlEventHandlers(SocketIoSocket socket)
    {
        socket.On("join", async context =>
        {
            var room = context.Args.Length > 0 ? context.Args[0] as string : null;
            if (!string.IsNullOrWhiteSpace(room))
            {
                await socket.JoinAsync(room).ConfigureAwait(false);
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["ok"] = true,
                        ["room"] = room,
                        ["rooms"] = socket.Rooms.OrderBy(item => item, StringComparer.Ordinal).ToArray(),
                    },
                }).ConfigureAwait(false);
            }
        });
        socket.On("leave", async context =>
        {
            var room = context.Args.Length > 0 ? context.Args[0] as string : null;
            if (!string.IsNullOrWhiteSpace(room))
            {
                await socket.LeaveAsync(room).ConfigureAwait(false);
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["ok"] = true,
                        ["room"] = room,
                        ["rooms"] = socket.Rooms.OrderBy(item => item, StringComparer.Ordinal).ToArray(),
                    },
                }).ConfigureAwait(false);
            }
        });
        socket.On("echo", async context =>
        {
            if (context.Ack is not null)
            {
                await context.Ack(context.Args).ConfigureAwait(false);
            }
        });
        socket.On("ping", async context =>
        {
            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["pong"] = true,
                        ["args"] = context.Args,
                    },
                }).ConfigureAwait(false);
            }
        });
        socket.On("fetch", async context =>
        {
            try
            {
                var (room, timeoutMs) = ParseFetchRequest(context.Args);
                IReadOnlyList<ISocketIoRemoteSocket> sockets;
                if (!string.IsNullOrWhiteSpace(room))
                {
                    sockets = await Server.In(room).Timeout(timeoutMs).FetchSocketsAsync().ConfigureAwait(false);
                }
                else
                {
                    sockets = await Server.FetchSocketsAsync(timeoutMs).ConfigureAwait(false);
                }

                if (context.Ack is not null)
                {
                    await context.Ack(new object?[]
                    {
                        new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = true,
                            ["sockets"] = sockets.Select(ScenarioJson.SerializeSocket).ToArray(),
                        },
                    }).ConfigureAwait(false);
                }
            }
            catch (TimeoutException exception)
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[]
                    {
                        new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = false,
                            ["error"] = exception.Message,
                        },
                    }).ConfigureAwait(false);
                }
            }
        });
        socket.On("broadcast", async context =>
        {
            try
            {
                var request = ParseBroadcastRequest(context.Args);
                var target = string.IsNullOrWhiteSpace(request.Room)
                    ? Server.In(socket.Id)
                    : Server.In(request.Room);
                if (!string.IsNullOrWhiteSpace(request.Except))
                {
                    target = target.Except(request.Except);
                }

                var result = await target
                    .Timeout(request.TimeoutMs)
                    .EmitWithAckAsync(request.EventName, request.Args)
                    .ConfigureAwait(false);
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[]
                    {
                        new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = true,
                            ["success"] = result.IsSuccess,
                            ["timedOut"] = result.TimedOut,
                            ["error"] = result.Error,
                            ["responses"] = result.Responses.Select(args => (object)args).ToArray(),
                        },
                    }).ConfigureAwait(false);
                }
            }
            catch (Exception exception)
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[]
                    {
                        new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = false,
                            ["error"] = exception.Message,
                        },
                    }).ConfigureAwait(false);
                }
            }
        });
        socket.On("server-side-emit", async context =>
        {
            try
            {
                var request = ParseServerSideRequest(context.Args);
                Dictionary<string, object?> response;
                if (request.Ack)
                {
                    var result = request.TimeoutMs.HasValue
                        ? await Server.ServerSideEmitWithAckAsync(request.EventName, request.Args, request.TimeoutMs.Value).ConfigureAwait(false)
                        : await Server.ServerSideEmitWithAckAsync(request.EventName, request.Args).ConfigureAwait(false);
                    response = new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["ok"] = result.IsSuccess,
                        ["error"] = result.Error,
                        ["responses"] = result.Responses,
                    };
                }
                else
                {
                    await Server.ServerSideEmitAsync(request.EventName, request.Args).ConfigureAwait(false);
                    response = new Dictionary<string, object?>(StringComparer.Ordinal) { ["ok"] = true };
                }

                if (context.Ack is not null)
                {
                    await context.Ack(new object?[] { response }).ConfigureAwait(false);
                }
            }
            catch (Exception exception)
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[]
                    {
                        new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["ok"] = false,
                            ["error"] = exception.Message,
                        },
                    }).ConfigureAwait(false);
                }
            }
        });
    }

    private static (string? Room, int TimeoutMs) ParseFetchRequest(object?[] args)
    {
        if (args.Length == 0)
        {
            return (null, 2000);
        }

        var dictionary = ScenarioJson.TryDictionary(args[0]);
        if (dictionary is not null)
        {
            return (ScenarioJson.GetString(dictionary, "room"), ScenarioJson.GetInt(dictionary, "timeoutMs") ?? 2000);
        }

        var room = args[0] as string;
        var timeout = args.Length > 1 && args[1] is not null
            ? ScenarioJson.GetInt(new Dictionary<string, object?> { ["v"] = args[1] }, "v") ?? 2000
            : 2000;
        return (room, timeout);
    }

    private static (string Room, string? Except, string EventName, object?[] Args, int TimeoutMs) ParseBroadcastRequest(object?[] args)
    {
        if (args.Length > 0 && ScenarioJson.TryDictionary(args[0]) is { } dictionary)
        {
            return (
                ScenarioJson.GetString(dictionary, "room") ?? ScenarioJson.GetString(dictionary, "to") ?? string.Empty,
                ScenarioJson.GetString(dictionary, "except"),
                ScenarioJson.GetString(dictionary, "event") ?? "event",
                dictionary.TryGetValue("args", out var nested) ? ScenarioJson.ToArgs(nested) : Array.Empty<object?>(),
                ScenarioJson.GetInt(dictionary, "timeoutMs") ?? 2000);
        }

        return (
            args.Length > 0 ? args[0] as string ?? string.Empty : string.Empty,
            args.Length > 1 ? args[1] as string : null,
            args.Length > 2 ? args[2] as string ?? "event" : "event",
            args.Length > 3 ? ScenarioJson.ToArgs(args[3]) : Array.Empty<object?>(),
            args.Length > 4 ? ScenarioJson.GetInt(new Dictionary<string, object?> { ["v"] = args[4] }, "v") ?? 2000 : 2000);
    }

    private static (string EventName, object?[] Args, bool Ack, int? TimeoutMs) ParseServerSideRequest(object?[] args)
    {
        if (args.Length > 0 && ScenarioJson.TryDictionary(args[0]) is { } dictionary)
        {
            return (
                ScenarioJson.GetString(dictionary, "event") ?? "event",
                dictionary.TryGetValue("args", out var nested) ? ScenarioJson.ToArgs(nested) : Array.Empty<object?>(),
                ScenarioJson.GetBool(dictionary, "ack") ?? false,
                ScenarioJson.GetInt(dictionary, "timeoutMs"));
        }

        return (
            args.Length > 0 ? args[0] as string ?? "event" : "event",
            args.Length > 1 ? ScenarioJson.ToArgs(args[1]) : Array.Empty<object?>(),
            args.Length > 2 && args[2] is bool flag && flag,
            args.Length > 3 && args[3] is not null
                ? ScenarioJson.GetInt(new Dictionary<string, object?> { ["v"] = args[3] }, "v")
                : null);
    }

    private void RecordEvent(string socketId, SocketIoEventContext context)
    {
        lock (_gate)
        {
            _events.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["socketId"] = socketId,
                ["event"] = context.EventName,
                ["args"] = context.Args,
                ["hasAck"] = context.Ack is not null,
            });
            if (_events.Count > 500)
            {
                _events.RemoveRange(0, _events.Count - 500);
            }
        }
    }

    private static string? ExtractSerialNumber(SocketIoHandshake handshake)
    {
        foreach (var pair in handshake.Query)
        {
            if (pair.Key.EndsWith("-sn", StringComparison.OrdinalIgnoreCase)
                || string.Equals(pair.Key, "QDSN", StringComparison.Ordinal))
            {
                return pair.Value;
            }
        }

        foreach (var pair in handshake.Headers)
        {
            if (pair.Key.EndsWith("-sn", StringComparison.OrdinalIgnoreCase))
            {
                return pair.Value;
            }
        }

        return ScenarioJson.GetAuthString(handshake, "sn");
    }

    private static string ExtractVersion(SocketIoHandshake handshake)
    {
        string? found = null;
        foreach (var pair in handshake.Query)
        {
            if (pair.Key.EndsWith("-version", StringComparison.OrdinalIgnoreCase))
            {
                found = pair.Value;
                break;
            }
        }

        if (found is null)
        {
            foreach (var pair in handshake.Headers)
            {
                if (!pair.Key.Equals("sec-websocket-version", StringComparison.OrdinalIgnoreCase)
                    && pair.Key.EndsWith("-version", StringComparison.OrdinalIgnoreCase))
                {
                    found = pair.Value;
                    break;
                }
            }
        }

        found ??= ScenarioJson.GetAuthString(handshake, "version");
        return string.IsNullOrWhiteSpace(found) ? "1.0.0" : found;
    }

    private static int MajorVersion(string version)
    {
        var dot = version.IndexOf('.');
        var major = dot >= 0 ? version[..dot] : version;
        return int.TryParse(major, System.Globalization.NumberStyles.Integer, System.Globalization.CultureInfo.InvariantCulture, out var parsed)
            ? parsed
            : 0;
    }

    private sealed class DeviceEntry
    {
        public string SocketId { get; init; } = string.Empty;
        public string? SerialNumber { get; init; }
        public string Version { get; init; } = "1.0.0";
        public SocketIoHandshake Handshake { get; init; } = new();
    }
}
