using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class GatewayApiScenario
{
    private readonly object _gate = new();
    private readonly Dictionary<string, ClientEntry> _clients = new(StringComparer.Ordinal);
    private readonly List<Dictionary<string, object?>> _subscriptions = new();

    public GatewayApiScenario(TestHostOptions? hostOptions = null)
    {
        var corsOrigin = (object)"*";
        IReadOnlyList<string> corsMethods = ["GET", "POST", "PUT", "PATCH", "DELETE"];
        IReadOnlyList<string>? corsHeaders = null;
        var corsCredentials = true;
        if (hostOptions is not null)
        {
            corsOrigin = ResolveCorsOrigin(hostOptions.CorsOrigin);
            corsMethods = hostOptions.CorsMethods ?? corsMethods;
            corsHeaders = hostOptions.CorsHeaders;
            corsCredentials = hostOptions.CorsCredentials ?? corsCredentials;
        }

        var serverOptions = new SocketIoServerOptions
        {
            Path = "/socket",
            Transports = ["websocket", "polling"],
            MaxHttpBufferSize = 100_000_000,
            Cors = new SocketIoCorsOptions
            {
                Origin = corsOrigin,
                Methods = corsMethods,
                AllowedHeaders = corsHeaders,
                Credentials = corsCredentials,
            },
        };
        Server = new SocketIoServer(serverOptions);
        Server.Sockets.Use(Middleware);
        Server.Sockets.OnConnection(HandleConnection);
    }

    public SocketIoServer Server { get; }

    private static object ResolveCorsOrigin(string? raw)
    {
        if (raw is null)
        {
            return "*";
        }

        var trimmed = raw.Trim();
        if (trimmed.Equals("false", StringComparison.OrdinalIgnoreCase))
        {
            return false;
        }

        if (trimmed == "*")
        {
            return "*";
        }

        var origins = trimmed
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        return origins.Length == 1 ? origins[0] : origins;
    }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    public async Task<Dictionary<string, object?>> GetStateAsync()
    {
        string[] rooms;
        int serverCount;
        try
        {
            rooms = Server.Sockets.Adapter.Rooms
                .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                .Select(pair => pair.Key)
                .ToArray();
            serverCount = await Server.Sockets.Adapter.ServerCountAsync().ConfigureAwait(false);
        }
        catch
        {
            rooms = Array.Empty<string>();
            serverCount = 1;
        }

        lock (_gate)
        {
            var clients = _clients.Values
                .OrderBy(client => client.SocketId, StringComparer.Ordinal)
                .Select(client => new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["socketId"] = client.SocketId,
                    ["data"] = client.Data,
                    ["rooms"] = client.Rooms.OrderBy(room => room, StringComparer.Ordinal).ToArray(),
                    ["handshake"] = ScenarioJson.SerializeHandshake(client.Handshake),
                })
                .ToArray();
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["clientsCount"] = ClientsCount,
                ["clients"] = clients,
                ["rooms"] = Server.Sockets.Adapter.Rooms
                    .OrderBy(pair => pair.Key, StringComparer.Ordinal)
                    .ToDictionary(
                        pair => pair.Key,
                        pair => (object?)pair.Value.OrderBy(id => id, StringComparer.Ordinal).ToArray(),
                        StringComparer.Ordinal),
                ["adapter"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["rooms"] = rooms,
                    ["serverCount"] = serverCount,
                },
                ["subscriptions"] = _subscriptions.TakeLast(100).ToArray(),
            };
        }
    }

    private async Task Middleware(SocketIoSocket socket, SocketIoMiddlewareNext next)
    {
        await Task.Yield();
        var token = ScenarioJson.GetAuthString(socket.Handshake, "token");
        if (string.IsNullOrWhiteSpace(token) || IsInvalidToken(token))
        {
            await next(new SocketIoMiddlewareException("用户信息验证失败")).ConfigureAwait(false);
            return;
        }

        await next().ConfigureAwait(false);
    }

    private static bool IsInvalidToken(string token)
    {
        return token.Equals("invalid", StringComparison.OrdinalIgnoreCase)
            || token.Equals("bad", StringComparison.OrdinalIgnoreCase)
            || token.Equals("deny", StringComparison.OrdinalIgnoreCase)
            || token.Equals("expired", StringComparison.OrdinalIgnoreCase)
            || token.StartsWith("invalid", StringComparison.OrdinalIgnoreCase);
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        var handshake = socket.Handshake;
        var token = ScenarioJson.GetAuthString(handshake, "token") ?? string.Empty;
        var auth = ScenarioJson.TryDictionary(handshake.Auth);
        var uid = $"{token}-uid";
        var oid = ScenarioJson.GetString(auth, "oid") ?? "company-1";
        var data = new JsonObject
        {
            ["clientType"] = string.Equals(ScenarioJson.GetString(auth, "clientType"), "console-main", StringComparison.Ordinal)
                ? "console-main"
                : "monitor-frame",
            ["uid"] = uid,
            ["account"] = ScenarioJson.GetString(auth, "account") ?? "test-account",
            ["name"] = ScenarioJson.GetString(auth, "name") ?? "Test User",
            ["oid"] = oid,
            ["connectedAt"] = DateTimeOffset.UtcNow.ToString("O"),
            ["connectionIp"] = handshake.Address,
            ["loginIp"] = ScenarioJson.GetString(auth, "loginIp") ?? string.Empty,
            ["isSystemAdmin"] = oid == "$system",
            ["connectionSessionId"] = "session-" + socket.Id,
            ["lastPresenceHeartbeatAt"] = DateTimeOffset.UtcNow.ToUnixTimeMilliseconds(),
        };
        socket.Data = data;

        lock (_gate)
        {
            _clients[socket.Id] = new ClientEntry
            {
                SocketId = socket.Id,
                Data = CloneJsonObject(data),
                Rooms = new HashSet<string>(StringComparer.Ordinal),
                Handshake = handshake,
            };
        }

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

            var roomKeys = BuildRoomKeys(type, request, uid, oid);
            foreach (var roomKey in roomKeys)
            {
                await socket.JoinAsync(roomKey).ConfigureAwait(false);
            }

            RecordSubscription(socket.Id, "subscribe", request, roomKeys);
            UpdateRooms(socket);
            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    null,
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["result"] = roomKeys.Count > 0,
                        ["data"] = new Dictionary<string, object?>(StringComparer.Ordinal)
                        {
                            ["res"] = roomKeys.Count > 0,
                            ["data"] = roomKeys,
                        },
                    },
                }).ConfigureAwait(false);
            }
        });

        socket.On("unsubscribe", async context =>
        {
            var request = context.Args.Length > 0 ? ScenarioJson.TryDictionary(context.Args[0]) : null;
            var type = ScenarioJson.GetString(request, "type") ?? string.Empty;
            var roomKeys = BuildRoomKeys(type, request, uid, oid);
            foreach (var roomKey in roomKeys)
            {
                await socket.LeaveAsync(roomKey).ConfigureAwait(false);
            }

            RecordSubscription(socket.Id, "unsubscribe", request, roomKeys);
            UpdateRooms(socket);
            if (context.Ack is not null)
            {
                await context.Ack(new object?[] { null, true }).ConfigureAwait(false);
            }
        });

        socket.On("local-emit", async context =>
        {
            var eventName = context.Args.Length > 0 ? context.Args[0] as string : null;
            if (string.IsNullOrWhiteSpace(eventName))
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[] { new Dictionary<string, object?> { ["ok"] = false, ["error"] = "event required" } }).ConfigureAwait(false);
                }

                return;
            }

            var payload = context.Args.Length > 1 ? ScenarioJson.ToArgs(context.Args[1]) : Array.Empty<object?>();
            var emitted = await Server.Local().EmitAsync(eventName, payload).ConfigureAwait(false);
            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["ok"] = true,
                        ["emitted"] = emitted,
                    },
                }).ConfigureAwait(false);
            }
        });

        socket.On("ping", async context =>
        {
            if (context.Ack is not null)
            {
                await context.Ack(new object?[] { new Dictionary<string, object?> { ["pong"] = true } }).ConfigureAwait(false);
            }
        });

        socket.On("disconnect", _ =>
        {
            lock (_gate)
            {
                _clients.Remove(socket.Id);
            }

            return Task.CompletedTask;
        });

        _ = JoinDefaultMessageRoomAsync(socket, uid);
        return Task.CompletedTask;
    }

    private async Task JoinDefaultMessageRoomAsync(SocketIoSocket socket, string uid)
    {
        try
        {
            var room = BuildRoomKeys(
                "MESSAGE",
                new Dictionary<string, object?>(StringComparer.Ordinal) { ["type"] = "MESSAGE", ["event"] = "message" },
                uid,
                "company-1");
            foreach (var key in room)
            {
                await socket.JoinAsync(key).ConfigureAwait(false);
            }

            UpdateRooms(socket);
        }
        catch
        {
        }
    }

    private static List<string> BuildRoomKeys(string type, Dictionary<string, object?>? request, string uid, string oid)
    {
        var result = new List<string>();
        if (request is not null && ScenarioJson.GetString(request, "room") is { Length: > 0 } explicitRoom)
        {
            result.Add(explicitRoom);
            return result;
        }

        switch (type.ToUpperInvariant())
        {
            case "MESSAGE":
                result.Add(string.Join("&", new[] { "MESSAGE", ScenarioJson.GetString(request, "event") ?? "message", uid }.Where(part => part.Length > 0)));
                break;
            case "TASK":
            {
                var eventName = ScenarioJson.GetString(request, "event") ?? string.Empty;
                var targetOid = ScenarioJson.GetString(request, "oid") ?? oid;
                if (eventName.Length > 0)
                {
                    result.Add(string.Join("&", new[] { "TASK", eventName, targetOid }.Where(part => part.Length > 0)));
                }

                break;
            }
            case "DATA":
            {
                var eventName = ScenarioJson.GetString(request, "event") ?? "DATA";
                if (request is not null && request.TryGetValue("sn", out var snValue) && snValue is not null)
                {
                    foreach (var sn in ScenarioJson.ToArgs(snValue))
                    {
                        if (sn is not null)
                        {
                            result.Add(string.Join("&", new[] { "DATA", eventName, Convert.ToString(sn, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty }));
                        }
                    }
                }
                else if (request is not null && ScenarioJson.GetString(request, "key") is { Length: > 0 } key)
                {
                    result.Add(string.Join("&", new[] { "DATA", eventName, key }));
                }
                else if (request is not null && ScenarioJson.GetString(request, "oid") is { Length: > 0 } dataOid)
                {
                    result.Add(string.Join("&", new[] { "DATA", eventName, dataOid }));
                }

                break;
            }
            default:
                if (request is not null)
                {
                    var parts = request.Values
                        .OfType<string>()
                        .Where(part => part.Length > 0)
                        .ToArray();
                    if (parts.Length > 0)
                    {
                        result.Add(string.Join("&", parts));
                    }
                }

                break;
        }

        return result.Distinct(StringComparer.Ordinal).ToList();
    }

    private void RecordSubscription(string socketId, string action, Dictionary<string, object?>? request, List<string> rooms)
    {
        lock (_gate)
        {
            _subscriptions.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["socketId"] = socketId,
                ["action"] = action,
                ["request"] = request,
                ["rooms"] = rooms.ToArray(),
            });
            if (_subscriptions.Count > 200)
            {
                _subscriptions.RemoveRange(0, _subscriptions.Count - 200);
            }
        }
    }

    private void UpdateRooms(SocketIoSocket socket)
    {
        lock (_gate)
        {
            if (_clients.TryGetValue(socket.Id, out var entry))
            {
                entry.Rooms = new HashSet<string>(socket.Rooms, StringComparer.Ordinal);
            }
        }
    }

    private static JsonObject CloneJsonObject(JsonObject source)
    {
        var clone = new JsonObject();
        foreach (var pair in source)
        {
            clone[pair.Key] = pair.Value?.DeepClone();
        }

        return clone;
    }

    private sealed class ClientEntry
    {
        public string SocketId { get; init; } = string.Empty;
        public JsonObject Data { get; init; } = new();
        public HashSet<string> Rooms { get; set; } = new(StringComparer.Ordinal);
        public SocketIoHandshake Handshake { get; init; } = new();
    }
}
