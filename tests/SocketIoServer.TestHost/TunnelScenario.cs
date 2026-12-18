using System.Security.Cryptography;
using System.Text;
using System.Text.Json.Nodes;
using System.Text.RegularExpressions;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class TunnelScenario
{
    private const string Domain = "tunnel.test";

    private static readonly Regex SubdomainPattern = new(
        "^(?:[a-z0-9][a-z0-9\\-]{4,63}[a-z0-9]|[a-z0-9]{4,63})$",
        RegexOptions.CultureInvariant,
        TimeSpan.FromSeconds(1));

    private readonly object _gate = new();
    private readonly Dictionary<string, TunnelEntry> _tunnels = new(StringComparer.Ordinal);
    private readonly Dictionary<string, Dictionary<string, StreamEntry>> _streamsBySocket = new(StringComparer.Ordinal);

    public TunnelScenario()
    {
        var options = new SocketIoServerOptions
        {
            Path = "/socket-tunnel",
            Transports = ["websocket", "polling"],
            MaxHttpBufferSize = 1_000_000,
        };
        Server = new SocketIoServer(options);
        Server.Sockets.OnConnection(HandleConnection);
    }

    public SocketIoServer Server { get; }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    public async Task<Dictionary<string, object?>> GetStateAsync()
    {
        TunnelEntry[] entries;
        lock (_gate)
        {
            entries = _tunnels.Values.ToArray();
        }

        var tunnels = new List<Dictionary<string, object?>>(entries.Length);
        foreach (var entry in entries)
        {
            var rooms = new List<string> { entry.Subdomain };
            if (Server.Sockets.Sockets.TryGetValue(entry.SocketId, out var localSocket))
            {
                rooms = localSocket.Rooms.OrderBy(room => room, StringComparer.Ordinal).ToList();
            }

            object[] sockets;
            try
            {
                var fetched = await Server.In(entry.Subdomain).FetchSocketsAsync().ConfigureAwait(false);
                sockets = fetched.Select(socket => (object)ScenarioJson.SerializeSocket(socket)).ToArray();
            }
            catch
            {
                sockets = Array.Empty<object>();
            }

            lock (_gate)
            {
                _streamsBySocket.TryGetValue(entry.SocketId, out var streams);
                tunnels.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["socketId"] = entry.SocketId,
                    ["subdomain"] = entry.Subdomain,
                    ["rooms"] = rooms,
                    ["data"] = entry.Data,
                    ["handshake"] = ScenarioJson.SerializeHandshake(entry.Handshake),
                    ["sockets"] = sockets,
                    ["streams"] = (streams?.Values ?? Enumerable.Empty<StreamEntry>())
                        .OrderBy(stream => stream.Id, StringComparer.Ordinal)
                        .Select(SerializeStream)
                        .ToArray(),
                });
            }
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["clientsCount"] = ClientsCount,
            ["tunnels"] = tunnels.ToArray(),
        };
    }

    public async Task<Dictionary<string, object?>> OpenServerStreamAsync(
        string? socketId,
        string? subdomain,
        string streamId,
        string eventName)
    {
        var (socket, entry) = FindSocket(socketId, subdomain);
        if (socket is null || entry is null)
        {
            throw new InvalidOperationException("Tunnel socket not found.");
        }

        StreamEntry stream;
        lock (_gate)
        {
            stream = GetOrCreateStreamLocked(entry.SocketId, streamId, eventName);
        }

        await socket.EmitAsync(
            "$stream",
            new object?[]
            {
                eventName,
                new Dictionary<string, object?>(StringComparer.Ordinal) { ["$stream"] = streamId },
            }).ConfigureAwait(false);

        return SerializeStream(stream);
    }

    public async Task<Dictionary<string, object?>> WriteServerStreamAsync(
        string? socketId,
        string? subdomain,
        string streamId,
        string? data,
        string? dataBase64,
        string? encoding,
        int timeoutMs)
    {
        var (socket, entry) = FindSocket(socketId, subdomain);
        if (socket is null || entry is null)
        {
            throw new InvalidOperationException("Tunnel socket not found.");
        }

        object chunk;
        string? effectiveEncoding = encoding;
        if (dataBase64 is not null)
        {
            chunk = Convert.FromBase64String(dataBase64);
            effectiveEncoding ??= "base64";
        }
        else if (!string.IsNullOrEmpty(encoding) && encoding.Equals("base64", StringComparison.OrdinalIgnoreCase))
        {
            chunk = Encoding.UTF8.GetString(Convert.FromBase64String(data ?? string.Empty));
        }
        else
        {
            chunk = Encoding.UTF8.GetBytes(data ?? string.Empty);
            effectiveEncoding ??= "buffer";
        }

        var result = await socket.EmitWithAckAsync(
            "$stream-write",
            new object?[] { streamId, chunk, effectiveEncoding },
            timeoutMs).ConfigureAwait(false);

        lock (_gate)
        {
            if (_streamsBySocket.TryGetValue(entry.SocketId, out var streams)
                && streams.TryGetValue(streamId, out var stream))
            {
                stream.ServerWrites++;
                if (result.IsSuccess)
                {
                    stream.ServerAcksReceived++;
                }
                else
                {
                    stream.Errors.Add(result.Error ?? (result.TimedOut ? "ack timeout" : "ack failed"));
                }
            }
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["success"] = result.IsSuccess,
            ["timedOut"] = result.TimedOut,
            ["error"] = result.Error,
            ["args"] = result.Args,
        };
    }

    public async Task<Dictionary<string, object?>> EndServerStreamAsync(
        string? socketId,
        string? subdomain,
        string streamId)
    {
        var (socket, entry) = FindSocket(socketId, subdomain);
        if (socket is null || entry is null)
        {
            throw new InvalidOperationException("Tunnel socket not found.");
        }

        await socket.EmitAsync("$stream-end", new object?[] { streamId }).ConfigureAwait(false);
        lock (_gate)
        {
            if (_streamsBySocket.TryGetValue(entry.SocketId, out var streams)
                && streams.TryGetValue(streamId, out var stream))
            {
                stream.Ended = true;
            }
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal) { ["ok"] = true };
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        var handshake = socket.Handshake;
        var auth = ScenarioJson.TryDictionary(handshake.Auth);
        var id = ScenarioJson.GetString(auth, "id")
            ?? ScenarioJson.ReadHeader(handshake, "x-tunnel-id")
            ?? socket.Id;
        var preferred = ScenarioJson.GetString(auth, "subdomain")
            ?? ScenarioJson.ReadQuery(handshake, "subdomain")
            ?? ScenarioJson.ReadHeader(handshake, "x-tunnel-subdomain");
        var authToken = ScenarioJson.GetString(auth, "authToken");
        var hostname = ScenarioJson.GetString(auth, "hostname") ?? "127.0.0.1";
        var port = ScenarioJson.GetInt(auth, "port") ?? 0;
        var protocol = ScenarioJson.GetString(auth, "protocol") ?? "http:";

        RegisterStreamHandlers(socket);
        socket.On("disconnect", _ =>
        {
            lock (_gate)
            {
                _tunnels.Remove(socket.Id);
                _streamsBySocket.Remove(socket.Id);
            }

            return Task.CompletedTask;
        });

        _ = EstablishTunnelAsync(socket, id, preferred, authToken, hostname, port, protocol);
        return Task.CompletedTask;
    }

    private async Task EstablishTunnelAsync(
        SocketIoSocket socket,
        string id,
        string? preferredRaw,
        string? authToken,
        string hostname,
        int port,
        string protocol)
    {
        try
        {
            var denied = ScenarioJson.GetAuthBool(socket.Handshake, "deny")
                || string.Equals(authToken, "deny", StringComparison.OrdinalIgnoreCase)
                || ScenarioJson.ReadHeader(socket.Handshake, "x-tunnel-deny") is "1" or "true";
            if (denied)
            {
                await RejectAsync(socket, "Tunnel access denied").ConfigureAwait(false);
                return;
            }

            var hadPreferred = !string.IsNullOrWhiteSpace(preferredRaw);
            var normalizedPreferred = NormalizeSubdomain(preferredRaw);
            string subdomain;
            if (hadPreferred)
            {
                if (!SubdomainPattern.IsMatch(normalizedPreferred))
                {
                    await RejectAsync(socket, "Preferred subdomain unavailable").ConfigureAwait(false);
                    return;
                }

                var existing = await Server.In(normalizedPreferred).FetchSocketsAsync().ConfigureAwait(false);
                if (existing.Count > 0)
                {
                    await RejectAsync(socket, "Preferred subdomain unavailable").ConfigureAwait(false);
                    return;
                }

                subdomain = normalizedPreferred;
            }
            else
            {
                subdomain = await GenerateAvailableSubdomainAsync().ConfigureAwait(false);
            }

            if (ScenarioJson.GetAuthBool(socket.Handshake, "reject"))
            {
                await RejectAsync(socket, "Tunnel connection rejected").ConfigureAwait(false);
                return;
            }

            var data = new JsonObject
            {
                ["subdomain"] = subdomain,
                ["connectedServerIP"] = "127.0.0.1",
                ["connectedServerPort"] = port,
                ["hostname"] = hostname,
                ["clientId"] = id,
                ["protocol"] = protocol,
            };
            socket.Data = data;

            await socket.JoinAsync(subdomain).ConfigureAwait(false);

            lock (_gate)
            {
                _tunnels[socket.Id] = new TunnelEntry
                {
                    SocketId = socket.Id,
                    Subdomain = subdomain,
                    Data = CloneJsonObject(data),
                    Handshake = socket.Handshake,
                };
                _streamsBySocket[socket.Id] = new Dictionary<string, StreamEntry>(StringComparer.Ordinal);
            }

            await socket.EmitAsync(
                "open",
                new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["clientDomain"] = $"{subdomain}.{Domain}",
                        ["subdomain"] = subdomain,
                    },
                }).ConfigureAwait(false);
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

    private static async Task RejectAsync(SocketIoSocket socket, string message)
    {
        await socket.EmitAsync("tunnel_error", new object?[] { message }).ConfigureAwait(false);
        await socket.DisconnectAsync(close: true).ConfigureAwait(false);
    }

    private async Task<string> GenerateAvailableSubdomainAsync()
    {
        for (var attempt = 0; attempt < 8; attempt++)
        {
            var random = RandomNumberGenerator.GetBytes(6);
            var candidate = "t" + Convert.ToHexString(random).ToLowerInvariant();
            var existing = await Server.In(candidate).FetchSocketsAsync().ConfigureAwait(false);
            if (existing.Count == 0)
            {
                return candidate;
            }
        }

        throw new InvalidOperationException("Unable to allocate a tunnel subdomain.");
    }

    private static string NormalizeSubdomain(string? value)
    {
        if (string.IsNullOrWhiteSpace(value))
        {
            return string.Empty;
        }

        return Regex.Replace(value, "\\s+", string.Empty).ToLowerInvariant();
    }

    private void RegisterStreamHandlers(SocketIoSocket socket)
    {
        socket.On("$stream", async context =>
        {
            var eventName = context.Args.Length > 0 ? context.Args[0] as string : null;
            var payload = context.Args.Length > 1 ? ScenarioJson.TryDictionary(context.Args[1]) : null;
            var streamId = ScenarioJson.GetString(payload, "$stream");
            if (!string.IsNullOrWhiteSpace(streamId))
            {
                lock (_gate)
                {
                    GetOrCreateStreamLocked(socket.Id, streamId, eventName ?? string.Empty);
                }
            }

            if (context.Ack is not null)
            {
                await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
            }
        });

        socket.On("$stream-write", async context =>
        {
            var streamId = context.Args.Length > 0 ? context.Args[0] as string : null;
            var chunkValue = context.Args.Length > 1 ? context.Args[1] : null;
            var encoding = context.Args.Length > 2 ? context.Args[2] as string : null;

            StreamEntry? stream = null;
            if (!string.IsNullOrWhiteSpace(streamId))
            {
                lock (_gate)
                {
                    if (_streamsBySocket.TryGetValue(socket.Id, out var streams))
                    {
                        streams.TryGetValue(streamId, out stream);
                    }
                }
            }

            if (string.IsNullOrWhiteSpace(streamId) || stream is null)
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[] { $"invalid stream id: {streamId ?? string.Empty}" }).ConfigureAwait(false);
                }

                return;
            }

            byte[]? bytes;
            try
            {
                bytes = DecodeChunk(chunkValue, encoding);
            }
            catch (Exception exception)
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[] { exception.Message }).ConfigureAwait(false);
                }

                return;
            }

            if (context.Ack is not null)
            {
                await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
            }

            lock (_gate)
            {
                stream.WritesReceived++;
                if (bytes is not null)
                {
                    stream.Chunks.Add(bytes);
                    stream.Bytes += bytes.Length;
                }
            }

            _ = EchoStreamWriteAsync(socket, streamId!, chunkValue, encoding);
        });

        socket.On("$stream-read", async context =>
        {
            var streamId = context.Args.Length > 0 ? context.Args[0] as string : null;
            var size = context.Args.Length > 1 ? ScenarioJson.GetInt(new Dictionary<string, object?> { ["v"] = context.Args[1] }, "v") ?? 0 : 0;
            if (!string.IsNullOrWhiteSpace(streamId))
            {
                lock (_gate)
                {
                    if (_streamsBySocket.TryGetValue(socket.Id, out var streams)
                        && streams.TryGetValue(streamId, out var stream))
                    {
                        stream.ReadRequests++;
                        stream.LastReadSize = size;
                    }
                }
            }

            if (context.Ack is not null)
            {
                await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
            }
        });

        socket.On("$stream-end", async context =>
        {
            var streamId = context.Args.Length > 0 ? context.Args[0] as string : null;
            StreamEntry? stream = null;
            if (!string.IsNullOrWhiteSpace(streamId))
            {
                lock (_gate)
                {
                    if (_streamsBySocket.TryGetValue(socket.Id, out var streams))
                    {
                        streams.TryGetValue(streamId, out stream);
                    }
                }
            }

            if (stream is not null)
            {
                stream.Ended = true;
            }

            if (context.Ack is not null)
            {
                await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
            }

            if (!string.IsNullOrWhiteSpace(streamId))
            {
                try
                {
                    await socket.EmitAsync("$stream-end", new object?[] { streamId }).ConfigureAwait(false);
                }
                catch
                {
                }
            }
        });

        socket.On("$stream-error", async context =>
        {
            var streamId = context.Args.Length > 0 ? context.Args[0] as string : null;
            var message = context.Args.Length > 1 ? context.Args[1] as string : null;
            if (!string.IsNullOrWhiteSpace(streamId))
            {
                lock (_gate)
                {
                    if (_streamsBySocket.TryGetValue(socket.Id, out var streams)
                        && streams.TryGetValue(streamId, out var stream))
                    {
                        stream.Errors.Add(message ?? "stream error");
                    }
                }
            }

            if (context.Ack is not null)
            {
                await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
            }
        });
    }

    private async Task EchoStreamWriteAsync(
        SocketIoSocket socket,
        string streamId,
        object? chunkValue,
        string? encoding)
    {
        try
        {
            var result = await socket.EmitWithAckAsync(
                "$stream-write",
                new object?[] { streamId, chunkValue, encoding },
                timeoutMs: 3000).ConfigureAwait(false);

            lock (_gate)
            {
                if (_streamsBySocket.TryGetValue(socket.Id, out var streams)
                    && streams.TryGetValue(streamId, out var stream))
                {
                    stream.ServerWrites++;
                    if (result.IsSuccess)
                    {
                        stream.ServerAcksReceived++;
                    }
                    else
                    {
                        stream.Errors.Add(result.Error ?? (result.TimedOut ? "ack timeout" : "ack failed"));
                    }
                }
            }
        }
        catch (Exception)
        {
            // The connection may have closed while waiting for the echo acknowledgement.
        }
    }

    private static byte[]? DecodeChunk(object? chunkValue, string? encoding)
    {
        switch (chunkValue)
        {
            case null:
                return Array.Empty<byte>();
            case byte[] binary:
                return (byte[])binary.Clone();
            case string text:
                if (string.Equals(encoding, "base64", StringComparison.OrdinalIgnoreCase))
                {
                    return Convert.FromBase64String(text);
                }

                return Encoding.UTF8.GetBytes(text);
            case JsonObject jsonObject:
                return DecodeChunk(ProtocolValue.FromJsonNode(jsonObject), encoding);
            case Dictionary<string, object?> dictionary:
                if (dictionary.TryGetValue("data", out var dataValue) && dataValue is object?[] dataItems)
                {
                    var bytes = new byte[dataItems.Length];
                    for (var index = 0; index < dataItems.Length; index++)
                    {
                        bytes[index] = Convert.ToByte(dataItems[index], System.Globalization.CultureInfo.InvariantCulture);
                    }

                    return bytes;
                }

                return Array.Empty<byte>();
            default:
                return Encoding.UTF8.GetBytes(Convert.ToString(chunkValue, System.Globalization.CultureInfo.InvariantCulture) ?? string.Empty);
        }
    }

    private (SocketIoSocket? Socket, TunnelEntry? Entry) FindSocket(string? socketId, string? subdomain)
    {
        TunnelEntry? entry;
        lock (_gate)
        {
            entry = !string.IsNullOrWhiteSpace(socketId)
                ? _tunnels.Values.FirstOrDefault(item => item.SocketId == socketId)
                : null;
            if (entry is null && !string.IsNullOrWhiteSpace(subdomain))
            {
                entry = _tunnels.Values.FirstOrDefault(item => item.Subdomain == subdomain);
            }
            else if (entry is null && string.IsNullOrWhiteSpace(socketId) && string.IsNullOrWhiteSpace(subdomain))
            {
                entry = _tunnels.Values.FirstOrDefault();
            }
        }

        if (entry is null)
        {
            return (null, null);
        }

        Server.Sockets.Sockets.TryGetValue(entry.SocketId, out var socket);
        return (socket, entry);
    }

    private StreamEntry GetOrCreateStreamLocked(string socketId, string streamId, string eventName)
    {
        var streams = _streamsBySocket.TryGetValue(socketId, out var existing)
            ? existing
            : _streamsBySocket[socketId] = new Dictionary<string, StreamEntry>(StringComparer.Ordinal);
        if (!streams.TryGetValue(streamId, out var stream))
        {
            stream = new StreamEntry { Id = streamId, EventName = eventName };
            streams[streamId] = stream;
        }
        else if (!string.IsNullOrEmpty(eventName) && string.IsNullOrEmpty(stream.EventName))
        {
            stream.EventName = eventName;
        }

        return stream;
    }

    private static Dictionary<string, object?> SerializeStream(StreamEntry stream)
    {
        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["id"] = stream.Id,
            ["eventName"] = stream.EventName,
            ["writesReceived"] = stream.WritesReceived,
            ["bytes"] = stream.Bytes,
            ["serverWrites"] = stream.ServerWrites,
            ["serverAcksReceived"] = stream.ServerAcksReceived,
            ["readRequests"] = stream.ReadRequests,
            ["lastReadSize"] = stream.LastReadSize,
            ["ended"] = stream.Ended,
            ["errors"] = stream.Errors.ToArray(),
        };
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

    private sealed class TunnelEntry
    {
        public string SocketId { get; init; } = string.Empty;
        public string Subdomain { get; init; } = string.Empty;
        public JsonObject Data { get; init; } = new();
        public SocketIoHandshake Handshake { get; init; } = new();
    }

    private sealed class StreamEntry
    {
        public string Id { get; init; } = string.Empty;
        public string EventName { get; set; } = string.Empty;
        public int WritesReceived { get; set; }
        public long Bytes { get; set; }
        public int ServerWrites { get; set; }
        public int ServerAcksReceived { get; set; }
        public int ReadRequests { get; set; }
        public int LastReadSize { get; set; }
        public bool Ended { get; set; }
        public List<byte[]> Chunks { get; } = new();
        public List<string> Errors { get; } = new();
    }
}
