using System.Net;
using System.Text.Json;
using Microsoft.AspNetCore.Http;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.AspNetCore;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.Redis;
using Queeny.Registry.Protocol.SocketIo;
using StackExchange.Redis;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class ManagedListenerController : IAsyncDisposable
{
    private readonly SemaphoreSlim _gate = new(1, 1);
    private SocketIoServer? _server;
    private SocketIoStandaloneHost? _host;
    private string _configuredPath = "/socket.io/";
    private string _configuredHost = "127.0.0.1";
    private int _configuredPort;

    public SocketIoServer? CurrentServer => _server;

    public async Task<Dictionary<string, object?>> StartAsync(
        string? host,
        int? port,
        string? path,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host is not null && _host.IsRunning)
            {
                return GetState();
            }

            if (_host is null)
            {
                _configuredHost = string.IsNullOrWhiteSpace(host) ? "127.0.0.1" : host;
                _configuredPort = port ?? 0;
                _configuredPath = NormalizePath(path ?? "/socket.io/");
                _server = CreateServer(_configuredPath);
                _host = await SocketIoStandaloneHost.StartAsync(
                    _server,
                    new SocketIoStandaloneHostOptions
                    {
                        Host = _configuredHost,
                        Port = _configuredPort,
                        Path = _configuredPath,
                    },
                    cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await _host.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            return GetState();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<Dictionary<string, object?>> StopAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host is not null)
            {
                await _host.StopAsync(cancellationToken).ConfigureAwait(false);
            }

            return GetState();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<Dictionary<string, object?>> PauseAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host is null)
            {
                throw new InvalidOperationException("Managed listener has not been started.");
            }

            await _host.PauseAsync(cancellationToken).ConfigureAwait(false);
            return GetState();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<Dictionary<string, object?>> RestartAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host is null)
            {
                throw new InvalidOperationException("Managed listener has not been started.");
            }

            if (_host.State == SocketIoStandaloneHostState.Paused)
            {
                await _host.RestartAsync(cancellationToken).ConfigureAwait(false);
            }
            else
            {
                await _host.StartAsync(cancellationToken).ConfigureAwait(false);
            }

            return GetState();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<Dictionary<string, object?>> RebindAsync(
        string? host,
        int? port,
        string? path,
        CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_host is null || _server is null)
            {
                return await StartAsync(host, port, path, cancellationToken).ConfigureAwait(false);
            }

            var nextHost = string.IsNullOrWhiteSpace(host) ? _configuredHost : host;
            var nextPort = port ?? _configuredPort;
            var nextPath = path is null ? _configuredPath : NormalizePath(path);
            var options = new SocketIoStandaloneHostOptions
            {
                Host = nextHost,
                Port = nextPort,
                Path = nextPath,
            };
            options.Validate();
            await _host.RebindAsync(options, cancellationToken).ConfigureAwait(false);
            _configuredHost = nextHost;
            _configuredPort = nextPort;
            _configuredPath = nextPath;
            return GetState();
        }
        finally
        {
            _gate.Release();
        }
    }

    public Dictionary<string, object?> GetState()
    {
        if (_host is null)
        {
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["running"] = false,
                ["paused"] = false,
                ["url"] = null,
                ["port"] = 0,
                ["path"] = _configuredPath,
                ["lastError"] = null,
                ["state"] = "Stopped",
            };
        }

        return new Dictionary<string, object?>(StringComparer.Ordinal)
        {
            ["running"] = _host.IsRunning,
            ["paused"] = _host.IsPaused,
            ["url"] = _host.BoundAddress,
            ["port"] = _host.BoundPort,
            ["path"] = _host.Path,
            ["lastError"] = _host.LastError,
            ["state"] = _host.State.ToString(),
            ["clientsCount"] = _host.ClientsCount,
        };
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_host is not null)
            {
                try
                {
                    await _host.DisposeAsync().ConfigureAwait(false);
                }
                catch
                {
                }
            }

            if (_server is not null)
            {
                try
                {
                    await _server.CloseAsync().WaitAsync(TimeSpan.FromSeconds(3)).ConfigureAwait(false);
                }
                catch
                {
                }
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private static string NormalizePath(string path)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        if (!path.StartsWith('/') || path.Contains('?') || path.Contains('#') || path.Any(char.IsWhiteSpace))
        {
            throw new ArgumentException("Listener path must start with '/' and must not contain whitespace, query or fragment.");
        }

        return SocketIoServerOptions.NormalizePath(path, addTrailingSlash: true);
    }

    private static SocketIoServer CreateServer(string path)
    {
        var server = new SocketIoServer(new SocketIoServerOptions
        {
            Path = path,
            Transports = ["websocket", "polling"],
        });
        server.Sockets.OnConnection(socket =>
        {
            socket.On("echo", context =>
            {
                if (context.Ack is not null)
                {
                    return context.Ack(context.Args);
                }

                return Task.CompletedTask;
            });
            socket.On("ping", async context =>
            {
                if (context.Ack is not null)
                {
                    await context.Ack(new object?[] { "pong" }).ConfigureAwait(false);
                }
                else
                {
                    await socket.EmitAsync("pong", Array.Empty<object?>()).ConfigureAwait(false);
                }
            });
            return Task.CompletedTask;
        });
        return server;
    }
}

internal readonly record struct AdapterNamespaceTarget(SocketIoServer Server, SocketIoNamespace Namespace);

internal sealed class RedisAdapterController : IAsyncDisposable
{
    private readonly Func<IReadOnlyList<AdapterNamespaceTarget>> _targetsProvider;
    private readonly SemaphoreSlim _gate = new(1, 1);
    private ConnectionMultiplexer? _publishClient;
    private ConnectionMultiplexer? _subscribeClient;
    private RedisState _state = new();

    public RedisAdapterController(Func<IReadOnlyList<AdapterNamespaceTarget>> targetsProvider)
    {
        _targetsProvider = targetsProvider;
    }

    public bool Enabled
    {
        get
        {
            lock (_state)
            {
                return _state.Enabled;
            }
        }
    }

    public Dictionary<string, object?> GetState()
    {
        lock (_state)
        {
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["enabled"] = _state.Enabled,
                ["host"] = _state.Host,
                ["port"] = _state.Port,
                ["key"] = _state.Key,
                ["publishOnSpecificResponseChannel"] = _state.PublishOnSpecificResponseChannel,
                ["requestsTimeout"] = _state.RequestsTimeout,
            };
        }
    }

    public async Task<Dictionary<string, object?>> EnableAsync(
        string host,
        int port,
        string key,
        bool publishOnSpecificResponseChannel,
        int requestsTimeout,
        int connectTimeoutMs,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrWhiteSpace(host))
        {
            throw new ArgumentException("Redis host must be non-empty.");
        }

        if (port is < 1 or > 65535)
        {
            throw new ArgumentException("Redis port must be between 1 and 65535.");
        }

        if (string.IsNullOrWhiteSpace(key))
        {
            throw new ArgumentException("Redis key must be non-empty.");
        }

        if (requestsTimeout <= 0)
        {
            throw new ArgumentException("Redis requestsTimeout must be positive.");
        }

        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await DisableCoreAsync(updateState: false).ConfigureAwait(false);

            ConnectionMultiplexer? pub = null;
            ConnectionMultiplexer? sub = null;
            var previousAdapters = new Dictionary<IAdapterNamespace, IAdapter>();
            var capturedRooms = new Dictionary<IAdapterNamespace, Dictionary<string, IReadOnlySet<string>>>();
            var targets = _targetsProvider();
            try
            {
                var config = new ConfigurationOptions
                {
                    AbortOnConnectFail = true,
                    ConnectTimeout = Math.Clamp(connectTimeoutMs, 250, 10_000),
                    SyncTimeout = Math.Clamp(connectTimeoutMs, 250, 10_000),
                    ConnectRetry = 1,
                };
                config.EndPoints.Add(new DnsEndPoint(host, port));
                pub = await ConnectionMultiplexer.ConnectAsync(config).ConfigureAwait(false);
                sub = await ConnectionMultiplexer.ConnectAsync(config).ConfigureAwait(false);

                var adapterOptions = new RedisClassicAdapterOptions
                {
                    Key = key,
                    RequestsTimeout = requestsTimeout,
                    PublishOnSpecificResponseChannel = publishOnSpecificResponseChannel,
                    TimeProvider = TimeProvider.System,
                };
                var factory = RedisClassicAdapterFactory.Create(pub, sub, adapterOptions);

                foreach (var target in targets)
                {
                    if (!previousAdapters.ContainsKey(target.Namespace))
                    {
                        previousAdapters[target.Namespace] = target.Namespace.Adapter;
                    }

                    capturedRooms[target.Namespace] = target.Namespace.Sockets.Values
                        .ToDictionary(
                            socket => socket.Id,
                            socket => socket.Rooms,
                            StringComparer.Ordinal);
                }

                foreach (var server in targets.Select(target => target.Server).Distinct())
                {
                    server.SetAdapter(factory);
                }

                foreach (var target in targets)
                {
                    await target.Namespace.Adapter.InitAsync(cancellationToken).ConfigureAwait(false);
                    if (capturedRooms.TryGetValue(target.Namespace, out var rooms))
                    {
                        foreach (var pair in rooms)
                        {
                            if (pair.Value.Count > 0)
                            {
                                await target.Namespace.Adapter.AddAll(pair.Key, pair.Value.ToArray(), cancellationToken).ConfigureAwait(false);
                            }
                        }
                    }
                }

                foreach (var previous in previousAdapters.Values.Distinct())
                {
                    try
                    {
                        await previous.CloseAsync(CancellationToken.None).ConfigureAwait(false);
                    }
                    catch
                    {
                    }
                }

                _publishClient = pub;
                _subscribeClient = sub;
                pub = null;
                sub = null;
                lock (_state)
                {
                    _state = new RedisState
                    {
                        Enabled = true,
                        Host = host,
                        Port = port,
                        Key = key,
                        PublishOnSpecificResponseChannel = publishOnSpecificResponseChannel,
                        RequestsTimeout = requestsTimeout,
                    };
                }

                return GetState();
            }
            catch
            {
                await RestoreInMemoryAsync(targets).ConfigureAwait(false);
                pub?.Dispose();
                sub?.Dispose();
                throw;
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task<Dictionary<string, object?>> DisableAsync(CancellationToken cancellationToken = default)
    {
        await _gate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            await DisableCoreAsync(updateState: true).ConfigureAwait(false);
            return GetState();
        }
        finally
        {
            _gate.Release();
        }
    }

    public async ValueTask DisposeAsync()
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            await DisableCoreAsync(updateState: true).ConfigureAwait(false);
        }
        finally
        {
            _gate.Release();
        }
    }

    public async Task CloseClientsAsync()
    {
        await _gate.WaitAsync().ConfigureAwait(false);
        try
        {
            _publishClient?.Dispose();
            _subscribeClient?.Dispose();
            _publishClient = null;
            _subscribeClient = null;
            lock (_state)
            {
                _state = new RedisState
                {
                    Host = _state.Host,
                    Port = _state.Port,
                    Key = _state.Key,
                    PublishOnSpecificResponseChannel = _state.PublishOnSpecificResponseChannel,
                    RequestsTimeout = _state.RequestsTimeout,
                };
            }
        }
        finally
        {
            _gate.Release();
        }
    }

    private async Task DisableCoreAsync(bool updateState)
    {
        bool wasActive;
        lock (_state)
        {
            wasActive = _state.Enabled || _publishClient is not null || _subscribeClient is not null;
        }

        if (wasActive)
        {
            var targets = _targetsProvider();
            await RestoreInMemoryAsync(targets).ConfigureAwait(false);
        }

        _publishClient?.Dispose();
        _subscribeClient?.Dispose();
        _publishClient = null;
        _subscribeClient = null;
        if (updateState || wasActive)
        {
            lock (_state)
            {
                _state = new RedisState
                {
                    Host = _state.Host,
                    Port = _state.Port,
                    Key = _state.Key,
                    PublishOnSpecificResponseChannel = _state.PublishOnSpecificResponseChannel,
                    RequestsTimeout = _state.RequestsTimeout,
                };
            }
        }
    }

    private static async Task RestoreInMemoryAsync(IReadOnlyList<AdapterNamespaceTarget> targets)
    {
        if (targets.Count == 0)
        {
            return;
        }

        var capturedRooms = new Dictionary<IAdapterNamespace, Dictionary<string, IReadOnlySet<string>>>();
        var previousAdapters = new List<IAdapter>();
        foreach (var target in targets)
        {
            previousAdapters.Add(target.Namespace.Adapter);
            capturedRooms[target.Namespace] = target.Namespace.Sockets.Values
                .ToDictionary(
                    socket => socket.Id,
                    socket => socket.Rooms,
                    StringComparer.Ordinal);
        }

        foreach (var server in targets.Select(target => target.Server).Distinct())
        {
            try
            {
                server.SetAdapter(nsp => new InMemoryAdapter(nsp, TimeProvider.System));
            }
            catch
            {
            }
        }

        foreach (var target in targets)
        {
            try
            {
                await target.Namespace.Adapter.InitAsync(CancellationToken.None).ConfigureAwait(false);
                if (capturedRooms.TryGetValue(target.Namespace, out var rooms))
                {
                    foreach (var pair in rooms)
                    {
                        if (pair.Value.Count > 0)
                        {
                            await target.Namespace.Adapter.AddAll(pair.Key, pair.Value.ToArray(), CancellationToken.None).ConfigureAwait(false);
                        }
                    }
                }
            }
            catch
            {
            }
        }

        foreach (var previous in previousAdapters.Distinct())
        {
            try
            {
                await previous.CloseAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch
            {
            }
        }
    }
}

internal sealed class RedisState
{
    public bool Enabled { get; init; }
    public string Host { get; init; } = "127.0.0.1";
    public int Port { get; init; } = 6399;
    public string Key { get; init; } = "socket.io";
    public bool PublishOnSpecificResponseChannel { get; init; }
    public int RequestsTimeout { get; init; } = 5000;
}
