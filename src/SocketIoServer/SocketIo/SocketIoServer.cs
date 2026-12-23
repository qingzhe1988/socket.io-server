using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.SocketIo;

public partial class SocketIoServer : ISocketIoServer, ISocketIoClientNamespaceRegistry
{
    public const string DefaultNamespace = "/";

    private readonly object _namespacesGate = new();
    private readonly Dictionary<string, SocketIoNamespace> _namespaces = new(StringComparer.Ordinal);
    private readonly SocketIoServerOptions _options;
    private readonly SocketIoNamespace _rootNamespace;
    private readonly EngineIoServer? _engine;
    private readonly IEngineIoServer _engineBackend;
    private Func<SocketIoNamespace, IAdapter>? _adapterFactory;

    public SocketIoServer()
        : this(new SocketIoServerOptions(), (TimeProvider?)null, (IEngineIoServer?)null)
    {
    }

    public SocketIoServer(SocketIoServerOptions options)
        : this(options, (TimeProvider?)null, (IEngineIoServer?)null)
    {
    }

    public SocketIoServer(TimeProvider timeProvider)
        : this(new SocketIoServerOptions(), timeProvider, (IEngineIoServer?)null)
    {
    }

    public SocketIoServer(SocketIoServerOptions options, TimeProvider timeProvider)
        : this(options, timeProvider, (IEngineIoServer?)null)
    {
    }

    public SocketIoServer(SocketIoServerOptions options, EngineIoServer engine)
        : this(options, (TimeProvider?)null, (IEngineIoServer)(engine ?? throw new ArgumentNullException(nameof(engine))))
    {
    }

    public SocketIoServer(SocketIoServerOptions options, TimeProvider timeProvider, EngineIoServer engine)
        : this(options, timeProvider, (IEngineIoServer)(engine ?? throw new ArgumentNullException(nameof(engine))))
    {
    }

    internal SocketIoServer(SocketIoServerOptions options, IEngineIoServer engine)
        : this(options, (TimeProvider?)null, engine ?? throw new ArgumentNullException(nameof(engine)))
    {
    }

    private SocketIoServer(SocketIoServerOptions options, TimeProvider? timeProvider, IEngineIoServer? engine)
    {
        _options = PrepareOptions(options, timeProvider);
        _adapterFactory = _options.AdapterFactory;
        _rootNamespace = new SocketIoNamespace(DefaultNamespace, _options, _adapterFactory);
        _namespaces[DefaultNamespace] = _rootNamespace;

        if (engine is EngineIoServer concreteEngine)
        {
            _engine = concreteEngine;
            _engineBackend = concreteEngine;
        }
        else if (engine is not null)
        {
            _engineBackend = engine;
        }
        else
        {
            _engine = new EngineIoServer(_options);
            _engineBackend = _engine;
        }

        if (_engine is not null)
        {
            WireEngine(_engine);
        }
    }

    public SocketIoServerOptions Options => _options;

    public string Path => _options.NormalizedPath;

    public SocketIoNamespace Sockets => _rootNamespace;

    public EngineIoServer Engine =>
        _engine ?? throw new InvalidOperationException(
            "This SocketIoServer was constructed with a custom IEngineIoServer; access ISocketIoServer.Engine instead.");

    IEngineIoServer ISocketIoServer.Engine => _engineBackend;

    public TimeProvider TimeProvider => _options.TimeProvider;

    public ISocketIoDiagnostics Diagnostics => _options.Diagnostics;

    public SocketIoNamespace Of(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        var normalized = SocketIoClientNamespaceRegistry.NormalizeNamespace(name);
        if (!SocketIoParser.IsValidNamespace(normalized))
        {
            throw new ArgumentException($"Invalid namespace '{name}'.", nameof(name));
        }

        lock (_namespacesGate)
        {
            if (_namespaces.TryGetValue(normalized, out var existing))
            {
                return existing;
            }

            var created = new SocketIoNamespace(normalized, _options, _adapterFactory);
            _namespaces[normalized] = created;
            return created;
        }
    }

    public void Use(SocketIoMiddleware middleware) => Sockets.Use(middleware);

    public void OnConnection(SocketIoConnectionEventHandler handler) => Sockets.OnConnection(handler);

    public void SetAdapter(Func<SocketIoNamespace, IAdapter> adapterFactory)
    {
        ArgumentNullException.ThrowIfNull(adapterFactory);

        SocketIoNamespace[] namespaces;
        lock (_namespacesGate)
        {
            if (_closing || _closed)
            {
                throw new InvalidOperationException("SocketIoServer is closed.");
            }

            namespaces = _namespaces.Values.Distinct().ToArray();
        }

        var created = new IAdapter[namespaces.Length];
        var createdCount = 0;
        var installed = new HashSet<IAdapter>(ReferenceEqualityComparer.Instance);
        try
        {
            for (; createdCount < namespaces.Length; createdCount++)
            {
                created[createdCount] = adapterFactory(namespaces[createdCount])
                    ?? throw new InvalidOperationException("AdapterFactory returned null.");
            }

            List<IAdapter> replaced;
            lock (_lifecycleGate)
            {
                if (_closing || _closed)
                {
                    throw new InvalidOperationException("SocketIoServer is closed.");
                }

                lock (_namespacesGate)
                {
                    _adapterFactory = adapterFactory;
                }

                var installedSet = new HashSet<IAdapter>(created, ReferenceEqualityComparer.Instance);
                replaced = new List<IAdapter>(namespaces.Length);
                for (var index = 0; index < namespaces.Length; index++)
                {
                    replaced.Add(namespaces[index].ReplaceAdapter(created[index]));
                    installed.Add(created[index]);
                }

                replaced.RemoveAll(installedSet.Contains);
            }

            CloseAdaptersBestEffort(replaced);
        }
        catch
        {
            CloseAdaptersBestEffort(created.Take(createdCount).Where(adapter => !installed.Contains(adapter)));
            throw;
        }
    }

    private static void CloseAdaptersBestEffort(IEnumerable<IAdapter> adapters)
    {
        var seen = new HashSet<IAdapter>(ReferenceEqualityComparer.Instance);
        foreach (var adapter in adapters)
        {
            if (!seen.Add(adapter))
            {
                continue;
            }

            try
            {
                var closeTask = adapter.CloseAsync(CancellationToken.None);
                if (closeTask is null)
                {
                    continue;
                }

                if (closeTask.IsCompleted)
                {
                    if (closeTask.IsFaulted)
                    {
                        _ = closeTask.Exception;
                    }

                    continue;
                }

                _ = closeTask.ContinueWith(
                    static task => _ = task.Exception,
                    CancellationToken.None,
                    TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                    TaskScheduler.Default);
            }
            catch (Exception)
            {
            }
        }
    }

    public bool TryGetNamespace(string @namespace, out ISocketIoClientNamespaceHandler? handler)
    {
        if (string.IsNullOrWhiteSpace(@namespace))
        {
            handler = null;
            return false;
        }

        var normalized = SocketIoClientNamespaceRegistry.NormalizeNamespace(@namespace);
        lock (_namespacesGate)
        {
            if (_namespaces.TryGetValue(normalized, out var found))
            {
                handler = found;
                return true;
            }
        }

        handler = null;
        return false;
    }

    private static SocketIoServerOptions PrepareOptions(
        SocketIoServerOptions options,
        TimeProvider? timeProvider)
    {
        ArgumentNullException.ThrowIfNull(options);
        options = options.Validate();
        if (timeProvider is null || ReferenceEquals(options.TimeProvider, timeProvider))
        {
            return options;
        }

        return new SocketIoServerOptions
        {
            Path = options.Path,
            AddTrailingSlash = options.AddTrailingSlash,
            Transports = options.Transports,
            AllowUpgrades = options.AllowUpgrades,
            MaxHttpBufferSize = options.MaxHttpBufferSize,
            PingInterval = options.PingInterval,
            PingTimeout = options.PingTimeout,
            UpgradeTimeout = options.UpgradeTimeout,
            ConnectTimeout = options.ConnectTimeout,
            HttpCompression = options.HttpCompression,
            PerMessageDeflate = options.PerMessageDeflate,
            AllowRequest = options.AllowRequest,
            AllowRequestAsync = options.AllowRequestAsync,
            InitialPacket = options.InitialPacket,
            ConnectionStateRecovery = options.ConnectionStateRecovery,
            Cookie = options.Cookie,
            ServeClient = options.ServeClient,
            Cors = options.Cors,
            AdapterFactory = options.AdapterFactory,
            HttpRequestBodyTimeout = options.HttpRequestBodyTimeout,
            MaxBufferedChunks = options.MaxBufferedChunks,
            TimeProvider = timeProvider,
            Diagnostics = options.Diagnostics,
        }.Validate();
    }
}
