using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.Options;

/// <summary>
/// Configuration for a Socket.IO server with Node Socket.IO 4.8 / Engine.IO 6.6 defaults
/// for the options used by this implementation.
/// </summary>
/// <remarks>
/// Intentional deviations from Node defaults:
/// <list type="bullet">
/// <item><see cref="ServeClient"/> defaults to <see langword="false"/> (Node defaults to true).</item>
/// <item><see cref="Cookie"/> and <see cref="ServeClient"/> reject <see langword="true"/> because
/// cookie and static client asset behavior are not implemented.</item>
/// <item><see cref="HttpCompression"/> compresses polling responses with gzip or deflate when the
/// client advertises support; <see cref="PerMessageDeflate"/> enables ASP.NET Core WebSocket
/// permessage-deflate negotiation when the client offers the extension.</item>
/// <item><see cref="MaxHttpBufferSize"/> uses <see langword="null"/> to represent Node
/// <c>Infinity</c> (unbounded).</item>
/// </list>
/// </remarks>
public sealed class SocketIoServerOptions
{
    private static readonly IReadOnlyList<string> DefaultTransportsList =
        Array.AsReadOnly(new[] { "polling", "websocket" });

    private static readonly IReadOnlySet<string> AllowedTransports =
        new HashSet<string>(StringComparer.Ordinal) { "polling", "websocket" };

    private string _path = "/socket.io/";
    private IReadOnlyList<string> _transports = DefaultTransportsList;
    private long? _maxHttpBufferSize = 1_000_000;

    /// <summary>
    /// Path handled by the server. Defaults to <c>/socket.io/</c>.
    /// Must start with <c>/</c> and must not contain a query string, fragment or control characters.
    /// </summary>
    public string Path
    {
        get => _path;
        init => _path = ValidatePath(value);
    }

    /// <summary>
    /// Whether the normalized path always ends with <c>/</c>. Defaults to <see langword="true"/>.
    /// </summary>
    public bool AddTrailingSlash { get; init; } = true;

    /// <summary>
    /// Enabled Engine.IO transports in preference order.
    /// Defaults to <c>["polling", "websocket"]</c>; only <c>"polling"</c> and <c>"websocket"</c> are allowed.
    /// </summary>
    public IReadOnlyList<string> Transports
    {
        get => _transports;
        init => _transports = ValidateTransports(value);
    }

    /// <summary>Whether HTTP polling connections may upgrade to WebSocket. Defaults to <see langword="true"/>.</summary>
    public bool AllowUpgrades { get; init; } = true;

    /// <summary>
    /// Maximum Engine.IO payload size in bytes. Defaults to <c>1,000,000</c>.
    /// A <see langword="null"/> value represents Node <c>Infinity</c> (unbounded); any non-null value
    /// must be strictly positive.
    /// </summary>
    public long? MaxHttpBufferSize
    {
        get => _maxHttpBufferSize;
        init => _maxHttpBufferSize = ValidateMaxHttpBufferSize(value);
    }

    /// <summary>Server ping interval in milliseconds. Defaults to <c>25000</c>; must be positive.</summary>
    public int PingInterval
    {
        get;
        init => field = ValidatePositive(value, nameof(PingInterval));
    } = 25_000;

    /// <summary>Server ping timeout in milliseconds. Defaults to <c>20000</c>; must be positive.</summary>
    public int PingTimeout
    {
        get;
        init => field = ValidatePositive(value, nameof(PingTimeout));
    } = 20_000;

    /// <summary>Polling-to-WebSocket upgrade timeout in milliseconds. Defaults to <c>10000</c>; must be positive.</summary>
    public int UpgradeTimeout
    {
        get;
        init => field = ValidatePositive(value, nameof(UpgradeTimeout));
    } = 10_000;

    /// <summary>
    /// Socket.IO namespace connect timeout in milliseconds. Defaults to <c>45000</c>; must be positive.
    /// </summary>
    public int ConnectTimeout
    {
        get;
        init => field = ValidatePositive(value, nameof(ConnectTimeout));
    } = 45_000;

    /// <summary>
    /// Whether HTTP polling responses of at least 1024 bytes are compressed with gzip or deflate
    /// when the request advertises a supported <c>Accept-Encoding</c>. Defaults to <see langword="true"/>.
    /// </summary>
    public bool HttpCompression { get; init; } = true;

    /// <summary>
    /// Whether WebSocket permessage-deflate negotiation is enabled when the host supports it.
    /// Defaults to <see langword="false"/>.
    /// </summary>
    public bool PerMessageDeflate { get; init; }

    /// <summary>
    /// Optional handshake authorization hook matching Node <c>allowRequest</c>: return
    /// <see langword="null"/> to allow the connection or
    /// <see cref="EngineIo.EngineIoHandshakeError.Forbidden(string?)"/> to reject it with a
    /// custom 403 response. Called only for new handshakes, never for resumed sessions.
    /// </summary>
    public Func<EngineIoHttpRequest, EngineIoHandshakeError?>? AllowRequest { get; init; }

    /// <summary>
    /// Optional asynchronous handshake authorization hook matching Node <c>allowRequest</c>.
    /// Runs after synchronous validation and <see cref="AllowRequest"/>, before Engine.IO middleware,
    /// and only for new handshakes. Return <see langword="null"/> to allow or
    /// <see cref="EngineIoHandshakeError.Forbidden(string?)"/> to reject.
    /// </summary>
    public Func<EngineIoHttpRequest, CancellationToken, ValueTask<EngineIoHandshakeError?>>? AllowRequestAsync { get; init; }

    /// <summary>
    /// Optional Engine.IO message payload sent immediately after the open handshake packet,
    /// matching Node Engine.IO <c>initialPacket</c>. Defaults to <see langword="null"/>.
    /// </summary>
    public string? InitialPacket { get; init; }

    /// <summary>
    /// Enables Node-compatible connection state recovery when non-null; when no custom
    /// <see cref="AdapterFactory"/> is configured the default adapter becomes
    /// <see cref="Adapters.SessionAwareAdapter"/>.
    /// </summary>
    public ConnectionStateRecoveryOptions? ConnectionStateRecovery { get; init; }

    /// <summary>
    /// Cookie support is not implemented. Only <see langword="false"/> (the default) is accepted;
    /// setting <see langword="true"/> throws <see cref="ArgumentException"/>.
    /// </summary>
    public bool Cookie
    {
        get;
        init
        {
            if (value)
            {
                throw new ArgumentException(
                    "Cookie=true is not supported: cookie behavior is not implemented. Use Cookie=false.",
                    nameof(Cookie));
            }

            field = value;
        }
    }

    /// <summary>
    /// Static client asset serving is not implemented. Only <see langword="false"/> is accepted;
    /// setting <see langword="true"/> throws <see cref="ArgumentException"/>.
    /// This default is an intentional deviation from Node's default of <c>true</c>.
    /// </summary>
    public bool ServeClient
    {
        get;
        init
        {
            if (value)
            {
                throw new ArgumentException(
                    "ServeClient=true is not supported: static client asset serving is not implemented. Use ServeClient=false.",
                    nameof(ServeClient));
            }

            field = value;
        }
    }

    /// <summary>
    /// CORS configuration. Defaults to <see langword="null"/> (CORS disabled).
    /// </summary>
    public SocketIoCorsOptions? Cors
    {
        get;
        init => field = value?.Validate();
    }

    /// <summary>
    /// Factory used to create an adapter per namespace. When <see langword="null"/>, the default
    /// in-memory adapter is used.
    /// </summary>
    public Func<SocketIoNamespace, IAdapter>? AdapterFactory { get; init; }

    /// <summary>
    /// Maximum time in milliseconds to receive an HTTP request body. Defaults to <c>30000</c>; must be positive.
    /// </summary>
    public int HttpRequestBodyTimeout
    {
        get;
        init => field = ValidatePositive(value, nameof(HttpRequestBodyTimeout));
    } = 30_000;

    /// <summary>
    /// Maximum number of buffered polling chunks. Defaults to <c>10000</c>; must be positive.
    /// </summary>
    public int MaxBufferedChunks
    {
        get;
        init => field = ValidatePositive(value, nameof(MaxBufferedChunks));
    } = 10_000;

    /// <summary>
    /// Time source injected into engine, server, acknowledgement and adapter seams.
    /// Defaults to <see cref="TimeProvider.System"/>.
    /// </summary>
    public TimeProvider TimeProvider
    {
        get;
        init => field = value ?? throw new ArgumentNullException(nameof(TimeProvider));
    } = TimeProvider.System;

    /// <summary>
    /// Diagnostics hook used for observability. Defaults to <see cref="NoOpSocketIoDiagnostics.Instance"/>.
    /// </summary>
    public ISocketIoDiagnostics Diagnostics
    {
        get;
        init => field = value ?? throw new ArgumentNullException(nameof(Diagnostics));
    } = NoOpSocketIoDiagnostics.Instance;

    /// <summary>
    /// Path computed with Node semantics: trailing slashes are stripped, then a trailing slash is
    /// appended when <see cref="AddTrailingSlash"/> is <see langword="true"/>.
    /// </summary>
    public string NormalizedPath => NormalizePath(Path, AddTrailingSlash);

    /// <summary>Creates options with Node-used defaults.</summary>
    public SocketIoServerOptions()
    {
        Validate();
    }

    /// <summary>Revalidates all option values and returns this instance.</summary>
    /// <returns>This options instance.</returns>
    /// <exception cref="ArgumentException">A configured value is invalid.</exception>
    public SocketIoServerOptions Validate()
    {
        _ = ValidatePath(_path);
        _ = ValidateTransports(_transports);
        _ = ValidateMaxHttpBufferSize(_maxHttpBufferSize);
        _ = ValidatePositive(PingInterval, nameof(PingInterval));
        _ = ValidatePositive(PingTimeout, nameof(PingTimeout));
        _ = ValidatePositive(UpgradeTimeout, nameof(UpgradeTimeout));
        _ = ValidatePositive(ConnectTimeout, nameof(ConnectTimeout));
        _ = ValidatePositive(HttpRequestBodyTimeout, nameof(HttpRequestBodyTimeout));
        _ = ValidatePositive(MaxBufferedChunks, nameof(MaxBufferedChunks));

        if (Cookie)
        {
            throw new ArgumentException(
                "Cookie=true is not supported: cookie behavior is not implemented. Use Cookie=false.",
                nameof(Cookie));
        }

        if (ServeClient)
        {
            throw new ArgumentException(
                "ServeClient=true is not supported: static client asset serving is not implemented. Use ServeClient=false.",
                nameof(ServeClient));
        }

        _ = ConnectionStateRecovery?.Validate();
        _ = Cors?.Validate();
        if (TimeProvider is null)
        {
            throw new ArgumentNullException(nameof(TimeProvider));
        }

        if (Diagnostics is null)
        {
            throw new ArgumentNullException(nameof(Diagnostics));
        }

        return this;
    }

    /// <summary>Computes the normalized path using Node trailing-slash semantics.</summary>
    /// <param name="path">Configured path starting with <c>/</c>.</param>
    /// <param name="addTrailingSlash">Whether to append a trailing slash.</param>
    /// <returns>The normalized path.</returns>
    public static string NormalizePath(string path, bool addTrailingSlash)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(path);
        var trimmed = path.TrimEnd('/');
        if (trimmed.Length == 0)
        {
            return "/";
        }

        return addTrailingSlash ? trimmed + "/" : trimmed;
    }

    private static string ValidatePath(string? path)
    {
        if (string.IsNullOrWhiteSpace(path) || !path.StartsWith('/') || path.Any(char.IsControl))
        {
            throw new ArgumentException(
                "Path must start with '/' and must not contain whitespace, query strings or fragments.",
                nameof(Path));
        }

        if (path.Contains('?') || path.Contains('#') || path.Any(char.IsWhiteSpace))
        {
            throw new ArgumentException(
                "Path must start with '/' and must not contain whitespace, query strings or fragments.",
                nameof(Path));
        }

        return path;
    }

    private static IReadOnlyList<string> ValidateTransports(IReadOnlyList<string>? transports)
    {
        if (transports is null || transports.Count == 0)
        {
            throw new ArgumentException(
                "Transports must contain at least one of \"polling\" or \"websocket\".",
                nameof(Transports));
        }

        var copy = new string[transports.Count];
        var seen = new HashSet<string>(StringComparer.Ordinal);
        for (var i = 0; i < transports.Count; i++)
        {
            var transport = transports[i];
            if (string.IsNullOrEmpty(transport) || !AllowedTransports.Contains(transport))
            {
                throw new ArgumentException(
                    $"Unsupported transport '{transport}'. Allowed values are \"polling\" and \"websocket\".",
                    nameof(Transports));
            }

            if (!seen.Add(transport))
            {
                throw new ArgumentException(
                    $"Duplicate transport '{transport}' is not allowed.",
                    nameof(Transports));
            }

            copy[i] = transport;
        }

        return Array.AsReadOnly(copy);
    }

    private static long? ValidateMaxHttpBufferSize(long? value)
    {
        if (value is <= 0)
        {
            throw new ArgumentException(
                "MaxHttpBufferSize must be null (unbounded) or a positive number of bytes.",
                nameof(MaxHttpBufferSize));
        }

        return value;
    }

    private static int ValidatePositive(int value, string paramName)
    {
        if (value <= 0)
        {
            throw new ArgumentException($"{paramName} must be a positive value.", paramName);
        }

        return value;
    }
}
