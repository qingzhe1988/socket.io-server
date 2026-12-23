using System.Globalization;
using System.Net;

namespace SocketIo.Protocol.TestHostApp;

internal sealed class TestHostOptions
{
    public static readonly IReadOnlySet<string> KnownModes = new HashSet<string>(StringComparer.Ordinal)
    {
        "all",
        "router",
        "tunnel",
        "gateway-device",
        "gateway-api",
        "registry",
        "rpc",
        "terminal",
        "electric",
        "terminal-electric",
        "eio-protocol-suite",
        "sio-protocol-suite",
        "features",
    };

    public string Mode { get; private init; } = "all";
    public string Urls { get; private init; } = "http://127.0.0.1:0";
    public string Host { get; private init; } = "127.0.0.1";
    public int Port { get; private init; }
    public string? ReadyFile { get; private init; }
    public RedisHostOptions Redis { get; private init; } = new();
    public int? ManagedPort { get; private init; }
    public string? CorsOrigin { get; private init; }
    public IReadOnlyList<string>? CorsMethods { get; private init; }
    public IReadOnlyList<string>? CorsHeaders { get; private init; }
    public bool? CorsCredentials { get; private init; }

    public bool IsProtocolSuiteMode => Mode is "eio-protocol-suite" or "sio-protocol-suite";

    public static TestHostOptions Parse(string[] args)
    {
        string? mode = null;
        string? urls = null;
        string? host = null;
        int? port = null;
        string? readyFile = null;
        string? redisHost = null;
        int? redisPort = null;
        bool redisEnabled = false;
        string? redisKey = null;
        bool redisSpecificResponse = false;
        int? redisRequestsTimeout = null;
        int? managedPort = null;
        string? corsOrigin = null;
        IReadOnlyList<string>? corsMethods = null;
        IReadOnlyList<string>? corsHeaders = null;
        bool? corsCredentials = null;

        for (var index = 0; index < args.Length; index++)
        {
            var raw = args[index];
            if (string.IsNullOrWhiteSpace(raw))
            {
                continue;
            }

            var (name, inlineValue) = SplitOption(raw);
            string NextValue()
            {
                if (inlineValue is not null)
                {
                    return inlineValue;
                }

                if (index + 1 >= args.Length)
                {
                    throw new ArgumentException($"Option '{name}' requires a value.");
                }

                index++;
                return args[index];
            }

            switch (name)
            {
                case "--mode":
                    mode = NextValue();
                    break;
                case "--urls":
                case "--url":
                    urls = NextValue();
                    break;
                case "--host":
                    host = NextValue();
                    break;
                case "--port":
                    port = ParsePort(NextValue(), "--port");
                    break;
                case "--ready-file":
                    readyFile = NextValue();
                    break;
                case "--redis":
                    redisEnabled = true;
                    break;
                case "--redis-host":
                    redisHost = NextValue();
                    break;
                case "--redis-port":
                    redisPort = ParseRedisPort(NextValue());
                    redisEnabled = true;
                    break;
                case "--redis-key":
                    redisKey = NextValue();
                    break;
                case "--redis-specific-response":
                case "--redis-publish-on-specific-response-channel":
                    redisSpecificResponse = ParseOptionalBool(inlineValue);
                    break;
                case "--redis-requests-timeout":
                    redisRequestsTimeout = ParsePositiveInt(NextValue(), "--redis-requests-timeout");
                    break;
                case "--managed-port":
                    managedPort = ParsePort(NextValue(), "--managed-port");
                    break;
                case "--cors-origin":
                    corsOrigin = NextValue();
                    break;
                case "--cors-methods":
                    corsMethods = ParseList(NextValue(), "--cors-methods");
                    break;
                case "--cors-headers":
                    corsHeaders = ParseList(NextValue(), "--cors-headers");
                    break;
                case "--cors-credentials":
                    corsCredentials = ParseRequiredBool(NextValue(), "--cors-credentials");
                    break;
                case "--help":
                case "-h":
                    throw new ArgumentException(
                        "Usage: SocketIoServer.TestHost --mode <all|router|tunnel|gateway-device|gateway-api|registry|rpc|terminal|electric|terminal-electric|eio-protocol-suite|sio-protocol-suite|features> " +
                        "[--urls http://127.0.0.1:0] [--port 3000] [--ready-file path] [--redis-port 6399] " +
                        "[--redis-host 127.0.0.1] [--redis-key socket.io] [--redis-specific-response] [--redis-requests-timeout 5000] [--managed-port 0] " +
                        "[--cors-origin false|*|origin[,origin...]] [--cors-methods GET,POST] [--cors-headers x-one,x-two] [--cors-credentials true|false]");
                default:
                    throw new ArgumentException($"Unknown option '{name}'. Use --help for supported options.");
            }
        }

        mode ??= "all";
        if (!KnownModes.Contains(mode))
        {
            throw new ArgumentException(
                $"Invalid mode '{mode}'. Known modes: {string.Join(", ", KnownModes)}.");
        }

        if (urls is null && port is null)
        {
            var envUrls = Environment.GetEnvironmentVariable("SOCKETIO_TESTHOST_URLS");
            var envPort = Environment.GetEnvironmentVariable("SOCKETIO_TESTHOST_PORT");
            if (!string.IsNullOrWhiteSpace(envUrls))
            {
                urls = envUrls;
            }
            else if (!string.IsNullOrWhiteSpace(envPort))
            {
                port = ParsePort(envPort, "SOCKETIO_TESTHOST_PORT");
            }
        }

        host ??= Environment.GetEnvironmentVariable("SOCKETIO_TESTHOST_HOST") ?? "127.0.0.1";
        if (port is null && urls is null)
        {
            var defaultPort = mode is "eio-protocol-suite" or "sio-protocol-suite" ? 3000 : 0;
            var hostForUrl = string.IsNullOrWhiteSpace(host) ? "127.0.0.1" : host;
            urls = $"http://{FormatHost(hostForUrl)}:{defaultPort}";
        }
        else if (urls is null)
        {
            var hostForUrl = string.IsNullOrWhiteSpace(host) ? "127.0.0.1" : host;
            urls = $"http://{FormatHost(hostForUrl)}:{port!.Value}";
        }

        if (!Uri.TryCreate(urls, UriKind.Absolute, out var parsedUrl)
            || parsedUrl.Scheme is not ("http" or "https")
            || parsedUrl.Port < 0)
        {
            throw new ArgumentException($"Invalid --urls value '{urls}'. Expected an absolute http:// or https:// URL.");
        }

        if (port is null && parsedUrl.Port == 0)
        {
            port = 0;
        }
        else if (port is null)
        {
            port = parsedUrl.Port;
        }

        var redis = new RedisHostOptions
        {
            Enabled = redisEnabled,
            Host = redisHost ?? Environment.GetEnvironmentVariable("SOCKETIO_TESTHOST_REDIS_HOST") ?? "127.0.0.1",
            Port = redisPort ?? ParseRedisPort(Environment.GetEnvironmentVariable("SOCKETIO_TEST_REDIS_PORT") ?? "6399"),
            Key = redisKey ?? Environment.GetEnvironmentVariable("SOCKETIO_TESTHOST_REDIS_KEY") ?? "socket.io",
            PublishOnSpecificResponseChannel = redisSpecificResponse,
            RequestsTimeout = redisRequestsTimeout ?? 5000,
        };
        if (redisRequestsTimeout is <= 0)
        {
            throw new ArgumentException("--redis-requests-timeout must be positive.");
        }

        if (string.IsNullOrWhiteSpace(redis.Key))
        {
            throw new ArgumentException("--redis-key must be non-empty.");
        }

        if (managedPort is < 0 or > 65535)
        {
            throw new ArgumentException("--managed-port must be between 0 and 65535.");
        }

        if (corsOrigin is not null && string.IsNullOrWhiteSpace(corsOrigin))
        {
            throw new ArgumentException("--cors-origin must be non-empty.");
        }

        return new TestHostOptions
        {
            Mode = mode,
            Urls = urls,
            Host = host,
            Port = port.Value,
            ReadyFile = readyFile,
            Redis = redis,
            ManagedPort = managedPort,
            CorsOrigin = corsOrigin,
            CorsMethods = corsMethods,
            CorsHeaders = corsHeaders,
            CorsCredentials = corsCredentials,
        };
    }

    private static (string Name, string? Value) SplitOption(string raw)
    {
        var equals = raw.IndexOf('=');
        if (equals > 0)
        {
            return (raw[..equals], raw[(equals + 1)..]);
        }

        return (raw, null);
    }

    private static IReadOnlyList<string> ParseList(string value, string optionName)
    {
        var parts = value
            .Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries);
        if (parts.Length == 0)
        {
            throw new ArgumentException($"{optionName} must contain at least one non-empty value.");
        }

        return parts;
    }

    private static bool ParseRequiredBool(string value, string optionName)
    {
        return value.Trim().ToLowerInvariant() switch
        {
            "true" or "1" or "yes" => true,
            "false" or "0" or "no" => false,
            _ => throw new ArgumentException($"{optionName} must be true or false (received '{value}')."),
        };
    }

    private static int ParsePort(string value, string optionName)
    {
        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var port)
            || port is < 0 or > 65535)
        {
            throw new ArgumentException($"{optionName} must be an integer between 0 and 65535 (received '{value}').");
        }

        return port;
    }

    private static int ParseRedisPort(string value)
    {
        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var port)
            || port is < 1 or > 65535)
        {
            throw new ArgumentException($"Redis port must be an integer between 1 and 65535 (received '{value}').");
        }

        return port;
    }

    private static int ParsePositiveInt(string value, string optionName)
    {
        if (!int.TryParse(value, NumberStyles.Integer, CultureInfo.InvariantCulture, out var parsed) || parsed <= 0)
        {
            throw new ArgumentException($"{optionName} must be a positive integer (received '{value}').");
        }

        return parsed;
    }

    private static bool ParseOptionalBool(string? value)
    {
        if (value is null)
        {
            return true;
        }

        return value.Equals("true", StringComparison.OrdinalIgnoreCase)
            || value.Equals("1", StringComparison.OrdinalIgnoreCase)
            || value.Equals("yes", StringComparison.OrdinalIgnoreCase);
    }

    private static string FormatHost(string host)
    {
        if (host.Contains(':') && !host.StartsWith('['))
        {
            return $"[{host}]";
        }

        return host;
    }
}

internal sealed class RedisHostOptions
{
    public bool Enabled { get; init; }
    public string Host { get; init; } = "127.0.0.1";
    public int Port { get; init; } = 6399;
    public string Key { get; init; } = "socket.io";
    public bool PublishOnSpecificResponseChannel { get; init; }
    public int RequestsTimeout { get; init; } = 5000;
}
