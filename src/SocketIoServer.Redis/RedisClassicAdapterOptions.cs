namespace Queeny.Registry.Protocol.Redis;

/// <summary>
/// Configuration for the classic <c>@socket.io/redis-adapter</c> compatible Redis adapter.
/// Defaults match the Node adapter defaults used by this implementation.
/// </summary>
public sealed class RedisClassicAdapterOptions
{
    /// <summary>Default channel key prefix (<c>socket.io</c>).</summary>
    public const string DefaultKey = "socket.io";

    /// <summary>Default request/response timeout in milliseconds.</summary>
    public const int DefaultRequestsTimeout = 5_000;

    private string _key = DefaultKey;
    private int _requestsTimeout = DefaultRequestsTimeout;
    private TimeProvider _timeProvider = TimeProvider.System;

    /// <summary>
    /// Channel key prefix. Defaults to <c>socket.io</c>. Must be a non-empty, non-whitespace string.
    /// </summary>
    public string Key
    {
        get => _key;
        init => _key = ValidateKey(value);
    }

    /// <summary>
    /// Timeout in milliseconds for inter-node request/response operations. Defaults to <c>5000</c>.
    /// Must be positive.
    /// </summary>
    public int RequestsTimeout
    {
        get => _requestsTimeout;
        init => _requestsTimeout = ValidateRequestsTimeout(value);
    }

    /// <summary>
    /// When <see langword="true"/>, responses are published to the uid-specific response channel
    /// (<c>{key}-response#{nsp}#{uid}#</c>) instead of the shared response channel. Defaults to
    /// <see langword="false"/> (shared response channel), matching Node
    /// <c>publishOnSpecificResponseChannel: false</c>.
    /// </summary>
    public bool PublishOnSpecificResponseChannel { get; init; }

    /// <summary>Time source used for request timeouts and cleanup. Defaults to <see cref="TimeProvider.System"/>.</summary>
    public TimeProvider TimeProvider
    {
        get => _timeProvider;
        init => _timeProvider = value ?? throw new ArgumentNullException(nameof(TimeProvider));
    }

    /// <summary>Creates options with Node-compatible defaults.</summary>
    public RedisClassicAdapterOptions()
    {
        Validate();
    }

    /// <summary>Validates all option values and returns this instance.</summary>
    /// <returns>This validated options instance.</returns>
    /// <exception cref="ArgumentException">A configured value is invalid.</exception>
    /// <exception cref="ArgumentNullException"><see cref="TimeProvider"/> is <see langword="null"/>.</exception>
    public RedisClassicAdapterOptions Validate()
    {
        _ = ValidateKey(_key);
        _ = ValidateRequestsTimeout(_requestsTimeout);
        if (_timeProvider is null)
        {
            throw new ArgumentNullException(nameof(TimeProvider));
        }

        return this;
    }

    private static string ValidateKey(string? key)
    {
        if (string.IsNullOrWhiteSpace(key))
        {
            throw new ArgumentException("Key must be a non-empty, non-whitespace string.", nameof(Key));
        }

        return key;
    }

    private static int ValidateRequestsTimeout(int value)
    {
        if (value <= 0)
        {
            throw new ArgumentException(
                "RequestsTimeout must be a positive number of milliseconds.",
                nameof(RequestsTimeout));
        }

        return value;
    }
}
