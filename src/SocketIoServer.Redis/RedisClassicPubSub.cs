using StackExchange.Redis;

namespace Queeny.Registry.Protocol.Redis;

internal interface IRedisClassicPubSub : IDisposable
{
    bool IsConnected { get; }

    event EventHandler<RedisClassicConnectionEventArgs>? ConnectionFailed;

    event EventHandler<RedisClassicConnectionEventArgs>? ConnectionRestored;

    Task<IRedisClassicSubscription> SubscribeAsync(
        string channel,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken = default);

    Task<IRedisClassicSubscription> PatternSubscribeAsync(
        string pattern,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken = default);

    Task<long> PublishAsync(string channel, byte[] payload, CancellationToken cancellationToken = default);

    Task<long> GetSubscriberCountAsync(string channel, CancellationToken cancellationToken = default);
}

internal interface IRedisClassicSubscription : IAsyncDisposable
{
    string Target { get; }

    bool IsPattern { get; }

    Task UnsubscribeAsync(CancellationToken cancellationToken = default);
}

internal sealed class RedisClassicConnectionEventArgs : EventArgs
{
    public RedisClassicConnectionEventArgs(Exception? exception, bool isSubscriber)
    {
        Exception = exception;
        IsSubscriber = isSubscriber;
    }

    public Exception? Exception { get; }

    public bool IsSubscriber { get; }
}

internal sealed class StackExchangeRedisClassicPubSub : IRedisClassicPubSub
{
    private readonly IConnectionMultiplexer _pubClient;
    private readonly IConnectionMultiplexer _subClient;
    private readonly ISubscriber _pubSubscriber;
    private readonly ISubscriber _subSubscriber;
    private bool _disposed;

    internal StackExchangeRedisClassicPubSub(IConnectionMultiplexer pubClient, IConnectionMultiplexer subClient)
    {
        _pubClient = pubClient ?? throw new ArgumentNullException(nameof(pubClient));
        _subClient = subClient ?? throw new ArgumentNullException(nameof(subClient));
        _pubSubscriber = pubClient.GetSubscriber();
        _subSubscriber = subClient.GetSubscriber();

        _pubClient.ConnectionFailed += OnPubConnectionFailed;
        _pubClient.ConnectionRestored += OnPubConnectionRestored;
        _subClient.ConnectionFailed += OnSubConnectionFailed;
        _subClient.ConnectionRestored += OnSubConnectionRestored;
    }

    public bool IsConnected => _pubClient.IsConnected && _subClient.IsConnected;

    public event EventHandler<RedisClassicConnectionEventArgs>? ConnectionFailed;

    public event EventHandler<RedisClassicConnectionEventArgs>? ConnectionRestored;

    public async Task<IRedisClassicSubscription> SubscribeAsync(
        string channel,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(handler);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();

        var redisChannel = RedisChannel.Literal(channel);
        Action<RedisChannel, RedisValue> wrapped = (actualChannel, value) =>
            handler(actualChannel.ToString(), ToBytes(value));

        await _subSubscriber.SubscribeAsync(redisChannel, wrapped).ConfigureAwait(false);
        return new StackExchangeSubscription(
            _subSubscriber,
            redisChannel,
            channel,
            isPattern: false,
            wrapped);
    }

    public async Task<IRedisClassicSubscription> PatternSubscribeAsync(
        string pattern,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(pattern);
        ArgumentNullException.ThrowIfNull(handler);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();

        var redisChannel = RedisChannel.Pattern(pattern);
        Action<RedisChannel, RedisValue> wrapped = (actualChannel, value) =>
            handler(actualChannel.ToString(), ToBytes(value));

        await _subSubscriber.SubscribeAsync(redisChannel, wrapped).ConfigureAwait(false);
        return new StackExchangeSubscription(
            _subSubscriber,
            redisChannel,
            pattern,
            isPattern: true,
            wrapped);
    }

    public async Task<long> PublishAsync(
        string channel,
        byte[] payload,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(payload);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();

        return await _pubSubscriber
            .PublishAsync(RedisChannel.Literal(channel), payload)
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task<long> GetSubscriberCountAsync(
        string channel,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ThrowIfDisposed();
        cancellationToken.ThrowIfCancellationRequested();

        var result = await _pubClient
            .GetDatabase()
            .ExecuteAsync("PUBSUB", "NUMSUB", channel)
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);

        return ParseNumSubResult(result, channel);
    }

    public void Dispose()
    {
        if (_disposed)
        {
            return;
        }

        _disposed = true;
        _pubClient.ConnectionFailed -= OnPubConnectionFailed;
        _pubClient.ConnectionRestored -= OnPubConnectionRestored;
        _subClient.ConnectionFailed -= OnSubConnectionFailed;
        _subClient.ConnectionRestored -= OnSubConnectionRestored;
    }

    private static byte[] ToBytes(RedisValue value)
    {
        if (!value.HasValue)
        {
            return Array.Empty<byte>();
        }

        return (byte[]?)value ?? Array.Empty<byte>();
    }

    private static long ParseNumSubResult(RedisResult result, string channel)
    {
        if (result.IsNull)
        {
            throw new InvalidOperationException(
                $"PUBSUB NUMSUB returned a null result for Redis channel '{channel}'.");
        }

        var items = (RedisResult[]?)result
            ?? throw new InvalidOperationException(
                $"PUBSUB NUMSUB returned an unexpected result for Redis channel '{channel}': {result}");
        for (var index = 0; index + 1 < items.Length; index += 2)
        {
            if (string.Equals(items[index].ToString(), channel, StringComparison.Ordinal))
            {
                return (long)items[index + 1];
            }
        }

        if (items.Length >= 2)
        {
            return (long)items[1];
        }

        throw new InvalidOperationException(
            $"PUBSUB NUMSUB returned an unexpected result for Redis channel '{channel}': {result}");
    }

    private void OnPubConnectionFailed(object? sender, ConnectionFailedEventArgs args) =>
        ConnectionFailed?.Invoke(
            this,
            new RedisClassicConnectionEventArgs(args.Exception, isSubscriber: false));

    private void OnPubConnectionRestored(object? sender, ConnectionFailedEventArgs args) =>
        ConnectionRestored?.Invoke(
            this,
            new RedisClassicConnectionEventArgs(args.Exception, isSubscriber: false));

    private void OnSubConnectionFailed(object? sender, ConnectionFailedEventArgs args) =>
        ConnectionFailed?.Invoke(
            this,
            new RedisClassicConnectionEventArgs(args.Exception, isSubscriber: true));

    private void OnSubConnectionRestored(object? sender, ConnectionFailedEventArgs args) =>
        ConnectionRestored?.Invoke(
            this,
            new RedisClassicConnectionEventArgs(args.Exception, isSubscriber: true));

    private void ThrowIfDisposed()
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(StackExchangeRedisClassicPubSub));
        }
    }

    private sealed class StackExchangeSubscription : IRedisClassicSubscription
    {
        private readonly ISubscriber _subscriber;
        private readonly RedisChannel _channel;
        private readonly Action<RedisChannel, RedisValue> _handler;
        private int _unsubscribed;

        public StackExchangeSubscription(
            ISubscriber subscriber,
            RedisChannel channel,
            string target,
            bool isPattern,
            Action<RedisChannel, RedisValue> handler)
        {
            _subscriber = subscriber;
            _channel = channel;
            _handler = handler;
            Target = target;
            IsPattern = isPattern;
        }

        public string Target { get; }

        public bool IsPattern { get; }

        public async Task UnsubscribeAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Interlocked.Exchange(ref _unsubscribed, 1) != 0)
            {
                return;
            }

            try
            {
                await _subscriber
                    .UnsubscribeAsync(_channel, _handler)
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }
            catch
            {
                Volatile.Write(ref _unsubscribed, 0);
                throw;
            }
        }

        public async ValueTask DisposeAsync()
        {
            await UnsubscribeAsync().ConfigureAwait(false);
        }
    }
}
