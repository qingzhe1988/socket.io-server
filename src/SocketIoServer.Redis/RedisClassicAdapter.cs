using System.Security.Cryptography;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.MsgPack;

namespace Queeny.Registry.Protocol.Redis;

/// <summary>
/// Core of the classic <c>@socket.io/redis-adapter</c> 8.x wire-compatible adapter. This part
/// implements options, channel naming, subscriptions, UID generation, response-channel routing,
/// JSON/msgpack payload sniffing, pending-operation timeouts and connection failure/reconnect
/// cleanup. Request handlers and request-type operations are supplied by the adapter operations
/// layer.
/// </summary>
public partial class RedisClassicAdapter : InMemoryAdapter
{
    private const string UidAlphabet = "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    private const int UidLength = 6;

    private readonly IRedisClassicPubSub _pubSub;
    private readonly RedisClassicAdapterOptions _options;
    private readonly IAdapterNamespace _adapterNamespace;
    private readonly string _namespaceName;
    private readonly SemaphoreSlim _lifecycleGate = new(1, 1);
    private readonly object _stateGate = new();
    private readonly List<IRedisClassicSubscription> _subscriptions = new();
    private readonly CancellationTokenSource _closeCts = new();
    private bool _initRequested;
    private bool _initialized;
    private bool _closed;
    private Exception? _connectionFailure;
    private Exception? _lastBackgroundException;
    private Task _reconnectTask = Task.CompletedTask;

    internal RedisClassicAdapter(
        IAdapterNamespace @namespace,
        IRedisClassicPubSub pubSub,
        RedisClassicAdapterOptions options)
        : base(
            @namespace ?? throw new ArgumentNullException(nameof(@namespace)),
            (options ?? throw new ArgumentNullException(nameof(options))).TimeProvider)
    {
        _pubSub = pubSub ?? throw new ArgumentNullException(nameof(pubSub));
        _options = options.Validate();
        _adapterNamespace = @namespace;

        _namespaceName = @namespace.Name;
        if (string.IsNullOrEmpty(_namespaceName))
        {
            throw new ArgumentException("Namespace name must be a non-empty string.", nameof(@namespace));
        }

        Key = _options.Key;
        Channel = $"{Key}#{_namespaceName}#";
        BroadcastPattern = $"{Channel}*";
        RequestChannel = $"{Key}-request#{_namespaceName}#";
        ResponseChannel = $"{Key}-response#{_namespaceName}#";
        Uid = GenerateUid();
        SpecificResponseChannel = $"{ResponseChannel}{Uid}#";
        PendingOperations = new RedisClassicPendingOperations(_options.TimeProvider);

        _pubSub.ConnectionFailed += OnConnectionFailed;
        _pubSub.ConnectionRestored += OnConnectionRestored;
    }

    internal string Key { get; }

    internal string Channel { get; }

    internal string BroadcastPattern { get; }

    internal string RequestChannel { get; }

    internal string ResponseChannel { get; }

    internal string SpecificResponseChannel { get; }

    internal string Uid { get; }

    internal RedisClassicAdapterOptions Options => _options;

    internal RedisClassicPendingOperations PendingOperations { get; }

    internal bool IsClosed
    {
        get
        {
            lock (_stateGate)
            {
                return _closed;
            }
        }
    }

    internal bool IsConnectionFailed
    {
        get
        {
            lock (_stateGate)
            {
                return _connectionFailure is not null;
            }
        }
    }

    internal Exception? LastBackgroundException
    {
        get
        {
            lock (_stateGate)
            {
                return _lastBackgroundException;
            }
        }
    }

    internal Task ReconnectTask
    {
        get
        {
            lock (_stateGate)
            {
                return _reconnectTask;
            }
        }
    }

    internal static string GenerateUid()
    {
        Span<byte> bytes = stackalloc byte[UidLength];
        RandomNumberGenerator.Fill(bytes);
        Span<char> characters = stackalloc char[UidLength];
        for (var index = 0; index < UidLength; index++)
        {
            characters[index] = UidAlphabet[bytes[index] % UidAlphabet.Length];
        }

        return new string(characters);
    }

    /// <inheritdoc />
    public override async Task InitAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await _lifecycleGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            lock (_stateGate)
            {
                if (_closed)
                {
                    throw CreateClosedException();
                }

                _initRequested = true;
                if (_initialized && _connectionFailure is null)
                {
                    return;
                }

                if (_connectionFailure is not null)
                {
                    throw _connectionFailure;
                }
            }

            try
            {
                await SubscribeCoreAsync(replaceExisting: false, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (ObjectDisposedException)
            {
                throw;
            }
            catch (Exception exception)
            {
                var failure = FailConnection(
                    $"Failed to subscribe to Redis channels for namespace '{_namespaceName}': {exception.Message}",
                    exception);
                throw failure;
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    /// <inheritdoc />
    public override async Task CloseAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        List<IRedisClassicSubscription> subscriptions;
        lock (_stateGate)
        {
            if (_closed)
            {
                return;
            }

            _closed = true;
            _initialized = false;
            subscriptions = _subscriptions.ToList();
            _subscriptions.Clear();
        }

        try
        {
            _closeCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        FailAllPending(CreateClosedException());

        var errors = new List<Exception>();
        foreach (var subscription in subscriptions)
        {
            try
            {
                await subscription.UnsubscribeAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                errors.Add(exception);
            }
        }

        try
        {
            _pubSub.Dispose();
        }
        catch (Exception exception)
        {
            errors.Add(exception);
        }
        finally
        {
            _pubSub.ConnectionFailed -= OnConnectionFailed;
            _pubSub.ConnectionRestored -= OnConnectionRestored;
        }

        if (errors.Count > 0)
        {
            var detail = string.Join("; ", errors.Select(error => error.Message));
            var inner = errors.Count == 1 ? errors[0] : new AggregateException(errors);
            throw new RedisClassicConnectionException(
                $"Failed to unsubscribe/close Redis adapter resources: {detail}",
                inner);
        }
    }

    /// <inheritdoc />
    public override Task<int> ServerCountAsync(CancellationToken cancellationToken = default)
    {
        return ServerCountCoreAsync(cancellationToken);
    }

    internal Task PublishRequestAsync(byte[] payload, CancellationToken cancellationToken = default) =>
        PublishToChannelAsync(RequestChannel, payload, cancellationToken);

    internal Task PublishResponseAsync(
        RedisRequestEnvelope request,
        byte[] payload,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        return PublishResponseAsync(request.Uid, payload, cancellationToken);
    }

    internal Task PublishResponseAsync(
        string targetUid,
        byte[] payload,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(targetUid);
        var channel = _options.PublishOnSpecificResponseChannel
            ? $"{ResponseChannel}{targetUid}#"
            : ResponseChannel;
        return PublishToChannelAsync(channel, payload, cancellationToken);
    }

    internal async Task PublishToChannelAsync(
        string channel,
        byte[] payload,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(channel);
        ArgumentNullException.ThrowIfNull(payload);
        cancellationToken.ThrowIfCancellationRequested();
        EnsureUsable(requireInitialized: true);

        try
        {
            await _pubSub.PublishAsync(channel, payload, cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (Exception exception)
        {
            var failure = FailConnection(
                $"Failed to publish to Redis channel '{channel}': {exception.Message}",
                exception);
            throw failure;
        }
    }

    internal RedisClassicPendingOperation TrackPendingOperation(
        string requestId,
        TimeSpan timeout,
        Action onTimeout,
        Action<Exception> onFailure)
    {
        lock (_stateGate)
        {
            ThrowIfUnusableLocked(requireInitialized: true);
            return PendingOperations.Track(requestId, timeout, onTimeout, onFailure);
        }
    }

    internal RedisClassicPendingOperation TrackPendingOperation(
        string requestId,
        Action onTimeout,
        Action<Exception> onFailure) =>
        TrackPendingOperation(
            requestId,
            TimeSpan.FromMilliseconds(_options.RequestsTimeout),
            onTimeout,
            onFailure);

    protected virtual Task HandleRequestAsync(
        RedisRequestEnvelope request,
        string channel,
        CancellationToken cancellationToken) =>
        HandleRequestCoreAsync(request, channel, cancellationToken);

    protected virtual void HandleResponse(RedisResponseEnvelope response, string channel) =>
        HandleResponseCore(response, channel);

    protected virtual void HandleBroadcast(string room, MsgPayload payload) =>
        HandleBroadcastCore(room, payload);

    private async Task<int> ServerCountCoreAsync(CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        EnsureUsable(requireInitialized: true);

        try
        {
            var count = await _pubSub
                .GetSubscriberCountAsync(RequestChannel, cancellationToken)
                .ConfigureAwait(false);
            if (count < 0)
            {
                throw new RedisClassicConnectionException(
                    $"PUBSUB NUMSUB returned a negative subscriber count ({count}) for Redis channel '{RequestChannel}'.");
            }

            return checked((int)count);
        }
        catch (OperationCanceledException)
        {
            throw;
        }
        catch (RedisClassicConnectionException)
        {
            throw;
        }
        catch (Exception exception)
        {
            var failure = FailConnection(
                $"PUBSUB NUMSUB failed for Redis channel '{RequestChannel}': {exception.Message}",
                exception);
            throw failure;
        }
    }

    private async Task SubscribeCoreAsync(bool replaceExisting, CancellationToken cancellationToken)
    {
        if (replaceExisting)
        {
            List<IRedisClassicSubscription> oldSubscriptions;
            lock (_stateGate)
            {
                oldSubscriptions = _subscriptions.ToList();
                _subscriptions.Clear();
                _initialized = false;
            }

            await UnsubscribeBestEffortAsync(oldSubscriptions).ConfigureAwait(false);
        }

        var created = new List<IRedisClassicSubscription>(4);
        try
        {
            created.Add(await _pubSub
                .PatternSubscribeAsync(BroadcastPattern, OnPatternMessage, cancellationToken)
                .ConfigureAwait(false));
            created.Add(await _pubSub
                .SubscribeAsync(RequestChannel, OnChannelMessage, cancellationToken)
                .ConfigureAwait(false));
            created.Add(await _pubSub
                .SubscribeAsync(ResponseChannel, OnChannelMessage, cancellationToken)
                .ConfigureAwait(false));
            created.Add(await _pubSub
                .SubscribeAsync(SpecificResponseChannel, OnChannelMessage, cancellationToken)
                .ConfigureAwait(false));
        }
        catch
        {
            await UnsubscribeBestEffortAsync(created).ConfigureAwait(false);
            lock (_stateGate)
            {
                _initialized = false;
            }

            throw;
        }

        var closed = false;
        lock (_stateGate)
        {
            if (_closed)
            {
                closed = true;
            }
            else
            {
                _subscriptions.AddRange(created);
                _initialized = true;
            }
        }

        if (closed)
        {
            await UnsubscribeBestEffortAsync(created).ConfigureAwait(false);
            throw CreateClosedException();
        }
    }

    private async Task UnsubscribeBestEffortAsync(List<IRedisClassicSubscription> subscriptions)
    {
        foreach (var subscription in subscriptions)
        {
            try
            {
                await subscription.UnsubscribeAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                RecordBackgroundException(exception);
            }
        }
    }

    private void OnConnectionFailed(object? sender, RedisClassicConnectionEventArgs args)
    {
        var cause = args.Exception;
        var message = cause is null
            ? $"Redis connection failed (isSubscriber={args.IsSubscriber})."
            : $"Redis connection failed (isSubscriber={args.IsSubscriber}): {cause.Message}";
        var failure = new RedisClassicConnectionException(message, cause);

        lock (_stateGate)
        {
            if (_closed)
            {
                return;
            }

            _connectionFailure = failure;
            _initialized = false;
        }

        FailAllPending(failure);
    }

    private void OnConnectionRestored(object? sender, RedisClassicConnectionEventArgs args)
    {
        if (!_pubSub.IsConnected)
        {
            return;
        }

        Task task;
        lock (_stateGate)
        {
            if (_closed)
            {
                return;
            }

            task = RestoreAfterReconnectAsync();
            _reconnectTask = task;
        }

        _ = ObserveReconnectAsync(task);
    }

    private async Task RestoreAfterReconnectAsync()
    {
        await _lifecycleGate.WaitAsync().ConfigureAwait(false);
        try
        {
            bool shouldSubscribe;
            lock (_stateGate)
            {
                if (_closed)
                {
                    return;
                }

                shouldSubscribe = _initRequested;
                if (!shouldSubscribe)
                {
                    _connectionFailure = null;
                    return;
                }
            }

            try
            {
                await SubscribeCoreAsync(replaceExisting: true, CancellationToken.None).ConfigureAwait(false);
                lock (_stateGate)
                {
                    _connectionFailure = null;
                    _initialized = true;
                }
            }
            catch (Exception exception)
            {
                var failure = FailConnection(
                    $"Failed to restore Redis subscriptions after reconnect: {exception.Message}",
                    exception);
                _ = failure;
            }
        }
        finally
        {
            _lifecycleGate.Release();
        }
    }

    private async Task ObserveReconnectAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private void OnPatternMessage(string channel, byte[] payload)
    {
        try
        {
            if (!IsMessageAccepted())
            {
                return;
            }

            if (string.IsNullOrEmpty(channel) || !channel.StartsWith(Channel, StringComparison.Ordinal))
            {
                return;
            }

            string room;
            if (channel.Length == Channel.Length)
            {
                room = string.Empty;
            }
            else if (channel.Length > Channel.Length && channel.EndsWith('#'))
            {
                room = channel[Channel.Length..^1];
            }
            else
            {
                return;
            }

            if (room.Length > 0 && !Rooms.ContainsKey(room))
            {
                return;
            }

            MsgPayload broadcast;
            try
            {
                broadcast = MsgPayload.Decode(payload);
            }
            catch (Exception exception) when (IsPayloadException(exception))
            {
                return;
            }

            if (string.Equals(broadcast.Uid, Uid, StringComparison.Ordinal))
            {
                return;
            }

            if (!string.Equals(broadcast.Packet.Nsp, _namespaceName, StringComparison.Ordinal))
            {
                return;
            }

            HandleBroadcast(room, broadcast);
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private void OnChannelMessage(string channel, byte[] payload)
    {
        try
        {
            if (!IsMessageAccepted() || string.IsNullOrEmpty(channel))
            {
                return;
            }

            if (channel.StartsWith(ResponseChannel, StringComparison.Ordinal))
            {
                RedisResponseEnvelope response;
                try
                {
                    response = RedisResponseEnvelope.DecodeWire(payload);
                }
                catch (Exception exception) when (IsPayloadException(exception))
                {
                    return;
                }

                HandleResponse(response, channel);
                return;
            }

            if (!channel.StartsWith(RequestChannel, StringComparison.Ordinal))
            {
                return;
            }

            RedisRequestEnvelope request;
            try
            {
                request = RedisRequestEnvelope.DecodeWire(payload);
            }
            catch (Exception exception) when (IsPayloadException(exception))
            {
                return;
            }

            var task = DispatchRequestAsync(request, channel);
            if (task.IsFaulted)
            {
                RecordBackgroundException(task.Exception?.GetBaseException()
                    ?? new InvalidOperationException("Redis request handler faulted."));
            }
            else if (!task.IsCompleted)
            {
                _ = ObserveRequestAsync(task);
            }
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private async Task DispatchRequestAsync(RedisRequestEnvelope request, string channel)
    {
        try
        {
            await HandleRequestAsync(request, channel, _closeCts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_closeCts.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private async Task ObserveRequestAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private bool IsMessageAccepted()
    {
        lock (_stateGate)
        {
            return !_closed && _connectionFailure is null;
        }
    }

    private void EnsureUsable(bool requireInitialized)
    {
        lock (_stateGate)
        {
            ThrowIfUnusableLocked(requireInitialized);
        }
    }

    private void ThrowIfUnusableLocked(bool requireInitialized)
    {
        if (_closed)
        {
            throw CreateClosedException();
        }

        if (_connectionFailure is not null)
        {
            throw _connectionFailure;
        }

        if (requireInitialized && !_initialized)
        {
            throw new InvalidOperationException(
                "Redis adapter is not initialized. Call InitAsync() before using Redis operations.");
        }
    }

    private RedisClassicConnectionException FailConnection(string message, Exception exception)
    {
        var failure = new RedisClassicConnectionException(message, exception);
        var shouldFailPending = false;
        lock (_stateGate)
        {
            if (!_closed)
            {
                _connectionFailure = failure;
                _initialized = false;
                shouldFailPending = true;
            }
        }

        if (shouldFailPending)
        {
            FailAllPending(failure);
        }

        return failure;
    }

    private void FailAllPending(Exception exception)
    {
        try
        {
            PendingOperations.FailAll(exception);
        }
        catch (Exception callbackError)
        {
            RecordBackgroundException(callbackError);
        }
    }

    private void RecordBackgroundException(Exception exception)
    {
        lock (_stateGate)
        {
            _lastBackgroundException = exception;
        }
    }

    private static ObjectDisposedException CreateClosedException() =>
        new(nameof(RedisClassicAdapter), "Redis adapter is closed.");

    private static bool IsPayloadException(Exception exception) =>
        exception is FormatException
            or InvalidDataException
            or ArgumentException
            or NotSupportedException
            or OverflowException
            or InvalidOperationException;
}
