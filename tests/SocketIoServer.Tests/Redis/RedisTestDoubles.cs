using System.Collections.Concurrent;
using System.Reflection;
using System.Text.RegularExpressions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.MsgPack;
using Queeny.Registry.Protocol.Redis;

namespace Queeny.Registry.Protocol.Tests.Redis;

internal sealed class FakeRedisNamespace : IAdapterNamespace
{
    private readonly ConcurrentDictionary<string, IAdapterLocalSocket> _sockets = new(StringComparer.Ordinal);

    public FakeRedisNamespace(string name = "/")
    {
        Name = name;
    }

    public string Name { get; }

    public IReadOnlyDictionary<string, IAdapterLocalSocket> Sockets => _sockets;

    public void AddSocket(IAdapterLocalSocket socket) => _sockets[socket.Id] = socket;

    public void RemoveSocket(string id) => _sockets.TryRemove(id, out _);
}

internal sealed record PublishedRedisMessage(string Channel, byte[] Payload);

internal sealed record RedisSubscriptionTarget(string Target, bool IsPattern);

internal sealed class FakeRedisClassicPubSub : IRedisClassicPubSub
{
    private readonly object _gate = new();
    private readonly List<Subscription> _subscriptions = new();
    private readonly List<PublishedRedisMessage> _published = new();
    private readonly List<PublishedRedisMessage> _peerPublished = new();
    private readonly Dictionary<string, int> _externalSubscribers = new(StringComparer.Ordinal);
    private readonly List<string> _subscribedChannels = new();
    private readonly List<string> _subscribedPatterns = new();
    private readonly List<string> _unsubscribedChannels = new();
    private readonly List<string> _unsubscribedPatterns = new();
    private readonly List<RedisSubscriptionTarget> _unsubscribeAttempts = new();
    private readonly List<string> _numSubQueries = new();
    private int _nextSubscriptionId;

    public bool IsConnected { get; private set; } = true;

    public bool DropSubscriptionsOnFailure { get; set; }

    public Exception? SubscribeFailure { get; set; }

    public Func<RedisSubscriptionTarget, Exception?>? SubscribeFailureFactory { get; set; }

    public Exception? PublishFailure { get; set; }

    public Exception? NumSubFailure { get; set; }

    public Func<RedisSubscriptionTarget, Exception?>? UnsubscribeFailureFactory { get; set; }

    public bool DisposeCalled { get; private set; }

    public int DisposeCallCount { get; private set; }

    public event EventHandler<RedisClassicConnectionEventArgs>? ConnectionFailed;

    public event EventHandler<RedisClassicConnectionEventArgs>? ConnectionRestored;

    public IReadOnlyList<PublishedRedisMessage> Published
    {
        get
        {
            lock (_gate)
            {
                return _published.Select(Clone).ToArray();
            }
        }
    }

    public IReadOnlyList<PublishedRedisMessage> PeerPublished
    {
        get
        {
            lock (_gate)
            {
                return _peerPublished.Select(Clone).ToArray();
            }
        }
    }

    public IReadOnlyList<string> SubscribedChannels
    {
        get
        {
            lock (_gate)
            {
                return _subscribedChannels.ToArray();
            }
        }
    }

    public IReadOnlyList<string> SubscribedPatterns
    {
        get
        {
            lock (_gate)
            {
                return _subscribedPatterns.ToArray();
            }
        }
    }

    public IReadOnlyList<string> UnsubscribedChannels
    {
        get
        {
            lock (_gate)
            {
                return _unsubscribedChannels.ToArray();
            }
        }
    }

    public IReadOnlyList<string> UnsubscribedPatterns
    {
        get
        {
            lock (_gate)
            {
                return _unsubscribedPatterns.ToArray();
            }
        }
    }

    public IReadOnlyList<RedisSubscriptionTarget> UnsubscribeAttempts
    {
        get
        {
            lock (_gate)
            {
                return _unsubscribeAttempts.ToArray();
            }
        }
    }

    public IReadOnlyList<string> NumSubQueries
    {
        get
        {
            lock (_gate)
            {
                return _numSubQueries.ToArray();
            }
        }
    }

    public int ActiveSubscriptionCount
    {
        get
        {
            lock (_gate)
            {
                return _subscriptions.Count;
            }
        }
    }

    public int ActiveChannelSubscriptionCount(string channel)
    {
        lock (_gate)
        {
            return _subscriptions.Count(subscription => !subscription.IsPattern && subscription.Target == channel);
        }
    }

    public int ActivePatternSubscriptionCount(string pattern)
    {
        lock (_gate)
        {
            return _subscriptions.Count(subscription => subscription.IsPattern && subscription.Target == pattern);
        }
    }

    public void SeedPeerSubscriber(string channel)
    {
        lock (_gate)
        {
            _externalSubscribers.TryGetValue(channel, out var count);
            _externalSubscribers[channel] = count + 1;
        }
    }

    public void RemovePeerSubscriber(string channel)
    {
        lock (_gate)
        {
            if (_externalSubscribers.TryGetValue(channel, out var count))
            {
                if (count <= 1)
                {
                    _externalSubscribers.Remove(channel);
                }
                else
                {
                    _externalSubscribers[channel] = count - 1;
                }
            }
        }
    }

    public Task<IRedisClassicSubscription> SubscribeAsync(
        string channel,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(handler);
        cancellationToken.ThrowIfCancellationRequested();
        return SubscribeCoreAsync(channel, isPattern: false, handler, cancellationToken);
    }

    public Task<IRedisClassicSubscription> PatternSubscribeAsync(
        string pattern,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(pattern);
        ArgumentNullException.ThrowIfNull(handler);
        cancellationToken.ThrowIfCancellationRequested();
        return SubscribeCoreAsync(pattern, isPattern: true, handler, cancellationToken);
    }

    private Task<IRedisClassicSubscription> SubscribeCoreAsync(
        string target,
        bool isPattern,
        Action<string, byte[]> handler,
        CancellationToken cancellationToken)
    {
        lock (_gate)
        {
            var failure = SubscribeFailure
                ?? SubscribeFailureFactory?.Invoke(new RedisSubscriptionTarget(target, isPattern));
            if (failure is not null)
            {
                throw failure;
            }

            var subscription = new Subscription(this, ++_nextSubscriptionId, target, isPattern, handler);
            _subscriptions.Add(subscription);
            if (isPattern)
            {
                _subscribedPatterns.Add(target);
            }
            else
            {
                _subscribedChannels.Add(target);
            }

            return Task.FromResult<IRedisClassicSubscription>(subscription);
        }
    }

    public Task<long> PublishAsync(string channel, byte[] payload, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(payload);
        cancellationToken.ThrowIfCancellationRequested();

        List<(Action<string, byte[]> Handler, string Channel)> deliveries;
        lock (_gate)
        {
            if (PublishFailure is not null)
            {
                throw PublishFailure;
            }

            var payloadCopy = payload.ToArray();
            _published.Add(new PublishedRedisMessage(channel, payloadCopy));
            deliveries = CollectDeliveriesLocked(channel);
        }

        Deliver(deliveries, payload);
        return Task.FromResult((long)deliveries.Count);
    }

    public Task PeerPublishAsync(string channel, byte[] payload, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        PeerPublish(channel, payload);
        return Task.CompletedTask;
    }

    public void PeerPublish(string channel, byte[] payload)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        ArgumentNullException.ThrowIfNull(payload);

        List<(Action<string, byte[]> Handler, string Channel)> deliveries;
        lock (_gate)
        {
            var payloadCopy = payload.ToArray();
            _peerPublished.Add(new PublishedRedisMessage(channel, payloadCopy));
            deliveries = CollectDeliveriesLocked(channel);
        }

        Deliver(deliveries, payload);
    }

    public Task<long> GetSubscriberCountAsync(string channel, CancellationToken cancellationToken = default)
    {
        ArgumentException.ThrowIfNullOrEmpty(channel);
        cancellationToken.ThrowIfCancellationRequested();

        lock (_gate)
        {
            _numSubQueries.Add(channel);
            if (NumSubFailure is not null)
            {
                var failure = NumSubFailure;
                throw failure;
            }

            var count = _subscriptions.Count(subscription => !subscription.IsPattern && subscription.Target == channel);
            if (_externalSubscribers.TryGetValue(channel, out var external))
            {
                count += external;
            }

            return Task.FromResult((long)count);
        }
    }

    public void RaiseConnectionFailed(Exception? exception = null, bool isSubscriber = false)
    {
        lock (_gate)
        {
            IsConnected = false;
            if (DropSubscriptionsOnFailure)
            {
                _subscriptions.Clear();
            }
        }

        ConnectionFailed?.Invoke(this, new RedisClassicConnectionEventArgs(exception, isSubscriber));
    }

    public void RaiseConnectionRestored()
    {
        lock (_gate)
        {
            IsConnected = true;
        }

        ConnectionRestored?.Invoke(this, new RedisClassicConnectionEventArgs(null, isSubscriber: false));
    }

    public void Dispose()
    {
        lock (_gate)
        {
            DisposeCalled = true;
            DisposeCallCount++;
        }
    }

    private List<(Action<string, byte[]> Handler, string Channel)> CollectDeliveriesLocked(string channel)
    {
        var deliveries = new List<(Action<string, byte[]> Handler, string Channel)>();
        foreach (var subscription in _subscriptions)
        {
            if (subscription.IsPattern)
            {
                if (WildcardMatches(subscription.Target, channel))
                {
                    deliveries.Add((subscription.Handler, channel));
                }
            }
            else if (subscription.Target == channel)
            {
                deliveries.Add((subscription.Handler, channel));
            }
        }

        return deliveries;
    }

    private static void Deliver(
        List<(Action<string, byte[]> Handler, string Channel)> deliveries,
        byte[] payload)
    {
        foreach (var delivery in deliveries)
        {
            delivery.Handler(delivery.Channel, payload.ToArray());
        }
    }

    private static bool WildcardMatches(string pattern, string value)
    {
        var regex = "^" + Regex.Escape(pattern).Replace("\\*", ".*", StringComparison.Ordinal).Replace("\\?", ".", StringComparison.Ordinal) + "$";
        return Regex.IsMatch(value, regex, RegexOptions.CultureInvariant);
    }

    private Task RemoveSubscriptionAsync(Subscription subscription)
    {
        lock (_gate)
        {
            var target = new RedisSubscriptionTarget(subscription.Target, subscription.IsPattern);
            _unsubscribeAttempts.Add(target);
            var failure = UnsubscribeFailureFactory?.Invoke(target);
            if (failure is not null)
            {
                throw failure;
            }

            if (_subscriptions.Remove(subscription))
            {
                if (subscription.IsPattern)
                {
                    _unsubscribedPatterns.Add(subscription.Target);
                }
                else
                {
                    _unsubscribedChannels.Add(subscription.Target);
                }
            }
        }

        return Task.CompletedTask;
    }

    private static PublishedRedisMessage Clone(PublishedRedisMessage message) =>
        new(message.Channel, message.Payload.ToArray());

    private sealed class Subscription : IRedisClassicSubscription
    {
        private readonly FakeRedisClassicPubSub _broker;
        private int _unsubscribed;

        public Subscription(
            FakeRedisClassicPubSub broker,
            int id,
            string target,
            bool isPattern,
            Action<string, byte[]> handler)
        {
            _broker = broker;
            Id = id;
            Target = target;
            IsPattern = isPattern;
            Handler = handler;
        }

        public int Id { get; }

        public string Target { get; }

        public bool IsPattern { get; }

        public Action<string, byte[]> Handler { get; }

        public Task UnsubscribeAsync(CancellationToken cancellationToken = default)
        {
            cancellationToken.ThrowIfCancellationRequested();
            if (Interlocked.Exchange(ref _unsubscribed, 1) == 0)
            {
                return _broker.RemoveSubscriptionAsync(this);
            }

            return Task.CompletedTask;
        }

        public ValueTask DisposeAsync() => new(UnsubscribeAsync());
    }
}

internal sealed class ManualTimeProvider : TimeProvider
{
    private readonly object _gate = new();
    private readonly List<ManualTimer> _timers = new();
    private DateTimeOffset _utcNow = new(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);

    public override DateTimeOffset GetUtcNow()
    {
        lock (_gate)
        {
            return _utcNow;
        }
    }

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        ArgumentNullException.ThrowIfNull(callback);
        var timer = new ManualTimer(this, callback, state);
        lock (_gate)
        {
            _timers.Add(timer);
        }

        timer.Change(dueTime, period);
        return timer;
    }

    public void Advance(TimeSpan delta)
    {
        if (delta < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(delta));
        }

        lock (_gate)
        {
            _utcNow = _utcNow.Add(delta);
        }

        while (true)
        {
            ManualTimer? due;
            TimerCallback callback;
            object? state;
            lock (_gate)
            {
                due = _timers
                    .Where(timer => timer.IsDue(_utcNow))
                    .OrderBy(timer => timer.DueAt)
                    .ThenBy(timer => timer.Id)
                    .FirstOrDefault();
                if (due is null)
                {
                    break;
                }

                callback = due.Callback;
                state = due.State;
                due.MarkFired(_utcNow);
            }

            callback(state);
        }
    }

    private void RemoveTimer(ManualTimer timer)
    {
        lock (_gate)
        {
            _timers.Remove(timer);
        }
    }

    private sealed class ManualTimer : ITimer
    {
        private static long s_nextId;
        private readonly ManualTimeProvider _provider;
        private readonly object _gate = new();
        private long? _dueAtTicks;
        private TimeSpan _period = Timeout.InfiniteTimeSpan;
        private bool _disposed;

        public ManualTimer(ManualTimeProvider provider, TimerCallback callback, object? state)
        {
            _provider = provider;
            Callback = callback;
            State = state;
            Id = Interlocked.Increment(ref s_nextId);
        }

        public long Id { get; }

        public TimerCallback Callback { get; }

        public object? State { get; }

        public TimeSpan DueAt
        {
            get
            {
                lock (_gate)
                {
                    return _dueAtTicks.HasValue ? TimeSpan.FromTicks(_dueAtTicks.Value) : TimeSpan.MaxValue;
                }
            }
        }

        public bool IsDue(DateTimeOffset now)
        {
            lock (_gate)
            {
                return !_disposed && _dueAtTicks.HasValue && _dueAtTicks.Value <= now.UtcTicks;
            }
        }

        public void MarkFired(DateTimeOffset now)
        {
            lock (_gate)
            {
                if (_disposed || !_dueAtTicks.HasValue)
                {
                    return;
                }

                if (_period > TimeSpan.Zero && _period != Timeout.InfiniteTimeSpan)
                {
                    _dueAtTicks = _dueAtTicks.Value + _period.Ticks;
                    if (_dueAtTicks.Value <= now.UtcTicks)
                    {
                        _dueAtTicks = now.UtcTicks + _period.Ticks;
                    }
                }
                else
                {
                    _dueAtTicks = null;
                }
            }
        }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return false;
                }

                _period = period;
                if (dueTime == Timeout.InfiniteTimeSpan)
                {
                    _dueAtTicks = null;
                }
                else
                {
                    var now = _provider.GetUtcNow();
                    _dueAtTicks = now.UtcTicks + dueTime.Ticks;
                }

                return true;
            }
        }

        public void Dispose()
        {
            lock (_gate)
            {
                if (_disposed)
                {
                    return;
                }

                _disposed = true;
                _dueAtTicks = null;
            }

            _provider.RemoveTimer(this);
            GC.SuppressFinalize(this);
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }
    }
}

internal sealed record RequestCapture(RedisRequestEnvelope Request, string Channel);

internal sealed record ResponseCapture(RedisResponseEnvelope Response, string Channel);

internal sealed record BroadcastCapture(string Room, MsgPayload Payload);

internal sealed class RecordingRedisClassicAdapter : RedisClassicAdapter
{
    private readonly ConcurrentQueue<RequestCapture> _requests = new();
    private readonly ConcurrentQueue<ResponseCapture> _responses = new();
    private readonly ConcurrentQueue<BroadcastCapture> _broadcasts = new();

    public RecordingRedisClassicAdapter(
        IAdapterNamespace @namespace,
        IRedisClassicPubSub pubSub,
        RedisClassicAdapterOptions options)
        : base(@namespace, pubSub, options)
    {
    }

    public IReadOnlyList<RequestCapture> Requests => _requests.ToArray();

    public IReadOnlyList<ResponseCapture> Responses => _responses.ToArray();

    public IReadOnlyList<BroadcastCapture> Broadcasts => _broadcasts.ToArray();

    protected override Task HandleRequestAsync(
        RedisRequestEnvelope request,
        string channel,
        CancellationToken cancellationToken)
    {
        _requests.Enqueue(new RequestCapture(request, channel));
        return Task.CompletedTask;
    }

    protected override void HandleResponse(RedisResponseEnvelope response, string channel)
    {
        _responses.Enqueue(new ResponseCapture(response, channel));
    }

    protected override void HandleBroadcast(string room, MsgPayload payload)
    {
        _broadcasts.Enqueue(new BroadcastCapture(room, payload));
    }
}

public class TestMultiplexerDispatchProxy : DispatchProxy
{
    protected override object? Invoke(MethodInfo? targetMethod, object?[]? args)
    {
        throw new NotSupportedException(
            $"Unexpected call to IConnectionMultiplexer.{targetMethod?.Name} in a contract-only test.");
    }
}
