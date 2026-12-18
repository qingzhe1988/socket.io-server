namespace Queeny.Registry.Protocol.Redis;

/// <summary>
/// Tracks pending inter-node Redis operations (requests, acknowledgements and other waiters) with
/// injected <see cref="TimeProvider"/> timeouts and deterministic failure cleanup.
/// </summary>
internal sealed class RedisClassicPendingOperations
{
    private readonly TimeProvider _timeProvider;
    private readonly object _gate = new();
    private readonly Dictionary<string, RedisClassicPendingOperation> _operations = new(StringComparer.Ordinal);
    private readonly List<Exception> _callbackErrors = new();

    internal RedisClassicPendingOperations(TimeProvider timeProvider)
    {
        _timeProvider = timeProvider ?? throw new ArgumentNullException(nameof(timeProvider));
    }

    internal int Count
    {
        get
        {
            lock (_gate)
            {
                return _operations.Count;
            }
        }
    }

    internal IReadOnlyList<Exception> CallbackErrors
    {
        get
        {
            lock (_gate)
            {
                return _callbackErrors.ToArray();
            }
        }
    }

    internal RedisClassicPendingOperation Track(
        string requestId,
        TimeSpan timeout,
        Action onTimeout,
        Action<Exception> onFailure)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestId);
        ArgumentNullException.ThrowIfNull(onTimeout);
        ArgumentNullException.ThrowIfNull(onFailure);
        if (timeout <= TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeout),
                timeout,
                "Pending operation timeout must be positive.");
        }

        var operation = new RedisClassicPendingOperation(
            this,
            requestId,
            timeout,
            onTimeout,
            onFailure,
            _timeProvider);

        lock (_gate)
        {
            if (!_operations.TryAdd(requestId, operation))
            {
                throw new InvalidOperationException(
                    $"A pending Redis operation with requestId '{requestId}' already exists.");
            }
        }

        try
        {
            operation.StartTimer();
        }
        catch
        {
            RemoveIfSame(requestId, operation);
            throw;
        }

        return operation;
    }

    internal bool TryGet(string requestId, out RedisClassicPendingOperation? operation)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(requestId);
        lock (_gate)
        {
            return _operations.TryGetValue(requestId, out operation);
        }
    }

    internal void FailAll(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);

        List<RedisClassicPendingOperation> snapshot;
        lock (_gate)
        {
            if (_operations.Count == 0)
            {
                return;
            }

            snapshot = _operations.Values.ToList();
            _operations.Clear();
        }

        foreach (var operation in snapshot)
        {
            operation.Fail(exception);
        }
    }

    internal void RemoveIfSame(string requestId, RedisClassicPendingOperation operation)
    {
        lock (_gate)
        {
            if (_operations.TryGetValue(requestId, out var current) && ReferenceEquals(current, operation))
            {
                _operations.Remove(requestId);
            }
        }
    }

    internal void RecordCallbackError(Exception exception)
    {
        lock (_gate)
        {
            _callbackErrors.Add(exception);
        }
    }
}

internal sealed class RedisClassicPendingOperation
{
    private const int ActiveState = 0;
    private const int CompletedState = 1;
    private const int FailedState = 2;
    private const int TimedOutState = 3;

    private readonly RedisClassicPendingOperations _owner;
    private readonly TimeSpan _timeout;
    private readonly Action _onTimeout;
    private readonly Action<Exception> _onFailure;
    private readonly TimeProvider _timeProvider;
    private readonly object _gate = new();
    private ITimer? _timer;
    private int _state;

    internal RedisClassicPendingOperation(
        RedisClassicPendingOperations owner,
        string requestId,
        TimeSpan timeout,
        Action onTimeout,
        Action<Exception> onFailure,
        TimeProvider timeProvider)
    {
        _owner = owner;
        RequestId = requestId;
        _timeout = timeout;
        _onTimeout = onTimeout;
        _onFailure = onFailure;
        _timeProvider = timeProvider;
    }

    internal string RequestId { get; }

    internal bool IsCompleted
    {
        get
        {
            lock (_gate)
            {
                return _state != ActiveState;
            }
        }
    }

    internal void StartTimer()
    {
        lock (_gate)
        {
            if (_state != ActiveState)
            {
                return;
            }

            _timer = _timeProvider.CreateTimer(OnTimer, null, _timeout, Timeout.InfiniteTimeSpan);
        }
    }

    internal void Complete()
    {
        CompleteOrFail(CompletedState, null, invokeCallback: false);
    }

    internal void Fail(Exception exception)
    {
        ArgumentNullException.ThrowIfNull(exception);
        CompleteOrFail(FailedState, exception, invokeCallback: true);
    }

    private void OnTimer(object? state)
    {
        CompleteOrFail(TimedOutState, null, invokeCallback: true, isTimeout: true);
    }

    private void CompleteOrFail(
        int newState,
        Exception? failure,
        bool invokeCallback,
        bool isTimeout = false)
    {
        ITimer? timer;
        lock (_gate)
        {
            if (_state != ActiveState)
            {
                return;
            }

            _state = newState;
            timer = _timer;
            _timer = null;
        }

        _owner.RemoveIfSame(RequestId, this);
        timer?.Dispose();

        if (!invokeCallback)
        {
            return;
        }

        try
        {
            if (isTimeout)
            {
                _onTimeout();
            }
            else
            {
                _onFailure(failure!);
            }
        }
        catch (Exception callbackError)
        {
            _owner.RecordCallbackError(callbackError);
        }
    }
}
