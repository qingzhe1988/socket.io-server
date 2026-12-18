namespace Queeny.Registry.Protocol.Tests.EngineIo;

/// <summary>
/// Hand-rolled deterministic <see cref="TimeProvider"/> for heartbeat/state-machine tests.
/// Timers fire synchronously when <see cref="Advance"/> moves the clock past their due time,
/// ordered by due time then creation order, matching Node's fake clock used by the probes.
/// </summary>
internal sealed class ManualTimeProvider : TimeProvider
{
    private static readonly TimeSpan Infinite = Timeout.InfiniteTimeSpan;

    private readonly object _gate = new();
    private readonly List<ManualTimer> _timers = new();
    private readonly DateTimeOffset _start;
    private DateTimeOffset _now;
    private long _nextId;

    public ManualTimeProvider(DateTimeOffset? start = null)
    {
        _start = start ?? new DateTimeOffset(2026, 1, 1, 0, 0, 0, TimeSpan.Zero);
        _now = _start;
    }

    public DateTimeOffset Start => _start;

    public DateTimeOffset Now
    {
        get
        {
            lock (_gate)
            {
                return _now;
            }
        }
    }

    public DateTimeOffset? NextDue
    {
        get
        {
            lock (_gate)
            {
                DateTimeOffset? next = null;
                foreach (var timer in _timers)
                {
                    if (timer.IsDisposed || timer.Due is not { } due)
                    {
                        continue;
                    }

                    if (next is null || due < next)
                    {
                        next = due;
                    }
                }

                return next;
            }
        }
    }

    public int ActiveTimerCount
    {
        get
        {
            lock (_gate)
            {
                return _timers.Count(timer => !timer.IsDisposed && timer.Due.HasValue);
            }
        }
    }

    public long NowOffsetMs => (long)(Now - _start).TotalMilliseconds;

    public override DateTimeOffset GetUtcNow() => Now;

    public override ITimer CreateTimer(TimerCallback callback, object? state, TimeSpan dueTime, TimeSpan period)
    {
        ArgumentNullException.ThrowIfNull(callback);

        lock (_gate)
        {
            var timer = new ManualTimer(this, callback, state, _nextId++);
            timer.Configure(dueTime, period);
            _timers.Add(timer);
            return timer;
        }
    }

    public void AdvanceMilliseconds(long milliseconds) => Advance(TimeSpan.FromMilliseconds(milliseconds));

    public void Advance(TimeSpan duration)
    {
        if (duration < TimeSpan.Zero)
        {
            throw new ArgumentOutOfRangeException(nameof(duration), duration, "Time cannot move backwards.");
        }

        DateTimeOffset target;
        lock (_gate)
        {
            target = _now + duration;
        }

        while (true)
        {
            ManualTimer? next = null;
            DateTimeOffset nextDue = default;

            lock (_gate)
            {
                foreach (var timer in _timers)
                {
                    if (timer.IsDisposed || timer.Due is not { } due || due > target)
                    {
                        continue;
                    }

                    if (next is null
                        || due < nextDue
                        || (due == nextDue && timer.Id < next.Id))
                    {
                        next = timer;
                        nextDue = due;
                    }
                }

                if (next is null)
                {
                    _now = target;
                    break;
                }

                _now = nextDue;
                next.ConsumeLocked();
            }

            next.Invoke();
        }
    }

    private sealed class ManualTimer : ITimer
    {
        private readonly ManualTimeProvider _provider;
        private readonly TimerCallback _callback;
        private readonly object? _state;

        public ManualTimer(ManualTimeProvider provider, TimerCallback callback, object? state, long id)
        {
            _provider = provider;
            _callback = callback;
            _state = state;
            Id = id;
        }

        public long Id { get; }

        public bool IsDisposed { get; private set; }

        public DateTimeOffset? Due { get; private set; }

        private TimeSpan? Period { get; set; }

        public bool Change(TimeSpan dueTime, TimeSpan period)
        {
            lock (_provider._gate)
            {
                if (IsDisposed)
                {
                    return false;
                }

                Configure(dueTime, period);
                return true;
            }
        }

        public void Dispose()
        {
            lock (_provider._gate)
            {
                if (IsDisposed)
                {
                    return;
                }

                IsDisposed = true;
                Due = null;
                _provider._timers.Remove(this);
            }
        }

        public ValueTask DisposeAsync()
        {
            Dispose();
            return ValueTask.CompletedTask;
        }

        public void Configure(TimeSpan dueTime, TimeSpan period)
        {
            if (dueTime < Infinite)
            {
                throw new ArgumentOutOfRangeException(nameof(dueTime), dueTime, "Invalid timer due time.");
            }

            if (period != Infinite && period <= TimeSpan.Zero)
            {
                throw new ArgumentOutOfRangeException(nameof(period), period, "Invalid timer period.");
            }

            Period = period == Infinite ? null : period;
            Due = dueTime == Infinite ? null : _provider._now + dueTime;
        }

        public void ConsumeLocked()
        {
            Due = Period is { } period ? _provider._now + period : null;
        }

        public void Invoke()
        {
            _callback(_state);
        }
    }
}
