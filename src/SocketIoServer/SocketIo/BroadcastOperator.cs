using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;

namespace SocketIo.Protocol.SocketIo;

/// <summary>
/// Internal seam allowing local sockets and operators to share one acknowledgement id sequence per
/// namespace, matching Node Socket.IO's namespace-level <c>_ids</c> counter.
/// </summary>
internal interface IAdapterAckIdAllocator
{
    int NextAckId();
}

/// <summary>
/// Internal seam used by broadcast operators to drop local pending broadcast acknowledgements when
/// an operation times out or is cancelled.
/// </summary>
internal interface IBroadcastAckCleaner
{
    void RemoveBroadcastAck(int ackId);
}

/// <summary>
/// Immutable Socket.IO broadcast operator matching Node Socket.IO 4.8.4
/// <c>BroadcastOperator</c>: room targeting, exclusions, local/timeout flags, emit boolean return,
/// broadcast acknowledgement aggregation and timeout cleanup, socket fetching and disconnection.
/// </summary>
public partial class BroadcastOperator : IBroadcastOperator
{
    private static readonly IReadOnlySet<string> EmptyRooms =
        new HashSet<string>(StringComparer.Ordinal);

    private readonly IAdapter _adapter;
    private readonly IAdapterNamespace? _namespaceView;
    private readonly IAdapterAckIdAllocator _ackIds;
    private readonly string _namespaceName;
    private readonly IReadOnlySet<string> _rooms;
    private readonly IReadOnlySet<string> _exceptRooms;
    private readonly BroadcastFlags _flags;

    /// <summary>Creates a broadcast operator over an adapter.</summary>
    /// <param name="adapter">Namespace adapter used for all operations.</param>
    /// <param name="rooms">Initial target rooms; an empty set targets all sockets.</param>
    /// <param name="exceptRooms">Initial excluded rooms (or socket ids).</param>
    /// <param name="flags">Initial broadcast flags.</param>
    public BroadcastOperator(
        IAdapter adapter,
        IReadOnlyCollection<string>? rooms = null,
        IReadOnlyCollection<string>? exceptRooms = null,
        BroadcastFlags? flags = null)
    {
        _adapter = adapter ?? throw new ArgumentNullException(nameof(adapter));
        if (adapter is InMemoryAdapter inMemory)
        {
            _namespaceView = inMemory.NamespaceView;
            _namespaceName = _namespaceView.Name;
            _ackIds = _namespaceView as IAdapterAckIdAllocator ?? new StandaloneAckIdAllocator();
        }
        else
        {
            _namespaceName = "/";
            _ackIds = new StandaloneAckIdAllocator();
        }

        _rooms = NormalizeRoomSet(rooms, nameof(rooms));
        _exceptRooms = NormalizeRoomSet(exceptRooms, nameof(exceptRooms));
        _flags = CopyFlags(flags);
    }

    internal BroadcastOperator(
        IAdapter adapter,
        IAdapterNamespace? namespaceView,
        IAdapterAckIdAllocator? ackIds,
        string namespaceName,
        HashSet<string> rooms,
        HashSet<string> exceptRooms,
        BroadcastFlags flags)
    {
        _adapter = adapter;
        _namespaceView = namespaceView;
        _ackIds = ackIds ?? new StandaloneAckIdAllocator();
        _namespaceName = string.IsNullOrEmpty(namespaceName) ? "/" : namespaceName;
        _rooms = new HashSet<string>(rooms, StringComparer.Ordinal);
        _exceptRooms = new HashSet<string>(exceptRooms, StringComparer.Ordinal);
        _flags = CopyFlags(flags);
    }

    /// <inheritdoc />
    public IBroadcastOperator To(string room)
    {
        ArgumentNullException.ThrowIfNull(room);
        var rooms = new HashSet<string>(_rooms, StringComparer.Ordinal) { room };
        return Clone(rooms, _exceptRooms);
    }

    /// <inheritdoc />
    public IBroadcastOperator To(IReadOnlyCollection<string> rooms)
    {
        var target = new HashSet<string>(_rooms, StringComparer.Ordinal);
        AddRooms(target, rooms, nameof(rooms));
        return Clone(target, _exceptRooms);
    }

    /// <inheritdoc />
    public IBroadcastOperator In(string room) => To(room);

    /// <inheritdoc />
    public IBroadcastOperator In(IReadOnlyCollection<string> rooms) => To(rooms);

    /// <inheritdoc />
    public IBroadcastOperator Except(string room)
    {
        ArgumentNullException.ThrowIfNull(room);
        var exceptRooms = new HashSet<string>(_exceptRooms, StringComparer.Ordinal) { room };
        return Clone(_rooms, exceptRooms);
    }

    /// <inheritdoc />
    public IBroadcastOperator Except(IReadOnlyCollection<string> rooms)
    {
        var exceptRooms = new HashSet<string>(_exceptRooms, StringComparer.Ordinal);
        AddRooms(exceptRooms, rooms, nameof(rooms));
        return Clone(_rooms, exceptRooms);
    }

    /// <inheritdoc />
    public IBroadcastOperator Local() =>
        Clone(_rooms, _exceptRooms, CopyFlags(_flags, local: true));

    /// <inheritdoc />
    public IBroadcastOperator Timeout(int timeoutMs)
    {
        if (timeoutMs < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeoutMs),
                timeoutMs,
                "timeoutMs must be zero or a positive number of milliseconds.");
        }

        return Clone(_rooms, _exceptRooms, CopyFlags(_flags, timeout: timeoutMs));
    }

    /// <inheritdoc />
    public async Task<bool> EmitAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default)
    {
        SocketIoSocket.ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();

        var packet = new AdapterBroadcastPacket(
            SocketIoPacketType.Event,
            _namespaceName,
            BuildEventData(eventName, args),
            null);
        await _adapter.Broadcast(packet, BuildOptions(), cancellationToken).ConfigureAwait(false);
        return true;
    }

    /// <inheritdoc />
    public async Task<SocketIoBroadcastAckResult> EmitWithAckAsync(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default)
    {
        SocketIoSocket.ValidateEmitEventName(eventName);
        cancellationToken.ThrowIfCancellationRequested();

        var packetId = AllocateAckId();
        var packet = new AdapterBroadcastPacket(
            SocketIoPacketType.Event,
            _namespaceName,
            BuildEventData(eventName, args),
            packetId);
        var options = BuildOptions();
        var timeProvider = _adapter.TimeProvider;

        var completion = new TaskCompletionSource<SocketIoBroadcastAckResult>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var gate = new object();
        var responses = new List<object?[]>();
        var expectedClientCount = 0;
        var actualServerCount = 0;
        var expectedServerCount = -1;
        var finished = false;
        ITimer? timer = null;

        void TryCompleteSuccess()
        {
            object?[][]? snapshot = null;
            ITimer? timerToDispose = null;
            lock (gate)
            {
                if (finished || expectedServerCount != actualServerCount
                    || responses.Count != expectedClientCount)
                {
                    return;
                }

                finished = true;
                snapshot = responses.ToArray();
                timerToDispose = timer;
                timer = null;
            }

            DisposeTimer(timerToDispose);
            completion.TrySetResult(SocketIoBroadcastAckResult.FromResponses(snapshot));
        }

        void OnClientCount(int clientCount)
        {
            lock (gate)
            {
                if (finished)
                {
                    return;
                }

                expectedClientCount += clientCount;
                actualServerCount++;
            }

            TryCompleteSuccess();
        }

        Task OnAck(object?[] response)
        {
            lock (gate)
            {
                if (finished)
                {
                    return Task.CompletedTask;
                }

                responses.Add(response ?? Array.Empty<object?>());
            }

            TryCompleteSuccess();
            return Task.CompletedTask;
        }

        void OnTimeout()
        {
            object?[][] snapshot;
            ITimer? timerToDispose;
            lock (gate)
            {
                if (finished)
                {
                    return;
                }

                finished = true;
                snapshot = responses.ToArray();
                timerToDispose = timer;
                timer = null;
            }

            DisposeTimer(timerToDispose);
            CleanupBroadcastAck(packetId);
            (_namespaceView as SocketIoNamespace)?.Options.Diagnostics.AckTimeout("broadcast");
            completion.TrySetResult(
                SocketIoBroadcastAckResult.Timeout(snapshot, "operation has timed out"));
        }

        void FailWith(Exception error)
        {
            ITimer? timerToDispose;
            lock (gate)
            {
                if (finished)
                {
                    return;
                }

                finished = true;
                timerToDispose = timer;
                timer = null;
            }

            DisposeTimer(timerToDispose);
            CleanupBroadcastAck(packetId);
            completion.TrySetException(error);
        }

        if (_flags.Timeout is int timeoutMs)
        {
            ITimer created;
            try
            {
                created = timeProvider.CreateTimer(
                    static state => ((Action)state!).Invoke(),
                    (Action)OnTimeout,
                    TimeSpan.FromMilliseconds(timeoutMs),
                    System.Threading.Timeout.InfiniteTimeSpan);
            }
            catch (Exception exception)
            {
                FailWith(exception);
                return await completion.Task
                    .WaitAsync(cancellationToken)
                    .ConfigureAwait(false);
            }

            lock (gate)
            {
                if (finished)
                {
                    DisposeTimer(created);
                }
                else
                {
                    timer = created;
                }
            }
        }

        async Task ObserveBroadcastTask(Task task)
        {
            try
            {
                await task.ConfigureAwait(false);
            }
            catch (Exception exception)
            {
                FailWith(exception);
            }
        }

        async Task ObserveServerCountTask(Task<int> task)
        {
            try
            {
                var count = await task.ConfigureAwait(false);
                lock (gate)
                {
                    if (finished)
                    {
                        return;
                    }

                    expectedServerCount = count;
                }

                TryCompleteSuccess();
            }
            catch (Exception exception)
            {
                FailWith(exception);
            }
        }

        Task broadcastTask;
        try
        {
            broadcastTask = _adapter.BroadcastWithAck(
                packet,
                options,
                OnClientCount,
                OnAck,
                cancellationToken);
        }
        catch (Exception exception)
        {
            FailWith(exception);
            return await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        Task<int> serverCountTask;
        try
        {
            serverCountTask = _adapter.ServerCountAsync(cancellationToken);
        }
        catch (Exception exception)
        {
            FailWith(exception);
            return await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }

        _ = ObserveBroadcastTask(broadcastTask);
        _ = ObserveServerCountTask(serverCountTask);

        try
        {
            return await completion.Task
                .WaitAsync(cancellationToken)
                .ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            FailWith(new OperationCanceledException(cancellationToken));
            throw;
        }
    }

    /// <inheritdoc />
    public Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var options = BuildOptions();
        var fetchTask = _adapter.FetchSockets(options, cancellationToken);
        if (_flags.Timeout is int timeoutMs)
        {
            return FetchSocketsWithTimeoutAsync(fetchTask, timeoutMs, cancellationToken);
        }

        return WrapFetchTaskAsync(fetchTask);
    }

    /// <inheritdoc />
    public async Task DisconnectSocketsAsync(
        bool close = false,
        CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await _adapter.DisconnectSockets(BuildOptions(), close, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task SocketsJoinAsync(string room, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(room);
        return SocketsJoinAsync(new[] { room }, cancellationToken);
    }

    /// <inheritdoc />
    public async Task SocketsJoinAsync(
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        await _adapter.AddSockets(BuildOptions(), rooms, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task SocketsLeaveAsync(string room, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(room);
        return SocketsLeaveAsync(new[] { room }, cancellationToken);
    }

    /// <inheritdoc />
    public async Task SocketsLeaveAsync(
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        await _adapter.DelSockets(BuildOptions(), rooms, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task<SocketIoBroadcastAckResult> emitWithAck(
        string eventName,
        object?[] args,
        CancellationToken cancellationToken = default) =>
        EmitWithAckAsync(eventName, args, cancellationToken);

    private async Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsWithTimeoutAsync(
        Task<IReadOnlyList<SocketIoAdapterSocket>> fetchTask,
        int timeoutMs,
        CancellationToken cancellationToken)
    {
        var descriptors = await WithTimeoutAsync(
            fetchTask,
            timeoutMs,
            _adapter.TimeProvider,
            cancellationToken).ConfigureAwait(false);
        return WrapSockets(descriptors);
    }

    private async Task<IReadOnlyList<ISocketIoRemoteSocket>> WrapFetchTaskAsync(
        Task<IReadOnlyList<SocketIoAdapterSocket>> fetchTask)
    {
        var descriptors = await fetchTask.ConfigureAwait(false);
        return WrapSockets(descriptors);
    }

    private IReadOnlyList<ISocketIoRemoteSocket> WrapSockets(
        IReadOnlyList<SocketIoAdapterSocket> descriptors)
    {
        if (descriptors.Count == 0)
        {
            return Array.Empty<ISocketIoRemoteSocket>();
        }

        var result = new List<ISocketIoRemoteSocket>(descriptors.Count);
        foreach (var descriptor in descriptors)
        {
            if (descriptor.IsLocal
                && _namespaceView is not null
                && _namespaceView.Sockets.TryGetValue(descriptor.Id, out var local)
                && local is ISocketIoRemoteSocket localSocket)
            {
                result.Add(localSocket);
                continue;
            }

            result.Add(new RemoteSocket(_adapter, descriptor));
        }

        return result;
    }

    private BroadcastOperator Clone(
        IReadOnlySet<string> rooms,
        IReadOnlySet<string> exceptRooms,
        BroadcastFlags? flags = null)
    {
        return new BroadcastOperator(
            _adapter,
            _namespaceView,
            _ackIds,
            _namespaceName,
            new HashSet<string>(rooms, StringComparer.Ordinal),
            new HashSet<string>(exceptRooms, StringComparer.Ordinal),
            flags ?? _flags);
    }

    private BroadcastOptions BuildOptions() => new(_rooms, _exceptRooms, _flags);

    private int AllocateAckId() => _ackIds.NextAckId();

    private void CleanupBroadcastAck(int packetId)
    {
        if (_namespaceView is null)
        {
            return;
        }

        foreach (var socket in _namespaceView.Sockets.Values)
        {
            if (socket is not IBroadcastAckCleaner cleaner)
            {
                continue;
            }

            try
            {
                cleaner.RemoveBroadcastAck(packetId);
            }
            catch (Exception)
            {
                // Cleanup is best-effort for all matching local sockets.
            }
        }
    }

    private static object?[] BuildEventData(string eventName, object?[]? args)
    {
        args ??= Array.Empty<object?>();
        var data = new object?[args.Length + 1];
        data[0] = eventName;
        if (args.Length > 0)
        {
            Array.Copy(args, 0, data, 1, args.Length);
        }

        return data;
    }

    private static HashSet<string> NormalizeRoomSet(
        IReadOnlyCollection<string>? rooms,
        string paramName)
    {
        var result = new HashSet<string>(StringComparer.Ordinal);
        if (rooms is not null)
        {
            AddRooms(result, rooms, paramName);
        }

        return result;
    }

    private static void AddRooms(
        HashSet<string> target,
        IReadOnlyCollection<string>? rooms,
        string paramName)
    {
        if (rooms is null)
        {
            throw new ArgumentNullException(paramName);
        }

        foreach (var room in rooms)
        {
            if (room is null)
            {
                throw new ArgumentException("Room names must not be null.", paramName);
            }

            target.Add(room);
        }
    }

    private static BroadcastFlags CopyFlags(
        BroadcastFlags? flags,
        bool? local = null,
        int? timeout = null)
    {
        return (flags ?? new BroadcastFlags()).CloneWith(local, timeout);
    }

    private static void DisposeTimer(ITimer? timer)
    {
        if (timer is null)
        {
            return;
        }

        try
        {
            timer.Dispose();
        }
        catch (ObjectDisposedException)
        {
        }
    }

    internal static async Task<T> WithTimeoutAsync<T>(
        Task<T> operation,
        int timeoutMs,
        TimeProvider timeProvider,
        CancellationToken cancellationToken)
    {
        ArgumentNullException.ThrowIfNull(operation);
        ArgumentNullException.ThrowIfNull(timeProvider);
        if (timeoutMs < 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(timeoutMs),
                timeoutMs,
                "timeoutMs must be zero or a positive number of milliseconds.");
        }

        cancellationToken.ThrowIfCancellationRequested();
        if (operation.IsCompleted)
        {
            return await operation.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        var timeoutCompletion = new TaskCompletionSource<object?>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        using var timer = timeProvider.CreateTimer(
            static state => ((TaskCompletionSource<object?>)state!).TrySetResult(null),
            timeoutCompletion,
            TimeSpan.FromMilliseconds(timeoutMs),
            System.Threading.Timeout.InfiniteTimeSpan);

        var completed = await Task.WhenAny(operation, timeoutCompletion.Task)
            .WaitAsync(cancellationToken)
            .ConfigureAwait(false);
        if (ReferenceEquals(completed, timeoutCompletion.Task))
        {
            _ = operation.ContinueWith(
                static task => _ = task.Exception,
                CancellationToken.None,
                TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default);
            throw new TimeoutException("timeout reached while waiting for fetchSockets response");
        }

        return await operation.ConfigureAwait(false);
    }

    private sealed class StandaloneAckIdAllocator : IAdapterAckIdAllocator
    {
        private int _nextAckId = 1_000_000_000;

        public int NextAckId() => Interlocked.Increment(ref _nextAckId) - 1;
    }
}
