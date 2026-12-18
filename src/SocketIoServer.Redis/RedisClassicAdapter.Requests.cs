using System.Collections.Frozen;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.MsgPack;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.Redis;

/// <summary>
/// Request/response handlers and <see cref="IAdapter"/> operations for the classic
/// <c>@socket.io/redis-adapter</c> 8.x wire protocol (RequestType 0-9).
/// </summary>
public partial class RedisClassicAdapter
{
    private readonly object _pendingGate = new();
    private readonly Dictionary<string, PendingRedisRequest> _requests = new(StringComparer.Ordinal);
    private readonly Dictionary<string, PendingBroadcastAckRequest> _ackRequests = new(StringComparer.Ordinal);

    internal int PendingRequestCount
    {
        get
        {
            lock (_pendingGate)
            {
                return _requests.Count;
            }
        }
    }

    internal int PendingAckRequestCount
    {
        get
        {
            lock (_pendingGate)
            {
                return _ackRequests.Count;
            }
        }
    }

    /// <inheritdoc />
    public override async Task Broadcast(
        AdapterBroadcastPacket packet,
        BroadcastOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        var normalized = NormalizeOutboundPacket(packet);
        if (!options.IsLocal)
        {
            var payload = new MsgPayload(
                Uid,
                ToWirePacket(normalized),
                CreateRawOpts(options, includeFlags: true)).Encode();
            var channel = Channel;
            if (options.Rooms.Count == 1)
            {
                channel += options.Rooms.First() + "#";
            }

            await PublishToChannelAsync(channel, payload, cancellationToken).ConfigureAwait(false);
        }

        await base.Broadcast(normalized, options, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task BroadcastWithAck(
        AdapterBroadcastPacket packet,
        BroadcastOptions options,
        Action<int>? clientCountCallback,
        Func<object?[], Task> ack,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(ack);
        cancellationToken.ThrowIfCancellationRequested();

        var normalized = NormalizeOutboundPacket(packet);
        if (options.IsLocal)
        {
            await base
                .BroadcastWithAck(normalized, options, clientCountCallback, ack, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        var requestId = GenerateUniqueRequestId();
        var payload = RedisRequestEnvelope.Broadcast(
            Uid,
            requestId,
            ToWirePacket(normalized),
            CreateRawOpts(options, includeFlags: true)).EncodeMsgPack();
        var entry = new PendingBroadcastAckRequest(clientCountCallback, ack);
        var timeoutMs = options.TimeoutMs is int requestedTimeout
            ? (requestedTimeout > 0 ? requestedTimeout : 1)
            : _options.RequestsTimeout;
        RegisterAckRequest(requestId, entry, TimeSpan.FromMilliseconds(timeoutMs));
        try
        {
            await PublishRequestAsync(payload, cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            RemoveAckRequest(requestId);
            throw;
        }

        await base
            .BroadcastWithAck(normalized, options, clientCountCallback, ack, cancellationToken)
            .ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task<IReadOnlyList<SocketIoAdapterSocket>> FetchSockets(
        BroadcastOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        var localSockets = await base.FetchSockets(options, cancellationToken).ConfigureAwait(false);
        if (options.IsLocal)
        {
            return localSockets;
        }

        var numSub = await ServerCountAsync(cancellationToken).ConfigureAwait(false);
        if (numSub <= 1)
        {
            return localSockets;
        }

        var requestId = GenerateUniqueRequestId();
        var completion = new TaskCompletionSource<IReadOnlyList<SocketIoAdapterSocket>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var state = new PendingRedisRequest(RedisRequestType.RemoteFetch, numSub)
        {
            MsgCount = 1,
            Sockets = new List<SocketIoAdapterSocket>(localSockets),
            FetchCompletion = completion,
        };
        RegisterPendingRequest(requestId, state, TimeSpan.FromMilliseconds(_options.RequestsTimeout));
        var request = RedisRequestEnvelope.RemoteFetch(
            Uid,
            requestId,
            new RawOpts(options.Rooms.ToArray(), options.Except.ToArray(), Flags: null));
        try
        {
            await PublishRequestAsync(request.EncodeJson(), cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            TryCancelPendingRequest(requestId, state);
            ObserveFaultedTask(completion.Task);
            throw;
        }

        try
        {
            return await completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            TryCancelPendingRequest(requestId, state);
            throw;
        }
    }

    /// <inheritdoc />
    public override async Task AddSockets(
        BroadcastOptions options,
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        if (options.IsLocal)
        {
            await base.AddSockets(options, rooms, cancellationToken).ConfigureAwait(false);
            return;
        }

        var rawOpts = new RawOpts(options.Rooms.ToArray(), options.Except.ToArray(), Flags: null);
        var request = RedisRequestEnvelope.RemoteJoinModern(Uid, rawOpts, rooms);
        await PublishRequestAsync(request.EncodeJson(), cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task DelSockets(
        BroadcastOptions options,
        IReadOnlyCollection<string> rooms,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        ArgumentNullException.ThrowIfNull(rooms);
        cancellationToken.ThrowIfCancellationRequested();
        if (options.IsLocal)
        {
            await base.DelSockets(options, rooms, cancellationToken).ConfigureAwait(false);
            return;
        }

        var rawOpts = new RawOpts(options.Rooms.ToArray(), options.Except.ToArray(), Flags: null);
        var request = RedisRequestEnvelope.RemoteLeaveModern(Uid, rawOpts, rooms);
        await PublishRequestAsync(request.EncodeJson(), cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task DisconnectSockets(
        BroadcastOptions options,
        bool close,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();
        if (options.IsLocal)
        {
            await base.DisconnectSockets(options, close, cancellationToken).ConfigureAwait(false);
            return;
        }

        var rawOpts = new RawOpts(options.Rooms.ToArray(), options.Except.ToArray(), Flags: null);
        var request = RedisRequestEnvelope.RemoteDisconnectModern(Uid, rawOpts, close);
        await PublishRequestAsync(request.EncodeJson(), cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public override async Task ServerSideEmit(
        ServerSideEmitPacket packet,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        cancellationToken.ThrowIfCancellationRequested();

        var data = new object?[packet.Args.Length + 1];
        data[0] = packet.EventName;
        if (packet.Args.Length > 0)
        {
            Array.Copy(packet.Args, 0, data, 1, packet.Args.Length);
        }

        if (packet.Ack is null)
        {
            var payload = RedisRequestEnvelope.ServerSideEmit(Uid, data).EncodeJson();
            await PublishRequestAsync(payload, cancellationToken).ConfigureAwait(false);
            return;
        }

        var serverCount = await ServerCountAsync(cancellationToken).ConfigureAwait(false);
        var numSub = serverCount - 1;
        if (numSub <= 0)
        {
            await packet.Ack(SocketIoServerSideEmitResult.Succeeded()).ConfigureAwait(false);
            return;
        }

        var requestId = GenerateUniqueRequestId();
        var state = new PendingRedisRequest(RedisRequestType.ServerSideEmit, numSub)
        {
            Responses = new List<object?>(),
            Ack = packet.Ack,
        };
        RegisterPendingRequest(requestId, state, TimeSpan.FromMilliseconds(_options.RequestsTimeout));
        var request = RedisRequestEnvelope.ServerSideEmit(Uid, data, requestId);
        try
        {
            await PublishRequestAsync(request.EncodeJson(), cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            if (TryCancelPendingRequest(requestId, state))
            {
                InvokeServerSideEmitAckObserved(
                    state.Ack,
                    new SocketIoServerSideEmitResult(
                        state.Responses?.ToArray(),
                        exception.Message));
            }

            throw;
        }
    }

    /// <inheritdoc />
    public override async Task<IReadOnlySet<string>> AllRooms(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var localRooms = new HashSet<string>(base.Rooms.Keys, StringComparer.Ordinal);
        var numSub = await ServerCountAsync(cancellationToken).ConfigureAwait(false);
        if (numSub <= 1)
        {
            return localRooms;
        }

        var requestId = GenerateUniqueRequestId();
        var completion = new TaskCompletionSource<IReadOnlySet<string>>(
            TaskCreationOptions.RunContinuationsAsynchronously);
        var state = new PendingRedisRequest(RedisRequestType.AllRooms, numSub)
        {
            MsgCount = 1,
            Rooms = localRooms,
            AllRoomsCompletion = completion,
        };
        RegisterPendingRequest(requestId, state, TimeSpan.FromMilliseconds(_options.RequestsTimeout));
        var request = RedisRequestEnvelope.AllRooms(Uid, requestId);
        try
        {
            await PublishRequestAsync(request.EncodeJson(), cancellationToken).ConfigureAwait(false);
        }
        catch
        {
            TryCancelPendingRequest(requestId, state);
            ObserveFaultedTask(completion.Task);
            throw;
        }

        try
        {
            return await completion.Task.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            TryCancelPendingRequest(requestId, state);
            throw;
        }
    }

    private async Task HandleRequestCoreAsync(
        RedisRequestEnvelope request,
        string channel,
        CancellationToken cancellationToken)
    {
        switch (request.Type)
        {
            case RedisRequestType.Sockets:
                if (HasPendingRequest(request.RequestId!))
                {
                    return;
                }

                var sockets = await base
                    .Sockets(request.Rooms ?? Array.Empty<string>(), cancellationToken)
                    .ConfigureAwait(false);
                await PublishResponseAsync(
                    request,
                    RedisResponseEnvelope.SocketsResult(request.RequestId!, sockets).EncodeJson(),
                    cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.AllRooms:
                if (HasPendingRequest(request.RequestId!))
                {
                    return;
                }

                var localRooms = base.Rooms.Keys.ToArray();
                await PublishResponseAsync(
                    request,
                    RedisResponseEnvelope.AllRooms(request.RequestId!, localRooms).EncodeJson(),
                    cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.RemoteJoin:
                if (request.Opts is not null)
                {
                    await base
                        .AddSockets(
                            CreateRemoteOptions(request.Opts),
                            request.Rooms ?? Array.Empty<string>(),
                            cancellationToken)
                        .ConfigureAwait(false);
                    return;
                }

                if (request.Sid is null
                    || request.Room is null
                    || !_adapterNamespace.Sockets.TryGetValue(request.Sid, out var joinSocket))
                {
                    return;
                }

                await joinSocket.JoinAsync(new[] { request.Room }, cancellationToken).ConfigureAwait(false);
                await PublishResponseAsync(
                    request,
                    RedisResponseEnvelope.LegacyAck(request.RequestId!).EncodeJson(),
                    cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.RemoteLeave:
                if (request.Opts is not null)
                {
                    await base
                        .DelSockets(
                            CreateRemoteOptions(request.Opts),
                            request.Rooms ?? Array.Empty<string>(),
                            cancellationToken)
                        .ConfigureAwait(false);
                    return;
                }

                if (request.Sid is null
                    || request.Room is null
                    || !_adapterNamespace.Sockets.TryGetValue(request.Sid, out var leaveSocket))
                {
                    return;
                }

                await leaveSocket.LeaveAsync(new[] { request.Room }, cancellationToken).ConfigureAwait(false);
                await PublishResponseAsync(
                    request,
                    RedisResponseEnvelope.LegacyAck(request.RequestId!).EncodeJson(),
                    cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.RemoteDisconnect:
                if (request.Opts is not null)
                {
                    await base
                        .DisconnectSockets(
                            CreateRemoteOptions(request.Opts),
                            request.Close ?? false,
                            cancellationToken)
                        .ConfigureAwait(false);
                    return;
                }

                if (request.Sid is null
                    || !_adapterNamespace.Sockets.TryGetValue(request.Sid, out var disconnectSocket))
                {
                    return;
                }

                await disconnectSocket
                    .DisconnectAsync(request.Close ?? false, cancellationToken)
                    .ConfigureAwait(false);
                await PublishResponseAsync(
                    request,
                    RedisResponseEnvelope.LegacyAck(request.RequestId!).EncodeJson(),
                    cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.RemoteFetch:
                if (HasPendingRequest(request.RequestId!))
                {
                    return;
                }

                var localSockets = await base
                    .FetchSockets(CreateRemoteOptions(request.Opts!), cancellationToken)
                    .ConfigureAwait(false);
                var details = new RedisFetchSocket[localSockets.Count];
                for (var index = 0; index < localSockets.Count; index++)
                {
                    details[index] = CreateFetchSocket(localSockets[index]);
                }

                await PublishResponseAsync(
                    request,
                    RedisResponseEnvelope.FetchSockets(request.RequestId!, details).EncodeJson(),
                    cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.ServerSideEmit:
                if (string.Equals(request.Uid, Uid, StringComparison.Ordinal))
                {
                    return;
                }

                await HandleServerSideEmitRequestAsync(request, cancellationToken).ConfigureAwait(false);
                break;

            case RedisRequestType.Broadcast:
                if (string.Equals(request.Uid, Uid, StringComparison.Ordinal)
                    || HasPendingAckRequest(request.RequestId!))
                {
                    return;
                }

                await HandleBroadcastRequestAsync(request, cancellationToken).ConfigureAwait(false);
                break;
        }
    }

    private async Task HandleServerSideEmitRequestAsync(
        RedisRequestEnvelope request,
        CancellationToken cancellationToken)
    {
        var data = request.Data;
        if (data is null
            || data.Length == 0
            || data[0] is not string eventName
            || string.IsNullOrWhiteSpace(eventName))
        {
            RecordBackgroundException(
                new FormatException("Redis type6 SERVER_SIDE_EMIT request must contain a non-empty event name."));
            return;
        }

        var args = new object?[data.Length - 1];
        if (args.Length > 0)
        {
            Array.Copy(data, 1, args, 0, args.Length);
        }

        Func<object?, Task>? ack = null;
        if (request.RequestId is not null)
        {
            var requestId = request.RequestId;
            var called = 0;
            ack = async value =>
            {
                if (Interlocked.Exchange(ref called, 1) != 0)
                {
                    return;
                }

                var payload = RedisResponseEnvelope.ServerSideEmitAck(requestId, value).EncodeJson();
                // Node 8.1.0/8.3.0 always publishes type6 acknowledgements to the shared response channel.
                await PublishToChannelAsync(ResponseChannel, payload, CancellationToken.None).ConfigureAwait(false);
            };
        }

        if (_adapterNamespace is ISocketIoServerSideEmitTarget target)
        {
            await target
                .DispatchServerSideEmitAsync(eventName, args, ack, cancellationToken)
                .ConfigureAwait(false);
        }
    }

    private async Task HandleBroadcastRequestAsync(
        RedisRequestEnvelope request,
        CancellationToken cancellationToken)
    {
        var requestId = request.RequestId!;
        var packet = new AdapterBroadcastPacket(
            (SocketIoPacketType)request.Packet!.Type,
            _namespaceName,
            request.Packet.Data,
            request.Packet.Id);
        var options = CreateRemoteOptions(request.Opts!);

        void OnClientCount(int clientCount)
        {
            var payload = RedisResponseEnvelope.BroadcastClientCount(requestId, clientCount).EncodeJson();
            PublishResponseObserved(request, payload);
        }

        Task OnAck(object?[] args)
        {
            var value = args.Length > 0 ? args[0] : null;
            var payload = RedisResponseEnvelope.BroadcastAck(requestId, value).EncodeMsgPack();
            return PublishResponseAsync(request, payload, CancellationToken.None);
        }

        await base
            .BroadcastWithAck(packet, options, OnClientCount, OnAck, cancellationToken)
            .ConfigureAwait(false);
    }

    private void HandleBroadcastCore(string room, MsgPayload payload)
    {
        var packet = new AdapterBroadcastPacket(
            (SocketIoPacketType)payload.Packet.Type,
            _namespaceName,
            payload.Packet.Data,
            payload.Packet.Id);
        var options = new BroadcastOptions(payload.Opts.Rooms, payload.Opts.Except);
        Task task;
        try
        {
            task = base.Broadcast(packet, options, _closeCts.Token);
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
            return;
        }

        ObserveBackgroundTask(task);
    }

    private void HandleResponseCore(RedisResponseEnvelope response, string channel)
    {
        if (string.IsNullOrEmpty(response.RequestId))
        {
            return;
        }

        PendingBroadcastAckRequest? ackRequest = null;
        lock (_pendingGate)
        {
            if (_ackRequests.TryGetValue(response.RequestId, out var found) && !found.Removed)
            {
                ackRequest = found;
            }
        }

        if (ackRequest is not null)
        {
            switch (response.Type)
            {
                case RedisRequestType.BroadcastClientCount:
                    if (response.ClientCount is int clientCount)
                    {
                        SafeInvokeClientCount(ackRequest.ClientCountCallback, clientCount);
                    }

                    break;
                case RedisRequestType.BroadcastAck:
                    SafeInvokeAckCallback(ackRequest.Ack, new object?[] { response.Packet });
                    break;
            }

            return;
        }

        PendingRedisRequest? pending;
        lock (_pendingGate)
        {
            if (!_requests.TryGetValue(response.RequestId, out var found) || found.Completed)
            {
                return;
            }

            pending = found;
        }

        switch (pending.Type)
        {
            case RedisRequestType.Sockets:
                HandleSocketsResponse(response.RequestId, pending, response);
                break;
            case RedisRequestType.RemoteFetch:
                HandleFetchSocketsResponse(response.RequestId, pending, response);
                break;
            case RedisRequestType.AllRooms:
                HandleAllRoomsResponse(response.RequestId, pending, response);
                break;
            case RedisRequestType.ServerSideEmit:
                HandleServerSideEmitResponse(response.RequestId, pending, response);
                break;
        }
    }

    private void HandleSocketsResponse(
        string requestId,
        PendingRedisRequest pending,
        RedisResponseEnvelope response)
    {
        if (response.SocketIds is null)
        {
            return;
        }

        RedisClassicPendingOperation? operation = null;
        IReadOnlySet<string>? result = null;
        lock (_pendingGate)
        {
            if (!IsActivePendingLocked(requestId, pending))
            {
                return;
            }

            pending.MsgCount++;
            foreach (var socketId in response.SocketIds)
            {
                pending.SocketIds!.Add(socketId);
            }

            if (pending.MsgCount == pending.NumSub)
            {
                operation = CompletePendingLocked(requestId, pending);
                result = pending.SocketIds!.ToFrozenSet(StringComparer.Ordinal);
            }
        }

        if (result is not null)
        {
            operation?.Complete();
            pending.SocketsCompletion?.TrySetResult(result);
        }
    }

    private void HandleFetchSocketsResponse(
        string requestId,
        PendingRedisRequest pending,
        RedisResponseEnvelope response)
    {
        List<SocketIoAdapterSocket>? descriptors = null;
        if (response.Sockets is not null)
        {
            descriptors = new List<SocketIoAdapterSocket>(response.Sockets.Length);
            foreach (var socket in response.Sockets)
            {
                descriptors.Add(CreateRemoteAdapterSocket(socket));
            }
        }
        else if (response.Type == RedisRequestType.Sockets
                 && response.SocketIds is { Length: 0 })
        {
            descriptors = new List<SocketIoAdapterSocket>();
        }
        else
        {
            return;
        }

        RedisClassicPendingOperation? operation = null;
        IReadOnlyList<SocketIoAdapterSocket>? result = null;
        lock (_pendingGate)
        {
            if (!IsActivePendingLocked(requestId, pending))
            {
                return;
            }

            pending.MsgCount++;
            pending.Sockets!.AddRange(descriptors);
            if (pending.MsgCount == pending.NumSub)
            {
                operation = CompletePendingLocked(requestId, pending);
                result = pending.Sockets!.ToArray();
            }
        }

        if (result is not null)
        {
            operation?.Complete();
            pending.FetchCompletion?.TrySetResult(result);
        }
    }

    private void HandleAllRoomsResponse(
        string requestId,
        PendingRedisRequest pending,
        RedisResponseEnvelope response)
    {
        if (response.Rooms is null)
        {
            return;
        }

        RedisClassicPendingOperation? operation = null;
        IReadOnlySet<string>? result = null;
        lock (_pendingGate)
        {
            if (!IsActivePendingLocked(requestId, pending))
            {
                return;
            }

            pending.MsgCount++;
            foreach (var room in response.Rooms)
            {
                pending.Rooms!.Add(room);
            }

            if (pending.MsgCount == pending.NumSub)
            {
                operation = CompletePendingLocked(requestId, pending);
                result = new HashSet<string>(pending.Rooms!, StringComparer.Ordinal);
            }
        }

        if (result is not null)
        {
            operation?.Complete();
            pending.AllRoomsCompletion?.TrySetResult(result);
        }
    }

    private void HandleServerSideEmitResponse(
        string requestId,
        PendingRedisRequest pending,
        RedisResponseEnvelope response)
    {
        RedisClassicPendingOperation? operation = null;
        object?[]? snapshot = null;
        Func<SocketIoServerSideEmitResult, Task>? ack = null;
        lock (_pendingGate)
        {
            if (!IsActivePendingLocked(requestId, pending))
            {
                return;
            }

            pending.Responses!.Add(response.Data);
            if (pending.Responses.Count == pending.NumSub)
            {
                operation = CompletePendingLocked(requestId, pending);
                snapshot = pending.Responses.ToArray();
                ack = pending.Ack;
            }
        }

        if (snapshot is not null)
        {
            operation?.Complete();
            InvokeServerSideEmitAckObserved(ack, new SocketIoServerSideEmitResult(snapshot));
        }
    }

    private bool HasPendingRequest(string requestId)
    {
        lock (_pendingGate)
        {
            return _requests.ContainsKey(requestId);
        }
    }

    private bool HasPendingAckRequest(string requestId)
    {
        lock (_pendingGate)
        {
            return _ackRequests.ContainsKey(requestId);
        }
    }

    private string GenerateUniqueRequestId()
    {
        for (var attempt = 0; attempt < 64; attempt++)
        {
            var candidate = GenerateUid();
            lock (_pendingGate)
            {
                if (!_requests.ContainsKey(candidate)
                    && !_ackRequests.ContainsKey(candidate)
                    && !PendingOperations.TryGet(candidate, out _))
                {
                    return candidate;
                }
            }
        }

        throw new InvalidOperationException("Unable to allocate a unique Redis request id.");
    }

    private void RegisterPendingRequest(
        string requestId,
        PendingRedisRequest state,
        TimeSpan timeout)
    {
        lock (_pendingGate)
        {
            if (_requests.ContainsKey(requestId) || _ackRequests.ContainsKey(requestId))
            {
                throw new InvalidOperationException(
                    $"A pending Redis operation with requestId '{requestId}' already exists.");
            }

            _requests[requestId] = state;
        }

        try
        {
            var operation = PendingOperations.Track(
                requestId,
                timeout,
                () => OnPendingRequestTimeout(requestId, state),
                exception => OnPendingRequestFailure(requestId, state, exception));
            var dispose = false;
            lock (_pendingGate)
            {
                if (state.Completed)
                {
                    dispose = true;
                }
                else
                {
                    state.Operation = operation;
                }
            }

            if (dispose)
            {
                operation.Complete();
            }
        }
        catch
        {
            lock (_pendingGate)
            {
                if (_requests.TryGetValue(requestId, out var current) && ReferenceEquals(current, state))
                {
                    state.Completed = true;
                    _requests.Remove(requestId);
                }
            }

            throw;
        }
    }

    private bool TryCancelPendingRequest(string requestId, PendingRedisRequest state)
    {
        RedisClassicPendingOperation? operation;
        lock (_pendingGate)
        {
            if (!_requests.TryGetValue(requestId, out var current)
                || !ReferenceEquals(current, state)
                || current.Completed)
            {
                return false;
            }

            current.Completed = true;
            _requests.Remove(requestId);
            operation = current.Operation;
            current.Operation = null;
        }

        operation?.Complete();
        return true;
    }

    private bool TryTakePendingRequest(
        string requestId,
        PendingRedisRequest state,
        out RedisClassicPendingOperation? operation)
    {
        operation = null;
        lock (_pendingGate)
        {
            if (!_requests.TryGetValue(requestId, out var current)
                || !ReferenceEquals(current, state)
                || current.Completed)
            {
                return false;
            }

            current.Completed = true;
            _requests.Remove(requestId);
            operation = current.Operation;
            current.Operation = null;
            return true;
        }
    }

    private RedisClassicPendingOperation? CompletePendingLocked(string requestId, PendingRedisRequest state)
    {
        state.Completed = true;
        _requests.Remove(requestId);
        var operation = state.Operation;
        state.Operation = null;
        return operation;
    }

    private bool IsActivePendingLocked(string requestId, PendingRedisRequest state) =>
        _requests.TryGetValue(requestId, out var current)
        && ReferenceEquals(current, state)
        && !current.Completed;

    private void OnPendingRequestTimeout(string requestId, PendingRedisRequest state)
    {
        if (!TryTakePendingRequest(requestId, state, out _))
        {
            return;
        }

        switch (state.Type)
        {
            case RedisRequestType.Sockets:
                state.SocketsCompletion?.TrySetException(
                    new TimeoutException("timeout reached while waiting for sockets response"));
                break;
            case RedisRequestType.RemoteFetch:
                state.FetchCompletion?.TrySetException(
                    new TimeoutException("timeout reached while waiting for fetchSockets response"));
                break;
            case RedisRequestType.AllRooms:
                state.AllRoomsCompletion?.TrySetException(
                    new TimeoutException("timeout reached while waiting for allRooms response"));
                break;
            case RedisRequestType.ServerSideEmit:
                var responses = state.Responses?.ToArray() ?? Array.Empty<object?>();
                InvokeServerSideEmitAckObserved(
                    state.Ack,
                    new SocketIoServerSideEmitResult(
                        responses,
                        $"timeout reached: only {responses.Length} responses received out of {state.NumSub}"));
                break;
        }
    }

    private void OnPendingRequestFailure(
        string requestId,
        PendingRedisRequest state,
        Exception exception)
    {
        if (!TryTakePendingRequest(requestId, state, out _))
        {
            return;
        }

        switch (state.Type)
        {
            case RedisRequestType.Sockets:
                state.SocketsCompletion?.TrySetException(exception);
                break;
            case RedisRequestType.RemoteFetch:
                state.FetchCompletion?.TrySetException(exception);
                break;
            case RedisRequestType.AllRooms:
                state.AllRoomsCompletion?.TrySetException(exception);
                break;
            case RedisRequestType.ServerSideEmit:
                InvokeServerSideEmitAckObserved(
                    state.Ack,
                    new SocketIoServerSideEmitResult(
                        state.Responses?.ToArray(),
                        exception.Message));
                break;
        }
    }

    private void RegisterAckRequest(
        string requestId,
        PendingBroadcastAckRequest entry,
        TimeSpan timeout)
    {
        lock (_pendingGate)
        {
            if (_requests.ContainsKey(requestId) || _ackRequests.ContainsKey(requestId))
            {
                throw new InvalidOperationException(
                    $"A pending Redis operation with requestId '{requestId}' already exists.");
            }

            _ackRequests[requestId] = entry;
        }

        try
        {
            var operation = PendingOperations.Track(
                requestId,
                timeout,
                () => RemoveAckRequest(requestId),
                _ => RemoveAckRequest(requestId));
            var dispose = false;
            lock (_pendingGate)
            {
                if (entry.Removed)
                {
                    dispose = true;
                }
                else
                {
                    entry.Operation = operation;
                }
            }

            if (dispose)
            {
                operation.Complete();
            }
        }
        catch
        {
            RemoveAckRequestIfSame(requestId, entry);
            throw;
        }
    }

    private void RemoveAckRequest(string requestId)
    {
        PendingBroadcastAckRequest? entry;
        RedisClassicPendingOperation? operation;
        lock (_pendingGate)
        {
            if (!_ackRequests.TryGetValue(requestId, out entry) || entry.Removed)
            {
                return;
            }

            entry.Removed = true;
            _ackRequests.Remove(requestId);
            operation = entry.Operation;
            entry.Operation = null;
        }

        operation?.Complete();
    }

    private void RemoveAckRequestIfSame(string requestId, PendingBroadcastAckRequest entry)
    {
        RedisClassicPendingOperation? operation = null;
        lock (_pendingGate)
        {
            if (!_ackRequests.TryGetValue(requestId, out var current)
                || !ReferenceEquals(current, entry)
                || current.Removed)
            {
                return;
            }

            current.Removed = true;
            _ackRequests.Remove(requestId);
            operation = current.Operation;
            current.Operation = null;
        }

        operation?.Complete();
    }

    private AdapterBroadcastPacket NormalizeOutboundPacket(AdapterBroadcastPacket packet)
    {
        if (string.Equals(packet.Namespace, _namespaceName, StringComparison.Ordinal))
        {
            return packet;
        }

        return new AdapterBroadcastPacket(packet.Type, _namespaceName, packet.Data, packet.Id);
    }

    private static BroadcastPacket ToWirePacket(AdapterBroadcastPacket packet) =>
        new((int)packet.Type, packet.Data, packet.Namespace, packet.Id);

    private static RawOpts CreateRawOpts(BroadcastOptions options, bool includeFlags)
    {
        return new RawOpts(
            options.Rooms.ToArray(),
            options.Except.ToArray(),
            includeFlags ? BuildWireFlags(options.Flags) : null);
    }

    private static Dictionary<string, object?>? BuildWireFlags(BroadcastFlags? flags)
    {
        if (flags is null)
        {
            return null;
        }

        var map = new Dictionary<string, object?>(StringComparer.Ordinal);
        if (flags.IsCompressSpecified)
        {
            map["compress"] = flags.Compress;
        }

        if (flags.IsVolatileSpecified)
        {
            map["volatile"] = flags.Volatile;
        }

        if (flags.IsLocalSpecified)
        {
            map["local"] = flags.Local;
        }

        if (flags.IsBroadcastSpecified)
        {
            map["broadcast"] = flags.Broadcast;
        }

        if (flags.IsBinarySpecified)
        {
            map["binary"] = flags.Binary;
        }

        if (flags.IsTimeoutSpecified && flags.Timeout is int timeout)
        {
            map["timeout"] = timeout;
        }

        return map;
    }

    private static BroadcastOptions CreateRemoteOptions(RawOpts opts) =>
        new(opts.Rooms, opts.Except, flags: null);

    private static RedisFetchSocket CreateFetchSocket(SocketIoAdapterSocket socket)
    {
        return new RedisFetchSocket(
            socket.Id,
            RedisHandshakeDetail.FromHandshake(socket.Handshake),
            socket.Rooms.ToArray(),
            ProtocolValue.FromJsonObject(socket.Data));
    }

    private static SocketIoAdapterSocket CreateRemoteAdapterSocket(RedisFetchSocket socket)
    {
        return new SocketIoAdapterSocket
        {
            Id = socket.Id,
            Handshake = socket.Handshake.ToHandshake(),
            Rooms = socket.Rooms.ToFrozenSet(StringComparer.Ordinal),
            Data = ProtocolValue.ToJsonObject(socket.Data),
            IsLocal = false,
        };
    }

    private void PublishResponseObserved(RedisRequestEnvelope request, byte[] payload)
    {
        Task task;
        try
        {
            task = PublishResponseAsync(request, payload, CancellationToken.None);
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
            return;
        }

        ObserveBackgroundTask(task);
    }

    private void SafeInvokeClientCount(Action<int>? callback, int clientCount)
    {
        if (callback is null)
        {
            return;
        }

        try
        {
            callback(clientCount);
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private void SafeInvokeAckCallback(Func<object?[], Task>? callback, object?[] args)
    {
        if (callback is null)
        {
            return;
        }

        Task task;
        try
        {
            task = callback(args) ?? Task.CompletedTask;
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
            return;
        }

        ObserveBackgroundTask(task);
    }

    private void InvokeServerSideEmitAckObserved(
        Func<SocketIoServerSideEmitResult, Task>? callback,
        SocketIoServerSideEmitResult result)
    {
        if (callback is null)
        {
            return;
        }

        Task task;
        try
        {
            task = callback(result) ?? Task.CompletedTask;
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
            return;
        }

        ObserveBackgroundTask(task);
    }

    private void ObserveBackgroundTask(Task task)
    {
        if (task.IsCompletedSuccessfully)
        {
            return;
        }

        if (task.IsFaulted)
        {
            RecordBackgroundException(
                task.Exception?.GetBaseException()
                ?? new InvalidOperationException("Redis adapter background task faulted."));
            return;
        }

        _ = ObserveBackgroundTaskAsync(task);
    }

    private async Task ObserveBackgroundTaskAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_closeCts.IsCancellationRequested)
        {
        }
        catch (Exception exception)
        {
            RecordBackgroundException(exception);
        }
    }

    private static void ObserveFaultedTask(Task task)
    {
        if (task.IsFaulted)
        {
            _ = task.Exception;
        }
    }

    private sealed class PendingRedisRequest
    {
        public PendingRedisRequest(RedisRequestType type, int numSub)
        {
            Type = type;
            NumSub = numSub;
        }

        public RedisRequestType Type { get; }

        public int NumSub { get; }

        public int MsgCount { get; set; }

        public HashSet<string>? Rooms { get; set; }

        public HashSet<string>? SocketIds { get; set; }

        public List<SocketIoAdapterSocket>? Sockets { get; set; }

        public List<object?>? Responses { get; set; }

        public TaskCompletionSource<IReadOnlySet<string>>? AllRoomsCompletion { get; set; }

        public TaskCompletionSource<IReadOnlySet<string>>? SocketsCompletion { get; set; }

        public TaskCompletionSource<IReadOnlyList<SocketIoAdapterSocket>>? FetchCompletion { get; set; }

        public Func<SocketIoServerSideEmitResult, Task>? Ack { get; set; }

        public RedisClassicPendingOperation? Operation { get; set; }

        public bool Completed { get; set; }
    }

    private sealed class PendingBroadcastAckRequest
    {
        public PendingBroadcastAckRequest(Action<int>? clientCountCallback, Func<object?[], Task> ack)
        {
            ClientCountCallback = clientCountCallback;
            Ack = ack;
        }

        public Action<int>? ClientCountCallback { get; }

        public Func<object?[], Task> Ack { get; }

        public RedisClassicPendingOperation? Operation { get; set; }

        public bool Removed { get; set; }
    }
}
