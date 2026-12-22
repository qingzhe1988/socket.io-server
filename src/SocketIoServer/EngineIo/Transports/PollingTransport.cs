// Engine.IO HTTP long-polling transport: queues, limits, timeouts and Node-compatible headers.
using System.Globalization;
using System.Text;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 HTTP long-polling transport matching Node Engine.IO 6.6.13
/// <c>build/transports/polling.js</c> behavior: one pending GET long-poll, one active POST body,
/// polling payload framing (separator + base64 binary), <c>maxHttpBufferSize</c> / <c>maxBufferedChunks</c>
/// limits, <c>httpRequestBodyTimeout</c>, request cancellation cleanup, close/noop handling and response
/// headers (<c>text/plain; charset=UTF-8</c>, <c>text/html</c>, <c>cache-control: no-store</c>).
/// </summary>
/// <remarks>
/// <para>
/// The transport implements <see cref="IEngineIoConnectionTransport"/> so an
/// <see cref="EngineIoConnection"/> can queue open/ping/close/message packets through
/// <see cref="SendPacketAsync"/>. Packets queued while no GET is waiting are flushed in order on the next
/// GET. Inbound POST packets are fed into <see cref="Connection"/> when attached.
/// </para>
/// <para>
/// All timing uses <see cref="SocketIoServerOptions.TimeProvider"/>; no wall-clock timers or thread blocking
/// are used. Requests whose URL does not match the configured Engine.IO path return
/// <see langword="null"/> from <see cref="HandleRequestAsync"/> without consuming state or applying CORS.
/// HTTP compression is accepted as a documented no-op per project scope: responses are never compressed and
/// no <c>Content-Encoding</c> header is emitted regardless of <see cref="SocketIoServerOptions.HttpCompression"/>.
/// </para>
/// </remarks>
public sealed class PollingTransport : IEngineIoConnectionTransport, IAsyncDisposable
{
    /// <summary>Engine.IO transport name (<c>polling</c>).</summary>
    public const string TransportName = "polling";

    private const int BodyReadBufferSize = 16 * 1024;

    private readonly object _gate = new();
    private readonly SocketIoServerOptions _options;
    private readonly List<EngineIoPacket> _buffered = new();
    private readonly HashSet<PostOperation> _processingPosts = new();
    private PendingGet? _pendingGet;
    private PostOperation? _activePost;
    private bool _closed;
    private bool _closeFlushPending;
    private int _closePhase;
    private EngineIoConnection? _connection;

    /// <summary>Creates a polling transport using the supplied server options.</summary>
    /// <param name="options">Server options (path, limits, timeouts, CORS, time source).</param>
    public PollingTransport(SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    /// <summary>Server options used by this transport.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Engine.IO transport name (<c>polling</c>).</summary>
    public string Name => TransportName;

    /// <summary>
    /// Session connection receiving inbound POST packets and transport errors. The owner attaches the
    /// connection after constructing it with this transport.
    /// </summary>
    public EngineIoConnection? Connection
    {
        get => Volatile.Read(ref _connection);
        set => Volatile.Write(ref _connection, value);
    }

    /// <summary>Whether a GET long-poll request is currently waiting for outbound data.</summary>
    public bool IsWritable
    {
        get
        {
            lock (_gate)
            {
                return _pendingGet is not null;
            }
        }
    }

    /// <summary>Whether the transport was closed (server close, transport error or client close packet).</summary>
    public bool IsClosed
    {
        get
        {
            lock (_gate)
            {
                return _closed;
            }
        }
    }

    internal bool HasPendingCloseFlush
    {
        get
        {
            lock (_gate)
            {
                return _closeFlushPending;
            }
        }
    }

    /// <summary>
    /// Handles one Engine.IO HTTP request for this polling session. Returns <see langword="null"/> when the
    /// request path does not target the configured Engine.IO path (the caller must pass it through untouched).
    /// </summary>
    /// <param name="request">Host-agnostic request.</param>
    /// <param name="cancellationToken">Caller cancellation token.</param>
    /// <returns>The HTTP response, or <see langword="null"/> for non-matching routes.</returns>
    public Task<EngineIoHttpResponse?> HandleRequestAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!EngineIoPathMatcher.Matches(request, _options))
        {
            return Task.FromResult<EngineIoHttpResponse?>(null);
        }

        if (string.Equals(request.Method, "GET", StringComparison.Ordinal))
        {
            return HandleGetCoreAsync(request, cancellationToken);
        }

        if (string.Equals(request.Method, "POST", StringComparison.Ordinal))
        {
            return HandlePostCoreAsync(request, cancellationToken);
        }

        return Task.FromResult<EngineIoHttpResponse?>(CreateEmptyResponse(500, request));
    }

    /// <summary>
    /// Encodes and queues a packet for the next pending GET, flushing immediately when a poll request is
    /// already waiting. Packets queued without a pending GET are preserved in send order.
    /// </summary>
    /// <param name="packet">Packet to send.</param>
    /// <param name="cancellationToken">Unused; present for the transport seam.</param>
    public Task SendPacketAsync(EngineIoPacket packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);

        PendingGet? pending = null;
        EngineIoHttpResponse? response = null;

        lock (_gate)
        {
            if (_closed)
            {
                return Task.CompletedTask;
            }

            if (_pendingGet is not null)
            {
                pending = _pendingGet;
                _pendingGet = null;
                _buffered.Add(packet);
                var packets = TakeBufferedLocked();
                response = CreatePayloadResponse(packets, pending.Request);
            }
            else
            {
                _buffered.Add(packet);
            }
        }

        pending?.Completion.TrySetResult(response!);
        return Task.CompletedTask;
    }

    /// <summary>
    /// Closes the polling transport following Node <c>Polling.doClose</c>/<c>onClose</c> semantics: a pending
    /// GET is flushed with a <c>noop</c> packet (<c>"6"</c>), an in-flight request body is aborted with a
    /// <c>400</c> response, buffered packets are dropped and later requests return <c>400</c>.
    /// </summary>
    /// <param name="cancellationToken">Unused; present for the transport seam.</param>
    public Task CloseAsync(CancellationToken cancellationToken = default) =>
        CloseCoreAsync(discard: true);

    internal Task CloseAsync(bool discard, CancellationToken cancellationToken = default) =>
        CloseCoreAsync(discard);

    private Task CloseCoreAsync(bool discard)
    {
        PendingGet? pending;
        PendingGet? pendingToFlush = null;
        PostOperation? activePost;
        List<PostOperation>? processing = null;

        lock (_gate)
        {
            if (_closed)
            {
                if (discard && _closeFlushPending)
                {
                    _closeFlushPending = false;
                    _closePhase = 0;
                    _buffered.Clear();
                }

                return Task.CompletedTask;
            }

            _closed = true;
            pending = _pendingGet;
            _pendingGet = null;
            activePost = _activePost;
            if (_processingPosts.Count > 0)
            {
                processing = new List<PostOperation>(_processingPosts);
                _processingPosts.Clear();
            }

            if (discard)
            {
                _closeFlushPending = false;
                _closePhase = 0;
                _buffered.Clear();
            }
            else if (pending is not null)
            {
                pendingToFlush = pending;
                pending = null;
                if (_buffered.Count > 0)
                {
                    _closeFlushPending = true;
                    _closePhase = 2;
                }
                else
                {
                    _closeFlushPending = false;
                    _closePhase = 0;
                }
            }
            else
            {
                _closeFlushPending = true;
                _closePhase = _buffered.Count > 0 ? 1 : 2;
            }
        }

        if (activePost is not null)
        {
            AbortPost(activePost, new PostAbort(400, null, TriggerError: false));
        }

        if (processing is not null)
        {
            foreach (var operation in processing)
            {
                CancelProcessing(operation);
            }
        }

        if (pendingToFlush is not null)
        {
            List<EngineIoPacket> packets;
            lock (_gate)
            {
                packets = TakeBufferedLocked();
                if (packets.Count == 0)
                {
                    packets.Add(new EngineIoPacket(EngineIoPacketType.Close, string.Empty));
                }
            }

            pendingToFlush.Completion.TrySetResult(CreatePayloadResponse(packets, pendingToFlush.Request));
        }
        else if (pending is not null)
        {
            var noop = new EngineIoPacket(EngineIoPacketType.Noop, string.Empty);
            var response = CreatePayloadResponse(new[] { noop }, pending.Request);
            pending.Completion.TrySetResult(response);
        }

        return Task.CompletedTask;
    }

    internal List<EngineIoPacket> DiscardForUpgrade()
    {
        PendingGet? pending;
        PostOperation? activePost;
        List<PostOperation>? processing = null;
        List<EngineIoPacket> drained;

        lock (_gate)
        {
            if (_closed)
            {
                return new List<EngineIoPacket>();
            }

            _closed = true;
            _closeFlushPending = false;
            _closePhase = 0;
            pending = _pendingGet;
            _pendingGet = null;
            activePost = _activePost;
            if (_processingPosts.Count > 0)
            {
                processing = new List<PostOperation>(_processingPosts);
                _processingPosts.Clear();
            }

            drained = new List<EngineIoPacket>(_buffered);
            _buffered.Clear();
        }

        if (activePost is not null)
        {
            AbortPost(activePost, new PostAbort(400, null, TriggerError: false));
        }

        if (processing is not null)
        {
            foreach (var operation in processing)
            {
                CancelProcessing(operation);
            }
        }

        if (pending is not null)
        {
            var close = new EngineIoPacket(EngineIoPacketType.Close, string.Empty);
            var response = CreatePayloadResponse(new[] { close }, pending.Request);
            pending.Completion.TrySetResult(response);
        }

        return drained;
    }

    /// <summary>Closes and releases the transport.</summary>
    public async ValueTask DisposeAsync()
    {
        await CloseAsync().ConfigureAwait(false);
    }

    private async Task<EngineIoHttpResponse?> HandleGetCoreAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken)
    {
        var pending = new PendingGet(request);
        var overlap = false;
        var closed = false;
        EngineIoHttpResponse? immediate = null;

        lock (_gate)
        {
            if (_closed)
            {
                if (_closeFlushPending)
                {
                    if (_closePhase == 1)
                    {
                        var packets = TakeBufferedLocked();
                        if (packets.Count > 0)
                        {
                            _closePhase = 2;
                            immediate = CreatePayloadResponse(packets, request);
                        }
                        else
                        {
                            _closePhase = 0;
                            _closeFlushPending = false;
                            immediate = CreatePayloadResponse(CreateClosePayload(), request);
                        }
                    }
                    else if (_closePhase == 2)
                    {
                        _closePhase = 0;
                        _closeFlushPending = false;
                        immediate = CreatePayloadResponse(CreateClosePayload(), request);
                    }
                    else
                    {
                        closed = true;
                    }
                }
                else
                {
                    closed = true;
                }
            }
            else if (_pendingGet is not null)
            {
                overlap = true;
            }
            else if (_buffered.Count > 0)
            {
                var packets = TakeBufferedLocked();
                immediate = CreatePayloadResponse(packets, request);
            }
            else
            {
                _pendingGet = pending;
            }
        }

        if (closed)
        {
            return CreateEmptyResponse(400, request);
        }

        if (overlap)
        {
            // Node polling.onPollRequest(): emit transport error ("overlap from client") then 400 empty.
            // The transport error closes the session and flushes the existing poll with a close packet.
            await NotifyTransportErrorAsync("overlap from client").ConfigureAwait(false);
            return CreateEmptyResponse(400, request);
        }

        if (immediate is not null)
        {
            return immediate;
        }

        using var linked = CancellationTokenSource.CreateLinkedTokenSource(
            request.RequestAborted,
            cancellationToken);
        var registration = linked.Token.Register(() => AbortPendingGet(pending));
        try
        {
            if (linked.IsCancellationRequested)
            {
                AbortPendingGet(pending);
            }

            var response = await pending.Completion.Task.ConfigureAwait(false);
            if (pending.ErrorTask is { } errorTask)
            {
                await errorTask.ConfigureAwait(false);
            }

            return response;
        }
        finally
        {
            registration.Dispose();
        }
    }

    private async Task<EngineIoHttpResponse?> HandlePostCoreAsync(
        EngineIoHttpRequest request,
        CancellationToken cancellationToken)
    {
        var isBinaryContentType = string.Equals(
            EngineIoRequestHeaders.Get(request, "content-type"),
            "application/octet-stream",
            StringComparison.Ordinal);
        PostOperation? operation = null;
        var overlap = false;
        var closed = false;

        lock (_gate)
        {
            if (_closed)
            {
                closed = true;
            }
            else if (_activePost is not null)
            {
                overlap = true;
            }
            else if (!isBinaryContentType)
            {
                operation = StartPostLocked(request, cancellationToken);
            }
        }

        if (closed)
        {
            return CreateEmptyResponse(400, request);
        }

        if (overlap)
        {
            await NotifyTransportErrorAsync("data request overlap from client").ConfigureAwait(false);
            return CreateEmptyResponse(400, request);
        }

        if (isBinaryContentType)
        {
            await NotifyTransportErrorAsync("invalid content").ConfigureAwait(false);
            return CreateEmptyResponse(400, request);
        }

        var op = operation!;
        try
        {
            var declaredLength = ResolveDeclaredContentLength(request);
            if (_options.MaxHttpBufferSize is { } maxSize
                && declaredLength is { } declared
                && declared > maxSize)
            {
                AbortPost(op, new PostAbort(413, "payload too large", TriggerError: true));
                return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
            }

            var body = new MemoryStream();
            var buffer = new byte[BodyReadBufferSize];
            long totalBytes = 0;
            var chunkCount = 0;

            while (true)
            {
                if (op.AbortResult is not null)
                {
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }

                Task<int> readTask;
                try
                {
                    readTask = request.Body.ReadAsync(buffer.AsMemory(), op.BodyCts.Token).AsTask();
                }
                catch (EngineIoRequestBodyTooLargeException)
                {
                    AbortPost(op, new PostAbort(413, "payload too large", TriggerError: true));
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }
                catch (Exception exception) when (exception is OperationCanceledException or ObjectDisposedException)
                {
                    if (op.AbortResult is null)
                    {
                        AbortPost(op, new PostAbort(400, "data request connection closed prematurely", TriggerError: true));
                    }

                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }

                var winner = await Task.WhenAny((Task)readTask, op.AbortSignal).ConfigureAwait(false);
                if (!ReferenceEquals(winner, readTask))
                {
                    ObserveRead(readTask);
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }

                int read;
                try
                {
                    read = await readTask.ConfigureAwait(false);
                }
                catch (EngineIoRequestBodyTooLargeException)
                {
                    AbortPost(op, new PostAbort(413, "payload too large", TriggerError: true));
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }
                catch (OperationCanceledException)
                {
                    if (op.AbortResult is null)
                    {
                        AbortPost(op, new PostAbort(400, "data request connection closed prematurely", TriggerError: true));
                    }

                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }
                catch (Exception)
                {
                    AbortPost(op, new PostAbort(400, "data request connection closed prematurely", TriggerError: true));
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }

                if (read == 0)
                {
                    break;
                }

                totalBytes += read;
                if (_options.MaxHttpBufferSize is { } max && totalBytes > max)
                {
                    AbortPost(op, new PostAbort(413, "payload too large", TriggerError: true));
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }

                chunkCount++;
                if (chunkCount > _options.MaxBufferedChunks)
                {
                    AbortPost(op, new PostAbort(413, "too many chunks", TriggerError: true));
                    return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
                }

                body.Write(buffer, 0, read);
            }

            // Node handles the entire payload before ending the response; detach the active data request
            // first so a close packet inside the payload still yields the normal 200 ok response.
            if (!DetachPost(op))
            {
                return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
            }

            if (op.AbortResult is not null)
            {
                return await FinishAbortedPostAsync(op, request).ConfigureAwait(false);
            }

            var text = Encoding.UTF8.GetString(body.GetBuffer(), 0, checked((int)body.Length));
            IReadOnlyList<EngineIoPacket> packets;
            try
            {
                packets = EngineIoParser.DecodePayload(text, _options.MaxHttpBufferSize);
            }
            catch (Exception exception) when (exception is FormatException or InvalidDataException)
            {
                await NotifyParseErrorAsync().ConfigureAwait(false);
                return CreateEmptyResponse(400, request);
            }

            var connection = Connection;
            if (connection is not null)
            {
                foreach (var packet in packets)
                {
                    if (op.ProcessingCts.IsCancellationRequested)
                    {
                        return CreatePostOkResponse(request);
                    }

                    try
                    {
                        await connection.ReceivePacketCoreAsync(packet, op.ProcessingCts.Token)
                            .ConfigureAwait(false);
                    }
                    catch (OperationCanceledException) when (op.ProcessingCts.IsCancellationRequested)
                    {
                        return CreatePostOkResponse(request);
                    }
                }
            }

            return CreatePostOkResponse(request);
        }
        finally
        {
            RemoveProcessingPost(op);
            try
            {
                op.BodyCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }

            try
            {
                op.ProcessingCts.Dispose();
            }
            catch (ObjectDisposedException)
            {
            }
        }
    }

    private void RemoveProcessingPost(PostOperation operation)
    {
        lock (_gate)
        {
            _processingPosts.Remove(operation);
        }
    }

    private static void CancelProcessing(PostOperation operation)
    {
        try
        {
            operation.ProcessingCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }
        catch (AggregateException)
        {
        }
    }

    private PostOperation StartPostLocked(EngineIoHttpRequest request, CancellationToken cancellationToken)
    {
        var operation = new PostOperation(request)
        {
            BodyCts = CancellationTokenSource.CreateLinkedTokenSource(
                request.RequestAborted,
                cancellationToken),
        };

        _activePost = operation;
        operation.TimeoutTimer = _options.TimeProvider.CreateTimer(
            OnPostTimeout,
            operation,
            TimeSpan.FromMilliseconds(_options.HttpRequestBodyTimeout),
            Timeout.InfiniteTimeSpan);

        var registration = operation.BodyCts.Token.Register(() => OnPostCancellation(operation));
        if (operation.Finished)
        {
            registration.Dispose();
        }
        else
        {
            operation.AbortRegistration = registration;
        }

        return operation;
    }

    private async Task<EngineIoHttpResponse> FinishAbortedPostAsync(
        PostOperation operation,
        EngineIoHttpRequest request)
    {
        var abort = await operation.AbortSignal.ConfigureAwait(false);
        if (operation.ErrorTask is { } errorTask)
        {
            await errorTask.ConfigureAwait(false);
        }

        var response = CreateEmptyResponse(abort.StatusCode, request);
        response.Headers["Connection"] = "close";
        return response;
    }

    private bool DetachPost(PostOperation operation)
    {
        ITimer? timer;
        CancellationTokenRegistration registration;

        lock (_gate)
        {
            if (operation.Finished)
            {
                return false;
            }

            operation.Finished = true;
            timer = operation.TimeoutTimer;
            operation.TimeoutTimer = null;
            registration = operation.AbortRegistration;
            operation.AbortRegistration = default;
            if (ReferenceEquals(_activePost, operation))
            {
                _activePost = null;
            }

            _processingPosts.Add(operation);
        }

        registration.Dispose();
        timer?.Dispose();
        return true;
    }

    private bool AbortPost(PostOperation operation, PostAbort abort)
    {
        ITimer? timer;
        CancellationTokenRegistration registration;

        lock (_gate)
        {
            if (operation.Finished)
            {
                return false;
            }

            operation.Finished = true;
            operation.AbortResult = abort;
            timer = operation.TimeoutTimer;
            operation.TimeoutTimer = null;
            registration = operation.AbortRegistration;
            operation.AbortRegistration = default;
            if (ReferenceEquals(_activePost, operation))
            {
                _activePost = null;
            }
        }

        registration.Dispose();
        timer?.Dispose();

        try
        {
            operation.BodyCts.Cancel();
        }
        catch (ObjectDisposedException)
        {
        }

        if (abort.TriggerError && abort.ErrorDescription is not null)
        {
            operation.ErrorTask = NotifyTransportErrorAsync(abort.ErrorDescription);
        }

        operation.AbortTcs.TrySetResult(abort);
        return true;
    }

    private void OnPostTimeout(object? state)
    {
        if (state is PostOperation operation)
        {
            AbortPost(operation, new PostAbort(408, "http request timeout", TriggerError: true));
        }
    }

    private void OnPostCancellation(PostOperation operation) =>
        AbortPost(operation, new PostAbort(400, "data request connection closed prematurely", TriggerError: true));

    private void AbortPendingGet(PendingGet pending)
    {
        lock (_gate)
        {
            if (!ReferenceEquals(_pendingGet, pending))
            {
                return;
            }

            _pendingGet = null;
        }

        var errorTask = NotifyTransportErrorAsync("poll connection closed prematurely");
        pending.ErrorTask = errorTask;
        pending.Completion.TrySetResult(CreateEmptyResponse(400, pending.Request));
    }

    private async Task NotifyTransportErrorAsync(string description)
    {
        var pending = TakePendingGet();
        if (pending is not null)
        {
            // Node transport error path: Socket.onError -> clearTransport -> Polling.doClose() sends a close
            // packet ("1") to the pending poll request before closing the transport.
            var close = new EngineIoPacket(EngineIoPacketType.Close, string.Empty);
            pending.Completion.TrySetResult(CreatePayloadResponse(new[] { close }, pending.Request));
        }

        var connection = Connection;
        if (connection is not null)
        {
            await connection.HandleTransportErrorAsync(description).ConfigureAwait(false);
            return;
        }

        await CloseAsync().ConfigureAwait(false);
    }

    private async Task NotifyParseErrorAsync()
    {
        var pending = TakePendingGet();
        if (pending is not null)
        {
            var close = new EngineIoPacket(EngineIoPacketType.Close, string.Empty);
            pending.Completion.TrySetResult(CreatePayloadResponse(new[] { close }, pending.Request));
        }

        var connection = Connection;
        if (connection is not null)
        {
            await connection.HandleParseErrorAsync().ConfigureAwait(false);
            return;
        }

        await CloseAsync().ConfigureAwait(false);
    }

    private PendingGet? TakePendingGet()
    {
        lock (_gate)
        {
            var pending = _pendingGet;
            _pendingGet = null;
            return pending;
        }
    }

    private List<EngineIoPacket> TakeBufferedLocked()
    {
        var packets = new List<EngineIoPacket>(_buffered);
        _buffered.Clear();
        return packets;
    }

    private static List<EngineIoPacket> CreateClosePayload() =>
        new()
        {
            new EngineIoPacket(EngineIoPacketType.Noop, string.Empty),
            new EngineIoPacket(EngineIoPacketType.Close, string.Empty),
        };

    private EngineIoHttpResponse CreatePayloadResponse(
        IReadOnlyList<EngineIoPacket> packets,
        EngineIoHttpRequest request)
    {
        var body = EngineIoParser.EncodePayloadUtf8(packets);
        const string contentType = "text/plain; charset=UTF-8";
        var response = new EngineIoHttpResponse
        {
            StatusCode = 200,
            ContentType = contentType,
            Body = body,
        };
        ApplySuccessHeaders(response, request, contentType, body.Length);
        return response;
    }

    private EngineIoHttpResponse CreatePostOkResponse(EngineIoHttpRequest request)
    {
        var body = Encoding.ASCII.GetBytes("ok");
        const string contentType = "text/html";
        var response = new EngineIoHttpResponse
        {
            StatusCode = 200,
            ContentType = contentType,
            Body = body,
        };
        ApplySuccessHeaders(response, request, contentType, body.Length);
        return response;
    }

    private void ApplySuccessHeaders(
        EngineIoHttpResponse response,
        EngineIoHttpRequest request,
        string contentType,
        int contentLength)
    {
        response.Headers["Content-Type"] = contentType;
        response.Headers["Content-Length"] = contentLength.ToString(CultureInfo.InvariantCulture);
        response.Headers["cache-control"] = "no-store";

        var userAgent = EngineIoRequestHeaders.Get(request, "user-agent");
        if (!string.IsNullOrEmpty(userAgent)
            && (userAgent.Contains(";MSIE", StringComparison.Ordinal)
                || userAgent.Contains("Trident/", StringComparison.Ordinal)))
        {
            response.Headers["X-XSS-Protection"] = "0";
        }

        EngineIoCors.ApplyResponseHeaders(response, request, _options.Cors);
    }

    private EngineIoHttpResponse CreateEmptyResponse(int statusCode, EngineIoHttpRequest request)
    {
        var response = new EngineIoHttpResponse
        {
            StatusCode = statusCode,
            Body = Array.Empty<byte>(),
        };
        EngineIoCors.ApplyResponseHeaders(response, request, _options.Cors);
        return response;
    }

    private static long? ResolveDeclaredContentLength(EngineIoHttpRequest request)
    {
        if (request.ContentLength is { } contentLength)
        {
            return contentLength >= 0 ? contentLength : null;
        }

        var header = EngineIoRequestHeaders.Get(request, "content-length");
        if (!string.IsNullOrEmpty(header)
            && long.TryParse(header, NumberStyles.None, CultureInfo.InvariantCulture, out var parsed)
            && parsed >= 0)
        {
            return parsed;
        }

        return null;
    }

    private static void ObserveRead(Task<int> readTask)
    {
        _ = ObserveReadAsync(readTask);
    }

    private static async Task ObserveReadAsync(Task<int> readTask)
    {
        try
        {
            await readTask.ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The request was aborted; the stream read failure is intentionally ignored.
        }
    }

    private readonly record struct PostAbort(int StatusCode, string? ErrorDescription, bool TriggerError);

    private sealed class PendingGet
    {
        public PendingGet(EngineIoHttpRequest request)
        {
            Request = request;
        }

        public EngineIoHttpRequest Request { get; }

        public TaskCompletionSource<EngineIoHttpResponse> Completion { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task? ErrorTask { get; set; }
    }

    private sealed class PostOperation
    {
        public PostOperation(EngineIoHttpRequest request)
        {
            Request = request;
        }

        public EngineIoHttpRequest Request { get; }

        public CancellationTokenSource BodyCts { get; set; } = null!;

        public CancellationTokenSource ProcessingCts { get; } = new();

        public CancellationTokenRegistration AbortRegistration { get; set; }

        public ITimer? TimeoutTimer { get; set; }

        public TaskCompletionSource<PostAbort> AbortTcs { get; } =
            new(TaskCreationOptions.RunContinuationsAsynchronously);

        public Task<PostAbort> AbortSignal => AbortTcs.Task;

        public bool Finished { get; set; }

        public PostAbort? AbortResult { get; set; }

        public Task? ErrorTask { get; set; }
    }
}
