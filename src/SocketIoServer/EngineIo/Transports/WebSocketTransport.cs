// Engine.IO v4 WebSocket transport over the host-agnostic IEngineIoWebSocket seam:
// text/binary framing, ordered sends, fragmentation reassembly, maxPayload boundary and close semantics.
using System.Text;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Options;

namespace SocketIo.Protocol.EngineIo;

/// <summary>
/// Engine.IO v4 WebSocket transport matching Node Engine.IO 6.6.13 / ws behavior over the
/// host-agnostic <see cref="IEngineIoWebSocket"/> abstraction.
/// </summary>
/// <remarks>
/// <para>
/// Inbound text frames are Engine.IO wire packets (<c>&lt;type digit&gt;&lt;data&gt;</c>); raw binary
/// frames are always Engine.IO <c>message</c> packets carrying raw bytes (never base64 text or
/// type-prefixed text). Outbound text and binary frames are serialized on a single ordered send chain so
/// header/attachment ordering is preserved under concurrent sends.
/// </para>
/// <para>
/// A WebSocket implementation may additionally implement <see cref="IEngineIoWebSocketFrameSource"/>
/// to expose fragments. Fragmented text/binary messages are reassembled (including UTF-8 sequences split
/// across fragments) before Engine.IO decoding. The cumulative payload length is checked against
/// <see cref="SocketIoServerOptions.MaxHttpBufferSize"/>: the exact limit is accepted and limit + 1
/// closes the WebSocket with status <c>1009</c> and an empty reason (Node ws receiver), matching
/// <c>tests/interop/fixtures/node-behavior.json</c>. A <see langword="null"/> limit represents Node
/// <c>Infinity</c> and disables the check. Protocol violations close with <c>1002</c>; invalid UTF-8
/// closes with <c>1007</c>.
/// </para>
/// <para>
/// Remote close frames are recorded in <see cref="RemoteCloseStatus"/> / <see cref="RemoteCloseReason"/>
/// and mapped by <see cref="EngineIoConnection"/> to the Node <c>transport close</c> reason. Server close
/// sends one WebSocket close handshake (default <c>1000</c> / <c>"Closing"</c>) and is idempotent;
/// sends after close are no-ops. <see cref="SocketIoServerOptions.PerMessageDeflate"/> is accepted as a
/// documented no-op (no wire compression negotiation). All operations are asynchronous and use no
/// wall-clock timers or delays.
/// </para>
/// </remarks>
public sealed class WebSocketTransport : IEngineIoConnectionTransport, IEngineIoWebSocket, IEngineIoConnectionUtf8Transport
{
    /// <summary>Engine.IO transport name (<c>websocket</c>).</summary>
    public const string TransportName = "websocket";

    /// <summary>Default server close status code.</summary>
    public const int NormalCloseStatus = 1000;

    /// <summary>Default server close reason.</summary>
    public const string NormalCloseReason = "Closing";

    /// <summary>WebSocket close status for an oversized message (ws <c>WS_ERR_UNSUPPORTED_MESSAGE_LENGTH</c>).</summary>
    public const int MessageTooBigStatus = 1009;

    /// <summary>WebSocket close status for protocol violations (<c>WS_ERR_INVALID_FRAME</c>).</summary>
    public const int ProtocolErrorStatus = 1002;

    /// <summary>WebSocket close status for invalid UTF-8 payloads (<c>WS_ERR_INVALID_UTF8</c>).</summary>
    public const int InvalidPayloadStatus = 1007;

    private static readonly UTF8Encoding StrictUtf8 =
        new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

    private readonly object _gate = new();
    private readonly object _sendGate = new();
    private readonly IEngineIoWebSocket _webSocket;
    private readonly IEngineIoWebSocketFrameSource? _frameSource;
    private readonly SocketIoServerOptions _options;
    private readonly CancellationTokenSource _receiveCts = new();

    private Task _sendTail = Task.CompletedTask;
    private Task? _closeTask;
    private bool _closed;
    private int? _remoteCloseStatus;
    private string? _remoteCloseReason;
    private EngineIoWebSocketMessageType? _fragmentType;
    private MemoryStream? _fragmentBuffer;

    /// <summary>Creates a transport over an <see cref="IEngineIoWebSocket"/> with Node default options.</summary>
    /// <param name="webSocket">Host-agnostic WebSocket.</param>
    public WebSocketTransport(IEngineIoWebSocket webSocket)
        : this(webSocket, new SocketIoServerOptions())
    {
    }

    /// <summary>Creates a transport over an <see cref="IEngineIoWebSocket"/>.</summary>
    /// <param name="webSocket">Host-agnostic WebSocket.</param>
    /// <param name="options">Server options supplying <see cref="SocketIoServerOptions.MaxHttpBufferSize"/>.</param>
    public WebSocketTransport(IEngineIoWebSocket webSocket, SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(webSocket);
        ArgumentNullException.ThrowIfNull(options);
        _webSocket = webSocket;
        _options = options;
        _frameSource = webSocket as IEngineIoWebSocketFrameSource;
    }

    /// <summary>Transport name (<c>websocket</c>).</summary>
    public string Name => TransportName;

    /// <summary>Server options used by this transport.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Configured max payload in bytes, or <see langword="null"/> for Node Infinity (unbounded).</summary>
    public long? MaxPayload => _options.MaxHttpBufferSize;

    /// <summary>Whether the transport is still open for sends and receives.</summary>
    public bool IsOpen
    {
        get
        {
            lock (_gate)
            {
                return !_closed && _webSocket.IsOpen;
            }
        }
    }

    /// <summary>Remote WebSocket close status observed from a close frame, if any.</summary>
    public int? RemoteCloseStatus
    {
        get
        {
            lock (_gate)
            {
                return _remoteCloseStatus;
            }
        }
    }

    /// <summary>Remote WebSocket close reason observed from a close frame, if any.</summary>
    public string? RemoteCloseReason
    {
        get
        {
            lock (_gate)
            {
                return _remoteCloseReason;
            }
        }
    }

    /// <summary>
    /// Sends one Engine.IO packet: binary message packets are sent as raw binary frames; all other
    /// packets are sent as Engine.IO text frames. Sends are ordered and no-ops after close.
    /// </summary>
    /// <param name="packet">Packet to send.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task SendPacketAsync(EngineIoPacket packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        if (packet.IsBinary)
        {
            // EngineIoPacket owns its binary payload; queue it without another defensive copy.
            return EnqueueBinarySendAsync(packet.BinaryData!, cancellationToken);
        }

        if (_webSocket is IEngineIoWebSocketTextSender textSender)
        {
            return EnqueueEngineIoTextSendAsync(textSender, packet.Type, packet.Data, cancellationToken);
        }

        return EnqueueTextSendAsync(packet.Encode(), cancellationToken);
    }

    /// <summary>Sends a text WebSocket frame in order with other outbound frames; no-op after close.</summary>
    /// <param name="text">UTF-8 text payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        return EnqueueTextSendAsync(text, cancellationToken);
    }

    /// <summary>Sends a binary WebSocket frame in order with other outbound frames; no-op after close.</summary>
    /// <param name="data">Binary payload.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        // The send may run after the caller returns, so own the buffer before queueing it.
        var copy = data.ToArray();
        return EnqueueBinarySendAsync(copy, cancellationToken);
    }

    /// <summary>
    /// Receives and reassembles the next WebSocket message, enforcing the configured payload limit.
    /// Returns a close message when the peer closes, or <see langword="null"/> when the connection ends
    /// or was closed locally. Oversized frames close with <c>1009</c> and throw
    /// <see cref="EngineIoWebSocketPayloadTooLargeException"/>.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Reassembled text/binary/close message, or <see langword="null"/>.</returns>
    public async Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        lock (_gate)
        {
            if (_closed)
            {
                return null;
            }
        }

        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, _receiveCts.Token);
        try
        {
            if (_frameSource is not null)
            {
                return await ReceiveFromFramesAsync(_frameSource, linkedCts.Token).ConfigureAwait(false);
            }

            var message = await _webSocket.ReceiveAsync(linkedCts.Token).ConfigureAwait(false);
            return await ValidateAndTrackMessageAsync(message).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (_receiveCts.IsCancellationRequested && !cancellationToken.IsCancellationRequested)
        {
            return null;
        }
    }

    /// <summary>
    /// Receives the next Engine.IO packet using raw binary framing (raw binary frames map to binary
    /// <see cref="EngineIoPacketType.Message"/> packets). Returns <see langword="null"/> on close/end.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>Decoded Engine.IO packet, or <see langword="null"/>.</returns>
    public async Task<EngineIoPacket?> ReceivePacketAsync(CancellationToken cancellationToken = default)
    {
        var message = await ReceiveAsync(cancellationToken).ConfigureAwait(false);
        if (message is null)
        {
            return null;
        }

        try
        {
            if (message.Type == EngineIoWebSocketMessageType.Close)
            {
                return null;
            }

            if (message.Type == EngineIoWebSocketMessageType.Text)
            {
                return EngineIoParser.DecodeTextFrame(
                    message.Text ?? string.Empty,
                    _options.MaxHttpBufferSize);
            }

            return EngineIoParser.DecodeBinaryFrame(message.Data, _options.MaxHttpBufferSize);
        }
        finally
        {
            message.Release();
        }
    }

    /// <summary>Closes the WebSocket with the Node-compatible default close handshake (<c>1000</c>, <c>"Closing"</c>).</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task CloseAsync(CancellationToken cancellationToken = default) =>
        CloseAsync(NormalCloseStatus, NormalCloseReason, cancellationToken);

    /// <summary>
    /// Closes the WebSocket once with the supplied status code and reason. Repeated/concurrent calls
    /// return the same close operation and sends after close are no-ops.
    /// </summary>
    /// <param name="statusCode">WebSocket close status code.</param>
    /// <param name="reason">Optional close reason.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        TaskCompletionSource completion;
        lock (_gate)
        {
            if (_closeTask is not null)
            {
                return _closeTask;
            }

            _closed = true;
            ResetFragment();
            completion = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
            _closeTask = completion.Task;
        }

        _ = CompleteCloseAsync(completion, statusCode, reason, cancellationToken);
        return completion.Task;
    }

    private async Task CompleteCloseAsync(
        TaskCompletionSource completion,
        int statusCode,
        string? reason,
        CancellationToken cancellationToken)
    {
        Exception? failure = null;
        try
        {
            if (_webSocket.IsOpen)
            {
                await _webSocket.CloseAsync(statusCode, reason, cancellationToken).ConfigureAwait(false);
            }
        }
        catch (Exception exception)
        {
            failure = exception;
        }
        finally
        {
            try
            {
                await _receiveCts.CancelAsync().ConfigureAwait(false);
            }
            catch (Exception)
            {
                // Cancellation callbacks are host-owned; close must still complete.
            }
        }

        if (failure is not null)
        {
            completion.TrySetException(failure);
        }
        else
        {
            completion.TrySetResult();
        }
    }

    private async Task<EngineIoWebSocketMessage?> ReceiveFromFramesAsync(
        IEngineIoWebSocketFrameSource frameSource,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var frame = await frameSource.ReceiveFrameAsync(cancellationToken).ConfigureAwait(false);
            if (frame is null)
            {
                ResetFragment();
                return null;
            }

            switch (frame.Type)
            {
                case EngineIoWebSocketFrameType.Close:
                    ResetFragment();
                    var closeMessage = EngineIoWebSocketMessage.Close(frame.CloseStatus, frame.CloseReason);
                    return await ValidateAndTrackMessageAsync(closeMessage).ConfigureAwait(false);

                case EngineIoWebSocketFrameType.Continuation:
                    if (_fragmentType is null)
                    {
                        var orphanError = await CloseAndCreateProtocolExceptionAsync(
                            ProtocolErrorStatus,
                            string.Empty,
                            "Unexpected continuation frame without an in-progress message.").ConfigureAwait(false);
                        throw orphanError;
                    }

                    AppendFragment(frame.Data);
                    await ValidateFragmentLengthAsync().ConfigureAwait(false);
                    if (!frame.IsFinal)
                    {
                        continue;
                    }

                    return await CompleteFragmentAsync().ConfigureAwait(false);

                case EngineIoWebSocketFrameType.Text:
                case EngineIoWebSocketFrameType.Binary:
                    if (_fragmentType is not null)
                    {
                        var interleavedError = await CloseAndCreateProtocolExceptionAsync(
                            ProtocolErrorStatus,
                            string.Empty,
                            "Received a new data frame before the fragmented message completed.").ConfigureAwait(false);
                        throw interleavedError;
                    }

                    if (frame.IsFinal)
                    {
                        if (frame.Type == EngineIoWebSocketFrameType.Text)
                        {
                            return await CompleteTextMessageAsync(frame.Data).ConfigureAwait(false);
                        }

                        await ValidateLengthAsync(frame.Data.Length).ConfigureAwait(false);
                        return EngineIoWebSocketMessage.FromBinary(frame.Data);
                    }

                    StartFragment(frame.Type, frame.Data);
                    await ValidateFragmentLengthAsync().ConfigureAwait(false);
                    continue;

                default:
                    continue;
            }
        }
    }

    private async Task<EngineIoWebSocketMessage> CompleteTextMessageAsync(byte[] data)
    {
        await ValidateLengthAsync(data.Length).ConfigureAwait(false);
        string text;
        try
        {
            text = StrictUtf8.GetString(data);
        }
        catch (DecoderFallbackException)
        {
            var invalidUtf8 = await CloseAndCreateProtocolExceptionAsync(
                InvalidPayloadStatus,
                string.Empty,
                "Fragmented or complete text frame contains invalid UTF-8.").ConfigureAwait(false);
            throw invalidUtf8;
        }

        return EngineIoWebSocketMessage.FromText(text);
    }

    private async Task<EngineIoWebSocketMessage?> CompleteFragmentAsync()
    {
        var type = _fragmentType!.Value;
        var data = _fragmentBuffer!.ToArray();
        ResetFragment();
        if (type == EngineIoWebSocketMessageType.Text)
        {
            return await CompleteTextMessageAsync(data).ConfigureAwait(false);
        }

        return EngineIoWebSocketMessage.FromBinary(data);
    }

    private void StartFragment(EngineIoWebSocketFrameType type, byte[] data)
    {
        _fragmentType = type == EngineIoWebSocketFrameType.Text
            ? EngineIoWebSocketMessageType.Text
            : EngineIoWebSocketMessageType.Binary;
        _fragmentBuffer = new MemoryStream();
        _fragmentBuffer.Write(data, 0, data.Length);
    }

    private void AppendFragment(byte[] data)
    {
        _fragmentBuffer!.Write(data, 0, data.Length);
    }

    private void ResetFragment()
    {
        _fragmentType = null;
        _fragmentBuffer?.Dispose();
        _fragmentBuffer = null;
    }

    private async Task ValidateFragmentLengthAsync()
    {
        var length = _fragmentBuffer!.Length;
        if (TryGetExceededLimit(length, out var maxPayload))
        {
            await CloseForPayloadTooLargeAsync().ConfigureAwait(false);
            throw new EngineIoWebSocketPayloadTooLargeException(length, maxPayload);
        }
    }

    private async Task ValidateLengthAsync(long length)
    {
        if (TryGetExceededLimit(length, out var maxPayload))
        {
            await CloseForPayloadTooLargeAsync().ConfigureAwait(false);
            throw new EngineIoWebSocketPayloadTooLargeException(length, maxPayload);
        }
    }

    private async Task<EngineIoWebSocketMessage?> ValidateAndTrackMessageAsync(EngineIoWebSocketMessage? message)
    {
        if (message is null)
        {
            return null;
        }

        switch (message.Type)
        {
            case EngineIoWebSocketMessageType.Close:
                lock (_gate)
                {
                    _remoteCloseStatus = message.CloseStatus;
                    _remoteCloseReason = message.CloseReason;
                    _closed = true;
                }

                return message;

            case EngineIoWebSocketMessageType.Text:
                await ValidateLengthAsync(
                        message.HasUtf8Text
                            ? message.Utf8TextLength
                            : Encoding.UTF8.GetByteCount(message.Text ?? string.Empty))
                    .ConfigureAwait(false);
                return message;

            case EngineIoWebSocketMessageType.Binary:
                await ValidateLengthAsync(message.Data.Length).ConfigureAwait(false);
                return message;

            default:
                return message;
        }
    }

    private bool TryGetExceededLimit(long length, out long maxPayload)
    {
        if (_options.MaxHttpBufferSize is { } limit && length > limit)
        {
            maxPayload = limit;
            return true;
        }

        maxPayload = 0;
        return false;
    }

    private async Task CloseForPayloadTooLargeAsync()
    {
        try
        {
            await CloseAsync(MessageTooBigStatus, string.Empty, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The payload error is still reported to the caller even if the host close fails.
        }
    }

    private async Task<InvalidDataException> CloseAndCreateProtocolExceptionAsync(
        int statusCode,
        string reason,
        string message)
    {
        try
        {
            await CloseAsync(statusCode, reason, CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Protocol error handling is best-effort and must still surface the frame error.
        }

        return new InvalidDataException(message);
    }

    private Task SendTextCoreAsync(string text, CancellationToken cancellationToken)
    {
        if (!IsOpen)
        {
            return Task.CompletedTask;
        }

        return _webSocket.SendTextAsync(text, cancellationToken);
    }

    private Task SendBinaryCoreAsync(byte[] data, CancellationToken cancellationToken)
    {
        if (!IsOpen)
        {
            return Task.CompletedTask;
        }

        return _webSocket.SendBinaryAsync(data, cancellationToken);
    }

    private Task EnqueueTextSendAsync(string text, CancellationToken cancellationToken)
    {
        if (!cancellationToken.IsCancellationRequested)
        {
            lock (_sendGate)
            {
                if (_sendTail.IsCompletedSuccessfully)
                {
                    var result = SendTextCoreAsync(text, cancellationToken);
                    _sendTail = ObserveTail(result);
                    return result;
                }
            }
        }

        return EnqueueSendAsync(token => SendTextCoreAsync(text, token), cancellationToken);
    }

    private Task EnqueueEngineIoTextSendAsync(
        IEngineIoWebSocketTextSender textSender,
        EngineIoPacketType type,
        string data,
        CancellationToken cancellationToken)
    {
        if (!cancellationToken.IsCancellationRequested)
        {
            lock (_sendGate)
            {
                if (_sendTail.IsCompletedSuccessfully)
                {
                    var result = SendEngineIoTextCoreAsync(textSender, type, data, cancellationToken);
                    _sendTail = ObserveTail(result);
                    return result;
                }
            }
        }

        return EnqueueSendAsync(
            token => SendEngineIoTextCoreAsync(textSender, type, data, token),
            cancellationToken);
    }

    private Task SendEngineIoTextCoreAsync(
        IEngineIoWebSocketTextSender textSender,
        EngineIoPacketType type,
        string data,
        CancellationToken cancellationToken)
    {
        if (!IsOpen)
        {
            return Task.CompletedTask;
        }

        return textSender.SendEngineIoTextAsync(type, data, cancellationToken);
    }

    Task IEngineIoConnectionUtf8Transport.SendUtf8TextFrameAsync(
        ReadOnlyMemory<byte> frame,
        CancellationToken cancellationToken) =>
        SendUtf8TextFrameAsync(frame, cancellationToken);

    private Task SendUtf8TextFrameAsync(ReadOnlyMemory<byte> frame, CancellationToken cancellationToken)
    {
        if (_webSocket is IEngineIoWebSocketUtf8FrameSender rawSender)
        {
            return EnqueueRawUtf8FrameSendAsync(rawSender, frame, cancellationToken);
        }

        return EnqueueTextSendAsync(Encoding.UTF8.GetString(frame.Span), cancellationToken);
    }

    private Task EnqueueRawUtf8FrameSendAsync(
        IEngineIoWebSocketUtf8FrameSender rawSender,
        ReadOnlyMemory<byte> frame,
        CancellationToken cancellationToken)
    {
        if (!cancellationToken.IsCancellationRequested)
        {
            lock (_sendGate)
            {
                if (_sendTail.IsCompletedSuccessfully)
                {
                    var result = SendRawUtf8FrameCore(rawSender, frame, cancellationToken);
                    _sendTail = ObserveTail(result);
                    return result;
                }
            }
        }

        return EnqueueSendAsync(
            token => SendRawUtf8FrameCore(rawSender, frame, token),
            cancellationToken);
    }

    private Task SendRawUtf8FrameCore(
        IEngineIoWebSocketUtf8FrameSender rawSender,
        ReadOnlyMemory<byte> frame,
        CancellationToken cancellationToken)
    {
        if (!IsOpen)
        {
            return Task.CompletedTask;
        }

        return rawSender.SendUtf8TextFrameAsync(frame, cancellationToken);
    }

    private Task EnqueueBinarySendAsync(byte[] data, CancellationToken cancellationToken)
    {
        if (!cancellationToken.IsCancellationRequested)
        {
            lock (_sendGate)
            {
                if (_sendTail.IsCompletedSuccessfully)
                {
                    var result = SendBinaryCoreAsync(data, cancellationToken);
                    _sendTail = ObserveTail(result);
                    return result;
                }
            }
        }

        return EnqueueSendAsync(token => SendBinaryCoreAsync(data, token), cancellationToken);
    }

    private Task EnqueueSendAsync(
        Func<CancellationToken, Task> operation,
        CancellationToken cancellationToken)
    {
        Task result;
        lock (_sendGate)
        {
            var previous = _sendTail;
            result = RunChainedSendAsync(previous, operation, cancellationToken);
            _sendTail = ObserveTail(result);
        }

        return result;
    }

    private static Task ObserveTail(Task task)
    {
        if (task.IsCompletedSuccessfully)
        {
            return Task.CompletedTask;
        }

        if (task.IsFaulted)
        {
            _ = task.Exception;
            return Task.CompletedTask;
        }

        return task.ContinueWith(
            static completed => { _ = completed.Exception; },
            CancellationToken.None,
            TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static async Task RunChainedSendAsync(
        Task previous,
        Func<CancellationToken, Task> operation,
        CancellationToken cancellationToken)
    {
        await previous.WaitAsync(cancellationToken).ConfigureAwait(false);
        await operation(cancellationToken).ConfigureAwait(false);
    }
}
