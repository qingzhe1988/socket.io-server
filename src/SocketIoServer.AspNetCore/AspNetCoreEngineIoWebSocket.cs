using System.Buffers;
using System.Text;
using System.Text.Unicode;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.EngineIo;

namespace SocketIo.Protocol.AspNetCore;

/// <summary>
/// Adapts an ASP.NET Core <see cref="System.Net.WebSockets.WebSocket"/> to the host-agnostic
/// <see cref="IEngineIoWebSocket"/> seam used by the Engine.IO core. Enforces the configured
/// payload bound while receiving (counting wire bytes: UTF-8 text including the Engine.IO type
/// digit, raw binary length) and rejects malformed UTF-8 text with the Node/ws close codes.
/// </summary>
internal sealed class AspNetCoreEngineIoWebSocket : IEngineIoWebSocket, IEngineIoWebSocketTextSender, IEngineIoWebSocketUtf8FrameSender
{
    private const int ReceiveBufferSize = 8 * 1024;

    private readonly System.Net.WebSockets.WebSocket _webSocket;
    private readonly long? _maxPayload;
    private readonly UTF8Encoding _strictUtf8;
    private readonly SemaphoreSlim _sendLock = new(1, 1);
    private readonly byte[] _receiveBuffer = new byte[ReceiveBufferSize];

    public AspNetCoreEngineIoWebSocket(
        System.Net.WebSockets.WebSocket webSocket,
        long? maxPayload,
        UTF8Encoding strictUtf8)
    {
        _webSocket = webSocket ?? throw new ArgumentNullException(nameof(webSocket));
        if (maxPayload is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxPayload),
                maxPayload,
                "Max payload must be null (unbounded) or a positive byte count.");
        }

        _maxPayload = maxPayload;
        _strictUtf8 = strictUtf8 ?? throw new ArgumentNullException(nameof(strictUtf8));
        if (_strictUtf8.DecoderFallback is not DecoderExceptionFallback)
        {
            throw new ArgumentException(
                "A strict UTF-8 decoder with exception fallback is required.",
                nameof(strictUtf8));
        }
    }

    public bool IsOpen => _webSocket.State == System.Net.WebSockets.WebSocketState.Open;

    public async Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        var state = _webSocket.State;
        if (state is System.Net.WebSockets.WebSocketState.Closed
            or System.Net.WebSockets.WebSocketState.Aborted)
        {
            return null;
        }

        var first = await ReceiveIntoAsync(
                new ArraySegment<byte>(_receiveBuffer, 0, GetReceiveBufferSize(0)),
                cancellationToken)
            .ConfigureAwait(false);
        if (first.MessageType == System.Net.WebSockets.WebSocketMessageType.Close)
        {
            return CreateCloseMessage(first);
        }

        var firstLength = (long)first.Count;
        if (_maxPayload is { } firstMaxPayload && firstLength > firstMaxPayload)
        {
            throw await CloseAndCreatePayloadTooLargeExceptionAsync(firstLength, firstMaxPayload).ConfigureAwait(false);
        }

        if (first.EndOfMessage)
        {
            return await CreateMessageAsync(first.MessageType, _receiveBuffer.AsMemory(0, first.Count))
                .ConfigureAwait(false);
        }

        byte[]? rented = null;
        try
        {
            var initialCapacity = Math.Max(ReceiveBufferSize * 2, first.Count * 2);
            rented = ArrayPool<byte>.Shared.Rent(initialCapacity);
            Buffer.BlockCopy(_receiveBuffer, 0, rented, 0, first.Count);
            var messageLength = (long)first.Count;

            while (true)
            {
                var receiveSize = GetReceiveBufferSize(messageLength);
                var requiredCapacity = messageLength + receiveSize;
                if (requiredCapacity > rented.Length)
                {
                    var nextCapacity = Math.Min(
                        int.MaxValue,
                        Math.Max(requiredCapacity, (long)rented.Length * 2));
                    var next = ArrayPool<byte>.Shared.Rent((int)nextCapacity);
                    Buffer.BlockCopy(rented, 0, next, 0, (int)messageLength);
                    ArrayPool<byte>.Shared.Return(rented);
                    rented = next;
                }

                var result = await ReceiveIntoAsync(
                        new ArraySegment<byte>(rented, (int)messageLength, receiveSize),
                        cancellationToken)
                    .ConfigureAwait(false);
                if (result.MessageType == System.Net.WebSockets.WebSocketMessageType.Close)
                {
                    return CreateCloseMessage(result);
                }

                var nextLength = messageLength + result.Count;
                if (_maxPayload is { } maxPayload && nextLength > maxPayload)
                {
                    throw await CloseAndCreatePayloadTooLargeExceptionAsync(nextLength, maxPayload).ConfigureAwait(false);
                }

                messageLength = nextLength;
                if (!result.EndOfMessage)
                {
                    continue;
                }

                var message = await CreateMessageAsync(
                        result.MessageType,
                        rented.AsMemory(0, (int)messageLength),
                        rented)
                    .ConfigureAwait(false);
                if (result.MessageType == System.Net.WebSockets.WebSocketMessageType.Text)
                {
                    rented = null;
                }

                return message;
            }
        }
        finally
        {
            if (rented is not null)
            {
                ArrayPool<byte>.Shared.Return(rented);
            }
        }
    }

    private async ValueTask<System.Net.WebSockets.WebSocketReceiveResult> ReceiveIntoAsync(
        ArraySegment<byte> buffer,
        CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var receiveTask = _webSocket.ReceiveAsync(buffer, CancellationToken.None);
        try
        {
            return await receiveTask.WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            ObserveReceiveFaults(receiveTask);
            throw;
        }
    }

    private static EngineIoWebSocketMessage CreateCloseMessage(System.Net.WebSockets.WebSocketReceiveResult result) =>
        EngineIoWebSocketMessage.Close(
            result.CloseStatus.HasValue ? (int)result.CloseStatus.Value : null,
            result.CloseStatusDescription);

    private async Task<EngineIoWebSocketMessage> CreateMessageAsync(
        System.Net.WebSockets.WebSocketMessageType messageType,
        ReadOnlyMemory<byte> payload,
        byte[]? pooledBuffer = null)
    {
        if (messageType == System.Net.WebSockets.WebSocketMessageType.Text)
        {
            if (!Utf8.IsValid(payload.Span))
            {
                throw await CloseAndCreateInvalidUtf8ExceptionAsync().ConfigureAwait(false);
            }

            if (pooledBuffer is not null)
            {
                return EngineIoWebSocketMessage.FromPooledUtf8Text(pooledBuffer, payload.Length);
            }

            var rented = ArrayPool<byte>.Shared.Rent(Math.Max(payload.Length, 1));
            payload.CopyTo(rented);
            return EngineIoWebSocketMessage.FromPooledUtf8Text(rented, payload.Length);
        }

        return EngineIoWebSocketMessage.FromBinary(payload.ToArray());
    }

    private int GetReceiveBufferSize(long messageLength)
    {
        if (_maxPayload is not { } maxPayload)
        {
            return ReceiveBufferSize;
        }

        var remaining = maxPayload - messageLength;
        return remaining >= ReceiveBufferSize
            ? ReceiveBufferSize
            : (int)(remaining + 1);
    }

    private async Task<EngineIoWebSocketPayloadTooLargeException> CloseAndCreatePayloadTooLargeExceptionAsync(
        long payloadLength,
        long maxPayload)
    {
        try
        {
            await CloseAsync(WebSocketTransport.MessageTooBigStatus, string.Empty, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The payload error is still reported to the caller even if the host close fails.
        }

        return new EngineIoWebSocketPayloadTooLargeException(payloadLength, maxPayload);
    }

    private async Task<InvalidDataException> CloseAndCreateInvalidUtf8ExceptionAsync()
    {
        try
        {
            await CloseAsync(WebSocketTransport.InvalidPayloadStatus, string.Empty, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Protocol error handling is best-effort and must still surface the frame error.
        }

        return new InvalidDataException("Text frame contains invalid UTF-8.");
    }

    public async Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        var byteCount = Encoding.UTF8.GetByteCount(text);
        var buffer = ArrayPool<byte>.Shared.Rent(Math.Max(byteCount, 1));
        try
        {
            var length = Encoding.UTF8.GetBytes(text, buffer);
            await SendAsync(
                    buffer.AsMemory(0, length),
                    System.Net.WebSockets.WebSocketMessageType.Text,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public async Task SendEngineIoTextAsync(
        EngineIoPacketType type,
        string data,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(data);
        var byteCount = 1 + Encoding.UTF8.GetByteCount(data);
        var buffer = ArrayPool<byte>.Shared.Rent(Math.Max(byteCount, 1));
        try
        {
            buffer[0] = (byte)('0' + (int)type);
            var written = Encoding.UTF8.GetBytes(data, buffer.AsSpan(1));
            await SendAsync(
                    buffer.AsMemory(0, 1 + written),
                    System.Net.WebSockets.WebSocketMessageType.Text,
                    cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            ArrayPool<byte>.Shared.Return(buffer);
        }
    }

    public Task SendUtf8TextFrameAsync(ReadOnlyMemory<byte> frame, CancellationToken cancellationToken = default) =>
        SendAsync(frame, System.Net.WebSockets.WebSocketMessageType.Text, cancellationToken);

    public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
        SendAsync(data, System.Net.WebSockets.WebSocketMessageType.Binary, cancellationToken);

    public async Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        await _sendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            var state = _webSocket.State;
            if (state is System.Net.WebSockets.WebSocketState.Closed
                or System.Net.WebSockets.WebSocketState.Aborted)
            {
                return;
            }

            var closeStatus = MapCloseStatus(statusCode);
            try
            {
                if (state is not (System.Net.WebSockets.WebSocketState.Open
                    or System.Net.WebSockets.WebSocketState.CloseReceived))
                {
                    return;
                }

                // Send the close frame without waiting for the peer's close reply: an unresponsive peer
                // must not block server shutdown or the Socket.IO close path.
                await _webSocket
                    .CloseOutputAsync(
                        closeStatus ?? System.Net.WebSockets.WebSocketCloseStatus.NormalClosure,
                        reason ?? string.Empty,
                        cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ArgumentException)
            {
                _webSocket.Abort();
            }
            catch (System.Net.WebSockets.WebSocketException)
            {
                _webSocket.Abort();
            }
        }
        finally
        {
            _sendLock.Release();
        }
    }

    private async Task SendAsync(ReadOnlyMemory<byte> payload, System.Net.WebSockets.WebSocketMessageType messageType, CancellationToken cancellationToken)
    {
        if (_webSocket.State != System.Net.WebSockets.WebSocketState.Open)
        {
            return;
        }

        if (!_sendLock.Wait(0))
        {
            await _sendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        }

        try
        {
            if (_webSocket.State != System.Net.WebSockets.WebSocketState.Open)
            {
                return;
            }

            await _webSocket
                .SendAsync(payload, messageType, endOfMessage: true, cancellationToken)
                .ConfigureAwait(false);
        }
        finally
        {
            _sendLock.Release();
        }
    }

    private static void ObserveReceiveFaults(Task receiveTask)
    {
        // Canceling an in-flight Kestrel WebSocket receive aborts the transport and can reset TCP
        // before an already-sent close frame reaches the peer. WaitAsync stops the receive loop
        // without canceling the host receive; this continuation observes its eventual teardown fault.
        _ = receiveTask.ContinueWith(
            static task => { _ = task.Exception; },
            CancellationToken.None,
            TaskContinuationOptions.OnlyOnFaulted | TaskContinuationOptions.ExecuteSynchronously,
            TaskScheduler.Default);
    }

    private static System.Net.WebSockets.WebSocketCloseStatus? MapCloseStatus(int statusCode)
    {
        if (statusCode is 1005 or 1006 or 1015 or 0)
        {
            // 1005/1006/1015 are reserved and must never appear as an explicit wire close code.
            // System.Net.WebSockets serializes Empty (1005) literally, which RFC 6455 peers reject;
            // send a valid normal-closure frame instead so rejected upgrades close cleanly.
            return System.Net.WebSockets.WebSocketCloseStatus.NormalClosure;
        }

        if (statusCode is >= 1000 and <= 4999)
        {
            return (System.Net.WebSockets.WebSocketCloseStatus)statusCode;
        }

        return System.Net.WebSockets.WebSocketCloseStatus.NormalClosure;
    }
}
