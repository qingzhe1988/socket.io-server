using System.Text;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Adapts an ASP.NET Core <see cref="System.Net.WebSockets.WebSocket"/> to the host-agnostic
/// <see cref="IEngineIoWebSocket"/> seam used by the Engine.IO core.
/// </summary>
internal sealed class AspNetCoreEngineIoWebSocket : IEngineIoWebSocket
{
    private const int ReceiveBufferSize = 8 * 1024;

    private readonly System.Net.WebSockets.WebSocket _webSocket;
    private readonly SemaphoreSlim _sendLock = new(1, 1);

    public AspNetCoreEngineIoWebSocket(System.Net.WebSockets.WebSocket webSocket)
    {
        _webSocket = webSocket ?? throw new ArgumentNullException(nameof(webSocket));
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

        var buffer = new byte[ReceiveBufferSize];
        using var payload = new MemoryStream();
        while (true)
        {
            var result = await _webSocket
                .ReceiveAsync(new ArraySegment<byte>(buffer), cancellationToken)
                .ConfigureAwait(false);

            if (result.MessageType == System.Net.WebSockets.WebSocketMessageType.Close)
            {
                int? closeStatus = result.CloseStatus.HasValue ? (int)result.CloseStatus.Value : null;
                return EngineIoWebSocketMessage.Close(closeStatus, result.CloseStatusDescription);
            }

            payload.Write(buffer, 0, result.Count);
            if (!result.EndOfMessage)
            {
                continue;
            }

            if (result.MessageType == System.Net.WebSockets.WebSocketMessageType.Text)
            {
                return EngineIoWebSocketMessage.FromText(
                    Encoding.UTF8.GetString(payload.GetBuffer(), 0, checked((int)payload.Length)));
            }

            return EngineIoWebSocketMessage.FromBinary(payload.ToArray());
        }
    }

    public async Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(text);
        await SendAsync(Encoding.UTF8.GetBytes(text), System.Net.WebSockets.WebSocketMessageType.Text, cancellationToken)
            .ConfigureAwait(false);
    }

    public async Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        await SendAsync(data.ToArray(), System.Net.WebSockets.WebSocketMessageType.Binary, cancellationToken)
            .ConfigureAwait(false);
    }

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

    private async Task SendAsync(byte[] payload, System.Net.WebSockets.WebSocketMessageType messageType, CancellationToken cancellationToken)
    {
        if (_webSocket.State != System.Net.WebSockets.WebSocketState.Open)
        {
            return;
        }

        await _sendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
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
