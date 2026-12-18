using System.Net.WebSockets;
using System.Text;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Compatibility adapter that exposes a legacy <see cref="WebSocket"/> through the host-agnostic
/// <see cref="IEngineIoWebSocket"/> and <see cref="IEngineIoConnectionTransport"/> seams.
/// New code should use <see cref="IEngineIoWebSocket"/> directly.
/// </summary>
internal sealed class LegacyWebSocketAdapter : IEngineIoWebSocket, IEngineIoConnectionTransport
{
    private readonly WebSocket _webSocket;

    public LegacyWebSocketAdapter(WebSocket webSocket)
    {
        _webSocket = webSocket ?? throw new ArgumentNullException(nameof(webSocket));
    }

    public string Name => "websocket";

    public bool IsOpen => _webSocket.State == WebSocketState.Open;

    public async Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        if (_webSocket.State is WebSocketState.Closed or WebSocketState.Aborted)
        {
            return null;
        }

        try
        {
            using var stream = new MemoryStream();
            var buffer = new byte[4096];
            WebSocketReceiveResult result;
            do
            {
                result = await _webSocket.ReceiveAsync(new ArraySegment<byte>(buffer), cancellationToken)
                    .ConfigureAwait(false);
                if (result.MessageType == WebSocketMessageType.Close)
                {
                    return EngineIoWebSocketMessage.Close(
                        result.CloseStatus is { } status ? (int)status : null,
                        result.CloseStatusDescription);
                }

                stream.Write(buffer, 0, result.Count);
            }
            while (!result.EndOfMessage);

            if (result.MessageType == WebSocketMessageType.Text)
            {
                return EngineIoWebSocketMessage.FromText(
                    Encoding.UTF8.GetString(stream.GetBuffer(), 0, (int)stream.Length));
            }

            return EngineIoWebSocketMessage.FromBinary(stream.ToArray());
        }
        catch (WebSocketException)
        {
            return null;
        }
    }

    public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        if (_webSocket.State != WebSocketState.Open)
        {
            return Task.CompletedTask;
        }

        var bytes = Encoding.UTF8.GetBytes(text);
        return _webSocket.SendAsync(
            new ArraySegment<byte>(bytes),
            WebSocketMessageType.Text,
            endOfMessage: true,
            cancellationToken);
    }

    public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        if (_webSocket.State != WebSocketState.Open)
        {
            return Task.CompletedTask;
        }

        return _webSocket.SendAsync(
            data,
            WebSocketMessageType.Binary,
            endOfMessage: true,
            cancellationToken).AsTask();
    }

    public Task SendPacketAsync(EngineIoPacket packet, CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        if (packet.IsBinary)
        {
            return SendBinaryAsync(packet.BinaryData!, cancellationToken);
        }

        return SendTextAsync(packet.Encode(), cancellationToken);
    }

    public Task CloseAsync(CancellationToken cancellationToken = default) =>
        CloseAsync(1000, "Closing", cancellationToken);

    public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        if (!IsOpen)
        {
            return Task.CompletedTask;
        }

        var closeStatus = Enum.IsDefined(typeof(WebSocketCloseStatus), statusCode)
            ? (WebSocketCloseStatus)statusCode
            : WebSocketCloseStatus.NormalClosure;
        return _webSocket.CloseAsync(closeStatus, reason ?? string.Empty, cancellationToken);
    }
}
