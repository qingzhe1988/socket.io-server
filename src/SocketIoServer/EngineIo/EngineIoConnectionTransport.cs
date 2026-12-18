using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Lifecycle state of an Engine.IO connection, matching Node Engine.IO 6.6.13
/// (<c>opening</c>, <c>open</c>, <c>closing</c>, <c>closed</c>).
/// </summary>
public enum EngineIoConnectionState
{
    /// <summary>Connection constructed; the open handshake packet has not been sent yet.</summary>
    Opening,

    /// <summary>Open handshake sent and heartbeat active.</summary>
    Open,

    /// <summary>Server-initiated close is flushing the close frame/transport.</summary>
    Closing,

    /// <summary>Connection fully closed; sends are ignored and timers are cleared.</summary>
    Closed,
}

/// <summary>
/// Host-agnostic outbound/close seam used by <see cref="EngineIoConnection"/>.
/// Polling and WebSocket transports implement this to receive Engine.IO packets and close the transport
/// without pulling ASP.NET Core types into the core library.
/// </summary>
public interface IEngineIoConnectionTransport
{
    /// <summary>Transport name used for upgrades and diagnostics (<c>polling</c>, <c>websocket</c>).</summary>
    string Name { get; }

    /// <summary>Sends one Engine.IO packet (text frame, binary message, ping/pong/close/open).</summary>
    /// <param name="packet">Packet to send.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task SendPacketAsync(EngineIoPacket packet, CancellationToken cancellationToken = default);

    /// <summary>Closes the underlying transport without sending an Engine.IO packet.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task CloseAsync(CancellationToken cancellationToken = default);
}

/// <summary>
/// Wraps an <see cref="IEngineIoWebSocket"/> as an Engine.IO connection transport and receive source.
/// Sends text packets as UTF-8 text frames and binary message packets as raw binary frames.
/// </summary>
internal sealed class EngineIoWebSocketConnectionTransport : IEngineIoConnectionTransport, IEngineIoWebSocket
{
    private readonly IEngineIoWebSocket _inner;

    public EngineIoWebSocketConnectionTransport(IEngineIoWebSocket inner)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    public string Name => "websocket";

    public bool IsOpen => _inner.IsOpen;

    public Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default) =>
        _inner.ReceiveAsync(cancellationToken);

    public async Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        if (_inner.IsOpen)
        {
            await _inner.SendTextAsync(text, cancellationToken).ConfigureAwait(false);
        }
    }

    public async Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        if (_inner.IsOpen)
        {
            await _inner.SendBinaryAsync(data, cancellationToken).ConfigureAwait(false);
        }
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

    public async Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        if (_inner.IsOpen)
        {
            await _inner.CloseAsync(statusCode, reason, cancellationToken).ConfigureAwait(false);
        }
    }
}
