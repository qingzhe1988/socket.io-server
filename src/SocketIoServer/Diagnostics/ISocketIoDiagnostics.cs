namespace Queeny.Registry.Protocol.Diagnostics;

/// <summary>
/// Optional observability hook for the Socket.IO and Engine.IO core.
/// Implementations must never log authentication payloads, headers or secrets by default.
/// </summary>
public interface ISocketIoDiagnostics
{
    /// <summary>Records that an Engine.IO transport connection was opened.</summary>
    /// <param name="sid">Engine.IO session identifier.</param>
    /// <param name="transport">Negotiated transport name.</param>
    void ConnectionOpened(string sid, string transport);

    /// <summary>Records that an Engine.IO transport connection was closed.</summary>
    /// <param name="sid">Engine.IO session identifier.</param>
    /// <param name="reason">Close or disconnect reason, if known.</param>
    void ConnectionClosed(string sid, string? reason);

    /// <summary>Records an inbound Engine.IO packet.</summary>
    /// <param name="sid">Engine.IO session identifier.</param>
    /// <param name="packetType">Engine.IO packet type name.</param>
    void PacketReceived(string sid, string packetType);

    /// <summary>Records an outbound Engine.IO packet.</summary>
    /// <param name="sid">Engine.IO session identifier.</param>
    /// <param name="packetType">Engine.IO packet type name.</param>
    void PacketSent(string sid, string packetType);

    /// <summary>Records an Engine.IO handshake or request error.</summary>
    /// <param name="remoteAddress">Remote address of the request.</param>
    /// <param name="code">Engine.IO error code (0-5).</param>
    /// <param name="message">Engine.IO error message.</param>
    void ConnectionError(string remoteAddress, int code, string message);

    /// <summary>Records that a Socket.IO socket connected to a namespace.</summary>
    /// <param name="namespaceName">Socket.IO namespace name.</param>
    /// <param name="socketId">Socket identifier.</param>
    void SocketConnected(string namespaceName, string socketId);

    /// <summary>Records that a Socket.IO socket disconnected from a namespace.</summary>
    /// <param name="namespaceName">Socket.IO namespace name.</param>
    /// <param name="socketId">Socket identifier.</param>
    /// <param name="reason">Node-compatible disconnect reason, if known.</param>
    void SocketDisconnected(string namespaceName, string socketId, string? reason);

    /// <summary>Records that an outbound acknowledgement or server-side emit timed out.</summary>
    /// <param name="scope">Logical operation scope such as <c>socket</c>, <c>broadcast</c> or <c>serverSideEmit</c>.</param>
    void AckTimeout(string scope);
}
