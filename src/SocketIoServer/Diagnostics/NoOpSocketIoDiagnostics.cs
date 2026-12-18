namespace Queeny.Registry.Protocol.Diagnostics;

/// <summary>
/// Default no-op <see cref="ISocketIoDiagnostics"/> implementation used when no diagnostics
/// hook is configured. It performs no allocations, logging or metric writes.
/// </summary>
public sealed class NoOpSocketIoDiagnostics : ISocketIoDiagnostics
{
    /// <summary>Shared singleton no-op diagnostics instance.</summary>
    public static NoOpSocketIoDiagnostics Instance { get; } = new();

    private NoOpSocketIoDiagnostics()
    {
    }

    /// <inheritdoc />
    public void ConnectionOpened(string sid, string transport) { }

    /// <inheritdoc />
    public void ConnectionClosed(string sid, string? reason) { }

    /// <inheritdoc />
    public void PacketReceived(string sid, string packetType) { }

    /// <inheritdoc />
    public void PacketSent(string sid, string packetType) { }

    /// <inheritdoc />
    public void ConnectionError(string remoteAddress, int code, string message) { }

    /// <inheritdoc />
    public void SocketConnected(string namespaceName, string socketId) { }

    /// <inheritdoc />
    public void SocketDisconnected(string namespaceName, string socketId, string? reason) { }

    /// <inheritdoc />
    public void AckTimeout(string scope) { }
}
