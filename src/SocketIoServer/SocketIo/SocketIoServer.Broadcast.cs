using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.SocketIo;

public partial class SocketIoServer
{
    /// <summary>Creates a broadcast operator targeting a room on the root namespace.</summary>
    /// <param name="room">Room name.</param>
    public IBroadcastOperator To(string room) => Sockets.To(room);

    /// <summary>Creates a broadcast operator targeting multiple rooms on the root namespace.</summary>
    /// <param name="rooms">Room names.</param>
    public IBroadcastOperator To(IReadOnlyCollection<string> rooms) => Sockets.To(rooms);

    /// <summary>Alias of <see cref="To(string)"/>.</summary>
    /// <param name="room">Room name.</param>
    public IBroadcastOperator In(string room) => Sockets.In(room);

    /// <summary>Alias of <see cref="To(IReadOnlyCollection{String})"/>.</summary>
    /// <param name="rooms">Room names.</param>
    public IBroadcastOperator In(IReadOnlyCollection<string> rooms) => Sockets.In(rooms);

    /// <summary>Creates a broadcast operator excluding a room on the root namespace.</summary>
    /// <param name="room">Room name.</param>
    public IBroadcastOperator Except(string room) => Sockets.Except(room);

    /// <summary>Creates a broadcast operator excluding multiple rooms.</summary>
    /// <param name="rooms">Room names.</param>
    public IBroadcastOperator Except(IReadOnlyCollection<string> rooms) => Sockets.Except(rooms);

    /// <summary>Creates a local-only broadcast operator on the root namespace.</summary>
    public IBroadcastOperator Local() => Sockets.Local();

    /// <summary>Creates a broadcast operator with an acknowledgement timeout on the root namespace.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    public IBroadcastOperator Timeout(int timeoutMs) => Sockets.Timeout(timeoutMs);

    /// <summary>Fetches matching sockets in the root namespace.</summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(
        CancellationToken cancellationToken = default) =>
        Sockets.FetchSocketsAsync(cancellationToken);

    /// <summary>Fetches matching sockets in the root namespace with an explicit timeout.</summary>
    /// <param name="timeoutMs">Timeout in milliseconds.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task<IReadOnlyList<ISocketIoRemoteSocket>> FetchSocketsAsync(
        int timeoutMs,
        CancellationToken cancellationToken = default) =>
        Sockets.FetchSocketsAsync(timeoutMs, cancellationToken);

    /// <summary>Disconnects matching sockets in the root namespace.</summary>
    /// <param name="close">Whether to close underlying Engine.IO connections.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task DisconnectSocketsAsync(bool close = false, CancellationToken cancellationToken = default) =>
        Sockets.DisconnectSocketsAsync(close, cancellationToken);
}
