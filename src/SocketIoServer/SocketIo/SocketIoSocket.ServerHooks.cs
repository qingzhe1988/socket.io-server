namespace Queeny.Registry.Protocol.SocketIo;

public partial class SocketIoSocket
{
    internal Task ServerShutdownAsync(string reason, CancellationToken cancellationToken = default) =>
        CloseCoreAsync(reason, null, removeBridgeMapping: true, cancellationToken);
}
