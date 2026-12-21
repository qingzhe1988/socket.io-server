namespace SocketIo.Protocol.EngineIo;

internal interface IEngineIoWebSocketTextSender
{
    Task SendEngineIoTextAsync(EngineIoPacketType type, string data, CancellationToken cancellationToken = default);
}
