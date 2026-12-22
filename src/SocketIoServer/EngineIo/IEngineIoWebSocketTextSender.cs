namespace SocketIo.Protocol.EngineIo;

internal interface IEngineIoWebSocketTextSender
{
    Task SendEngineIoTextAsync(EngineIoPacketType type, string data, CancellationToken cancellationToken = default);
}

internal interface IEngineIoWebSocketUtf8FrameSender
{
    Task SendUtf8TextFrameAsync(ReadOnlyMemory<byte> frame, CancellationToken cancellationToken = default);
}

internal interface IEngineIoConnectionUtf8Transport
{
    Task SendUtf8TextFrameAsync(ReadOnlyMemory<byte> frame, CancellationToken cancellationToken = default);
}
