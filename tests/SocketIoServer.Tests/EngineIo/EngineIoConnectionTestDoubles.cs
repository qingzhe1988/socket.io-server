using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

internal sealed class RecordingConnectionTransport : IEngineIoConnectionTransport
{
    public RecordingConnectionTransport(string name = "polling")
    {
        Name = name;
    }

    public string Name { get; }

    public EngineIoConnection? Connection { get; set; }

    public List<EngineIoPacket> Sent { get; } = new();

    public List<EngineIoConnectionState> SendStates { get; } = new();

    public List<EngineIoConnectionState> CloseStates { get; } = new();

    public int CloseCount { get; private set; }

    public List<string> Events { get; } = new();

    public List<EngineIoPacketType> SentTypes => Sent.Select(packet => packet.Type).ToList();

    public Task SendPacketAsync(EngineIoPacket packet, CancellationToken cancellationToken = default)
    {
        Sent.Add(packet);
        var state = Connection?.State ?? EngineIoConnectionState.Opening;
        SendStates.Add(state);
        Events.Add($"send:{packet.Type}@{state}");
        return Task.CompletedTask;
    }

    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        CloseCount++;
        var state = Connection?.State ?? EngineIoConnectionState.Opening;
        CloseStates.Add(state);
        Events.Add($"close@{state}");
        return Task.CompletedTask;
    }
}

internal sealed class FakeEngineIoWebSocket : IEngineIoWebSocket
{
    private readonly Queue<EngineIoWebSocketMessage?> _inbound = new();

    public EngineIoConnection? Connection { get; set; }

    public bool IsOpen { get; set; } = true;

    public List<string> TextSent { get; } = new();

    public List<byte[]> BinarySent { get; } = new();

    public List<(int StatusCode, string? Reason)> CloseCalls { get; } = new();

    public List<EngineIoConnectionState> SendStates { get; } = new();

    public List<EngineIoConnectionState> CloseStates { get; } = new();

    public void Enqueue(EngineIoWebSocketMessage? message) => _inbound.Enqueue(message);

    public Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        return Task.FromResult(_inbound.Count > 0 ? _inbound.Dequeue() : null);
    }

    public Task SendTextAsync(string text, CancellationToken cancellationToken = default)
    {
        TextSent.Add(text);
        SendStates.Add(Connection?.State ?? EngineIoConnectionState.Opening);
        return Task.CompletedTask;
    }

    public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default)
    {
        BinarySent.Add(data.ToArray());
        SendStates.Add(Connection?.State ?? EngineIoConnectionState.Opening);
        return Task.CompletedTask;
    }

    public Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        CloseCalls.Add((statusCode, reason));
        CloseStates.Add(Connection?.State ?? EngineIoConnectionState.Opening);
        IsOpen = false;
        return Task.CompletedTask;
    }
}
