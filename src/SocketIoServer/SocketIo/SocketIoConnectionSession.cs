using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Diagnostics;
using Queeny.Registry.Protocol.EngineIo;

namespace Queeny.Registry.Protocol.SocketIo;

public class SocketIoConnectionSession
{
    private readonly EngineIoConnection _conn;
    private readonly ISocketIoDiagnostics _diagnostics;
    private readonly Dictionary<string, Func<JsonElement[], Func<object[]?, Task>?, Task>> _handlers = new();
    private readonly AckRegistry _outboundAckRegistry = new();
    private int _outboundAckIdCounter;

    public string SocketId => _conn.Sid;
    public EngineIoConnection Connection => _conn;

    public int PendingAckCount => _outboundAckRegistry.Count;

    public SocketIoConnectionSession(EngineIoConnection conn)
        : this(conn, conn?.Options.Diagnostics ?? NoOpSocketIoDiagnostics.Instance)
    {
    }

    internal SocketIoConnectionSession(EngineIoConnection conn, ISocketIoDiagnostics diagnostics)
    {
        _conn = conn;
        _diagnostics = diagnostics ?? throw new ArgumentNullException(nameof(diagnostics));
    }

    public void On(string eventName, Func<JsonElement[], Func<object[]?, Task>?, Task> handler)
    {
        _handlers[eventName] = handler;
    }

    public async Task HandlePacketAsync(SocketIoPacket packet)
    {
        switch (packet.Type)
        {
            case SocketIoPacketType.Event:
                await HandleEventAsync(packet);
                break;
            case SocketIoPacketType.Ack:
                await HandleAckAsync(packet);
                break;
            case SocketIoPacketType.Disconnect:
                break;
        }
    }

    public async Task<string?> SendEventWithAckAsync(string eventName, object[] args, int timeoutMs)
    {
        var ackId = Interlocked.Increment(ref _outboundAckIdCounter) - 1;
        var tcs = new TaskCompletionSource<string?>(TaskCreationOptions.RunContinuationsAsynchronously);

        _outboundAckRegistry.Register(ackId, response =>
        {
            var result = response is { Length: > 0 } && response[0] is string s
                ? s
                : null;
            tcs.TrySetResult(result);
            return Task.CompletedTask;
        }, timeoutMs, _ =>
        {
            _diagnostics.AckTimeout("socket");
            tcs.TrySetResult(null);
        });

        var eventArgs = new object[1 + args.Length];
        eventArgs[0] = eventName;
        Array.Copy(args, 0, eventArgs, 1, args.Length);

        var dataJson = JsonSerializer.Serialize(eventArgs);
        var packet = new SocketIoPacket(SocketIoPacketType.Event, "/", dataJson, ackId, 0);
        var eioPacket = new EngineIoPacket(EngineIoPacketType.Message, packet.Encode());
        await _conn.SendFrameAsync(eioPacket);

        try
        {
            return await tcs.Task;
        }
        finally
        {
            _outboundAckRegistry.Remove(ackId);
        }
    }

    public async Task SendEventAsync(string eventName, params object[] args)
    {
        var eventArgs = new object[1 + args.Length];
        eventArgs[0] = eventName;
        Array.Copy(args, 0, eventArgs, 1, args.Length);

        var dataJson = JsonSerializer.Serialize(eventArgs);
        var packet = new SocketIoPacket(SocketIoPacketType.Event, "/", dataJson, null, 0);
        var eioPacket = new EngineIoPacket(EngineIoPacketType.Message, packet.Encode());
        await _conn.SendFrameAsync(eioPacket);
    }

    private async Task HandleEventAsync(SocketIoPacket packet)
    {
        if (string.IsNullOrEmpty(packet.Data))
            return;

        using var doc = JsonDocument.Parse(packet.Data);
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Array || root.GetArrayLength() == 0)
            return;

        var elements = root.EnumerateArray().ToArray();
        var eventName = elements[0].GetString();
        if (eventName == null || !_handlers.TryGetValue(eventName, out var handler))
            return;

        var eventArgs = elements.Length > 1 ? elements[1..] : Array.Empty<JsonElement>();

        Func<object[]?, Task>? ackResponder = null;
        if (packet.Id.HasValue)
        {
            var ackId = packet.Id.Value;
            var ackNamespace = packet.Namespace;
            var ackInvoked = 0;
            ackResponder = async (ackArgs) =>
            {
                if (Interlocked.Exchange(ref ackInvoked, 1) != 0)
                {
                    return;
                }

                if (_conn is null || _conn.IsClosed)
                {
                    return;
                }

                var ackJson = ackArgs != null && ackArgs.Length > 0
                    ? JsonSerializer.Serialize(ackArgs)
                    : "[]";
                var ackPacket = new SocketIoPacket(
                    SocketIoPacketType.Ack, ackNamespace, ackJson, ackId, 0);
                var eioPacket = new EngineIoPacket(
                    EngineIoPacketType.Message, ackPacket.Encode());
                if (_conn.IsClosed)
                {
                    return;
                }

                await _conn.SendFrameAsync(eioPacket);
            };
        }

        await handler(eventArgs, ackResponder);
    }

    private async Task HandleAckAsync(SocketIoPacket packet)
    {
        if (!packet.Id.HasValue || string.IsNullOrEmpty(packet.Data))
            return;

        using var doc = JsonDocument.Parse(packet.Data);
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Array)
            return;

        var args = new object[root.GetArrayLength()];
        var index = 0;
        foreach (var element in root.EnumerateArray())
        {
            args[index++] = ProtocolValue.FromJsonElement(element)!;
        }

        await _outboundAckRegistry.InvokeAsync(packet.Id.Value, args);
    }
}
