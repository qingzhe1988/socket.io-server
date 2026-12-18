using System.Text.Json;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Metrics;

namespace Queeny.Registry.Protocol.SocketIo;

public class SocketIoConnectionSession
{
    private readonly EngineIoConnection _conn;
    private readonly Dictionary<string, Func<JsonElement[], Func<object[]?, Task>?, Task>> _handlers = new();
    private readonly AckRegistry _outboundAckRegistry = new();
    private int _outboundAckIdCounter;

    public string SocketId => _conn.Sid;
    public EngineIoConnection Connection => _conn;

    public int PendingAckCount => _outboundAckRegistry.Count;

    public SocketIoConnectionSession(EngineIoConnection conn)
    {
        _conn = conn;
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

        RegistryMetrics.Instance.IncrementOutboundAcksIssued();
        _outboundAckRegistry.Register(ackId, response =>
        {
            var result = response is { Length: > 0 } && response[0] is string s
                ? s
                : null;
            tcs.TrySetResult(result);
            return Task.CompletedTask;
        }, timeoutMs, _ =>
        {
            RegistryMetrics.Instance.IncrementOutboundAckTimeouts();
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
        RegistryMetrics.Instance.IncrementInboundEvents();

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
            ackResponder = async (ackArgs) =>
            {
                var ackJson = ackArgs != null && ackArgs.Length > 0
                    ? JsonSerializer.Serialize(ackArgs)
                    : "[]";
                var ackPacket = new SocketIoPacket(
                    SocketIoPacketType.Ack, "/", ackJson, ackId, 0);
                var eioPacket = new EngineIoPacket(
                    EngineIoPacketType.Message, ackPacket.Encode());
                await _conn.SendFrameAsync(eioPacket);
            };
        }

        await handler(eventArgs, ackResponder);
    }

    private async Task HandleAckAsync(SocketIoPacket packet)
    {
        RegistryMetrics.Instance.IncrementInboundAcks();

        if (!packet.Id.HasValue || string.IsNullOrEmpty(packet.Data))
            return;

        using var doc = JsonDocument.Parse(packet.Data);
        var root = doc.RootElement;
        if (root.ValueKind != JsonValueKind.Array)
            return;

        if (root.GetArrayLength() == 0)
        {
            await _outboundAckRegistry.InvokeAsync(packet.Id.Value, Array.Empty<object>());
            return;
        }

        var first = root[0];
        var arg = (object?)(first.ValueKind switch
        {
            JsonValueKind.String => first.GetString(),
            JsonValueKind.Number => first.GetDouble(),
            JsonValueKind.True => true,
            JsonValueKind.False => false,
            JsonValueKind.Null => null,
            _ => first.GetRawText()
        });

        await _outboundAckRegistry.InvokeAsync(
            packet.Id.Value,
            arg is not null ? new[] { arg } : Array.Empty<object>());
    }
}
