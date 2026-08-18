// Engine.IO 连接 — 表示一条 WebSocket 连接的状态机
using System.Net.WebSockets;
using System.Text;
using Queeny.Registry.Protocol.Metrics;

namespace Queeny.Registry.Protocol.EngineIo;

public class EngineIoConnection : IAsyncDisposable
{
    private const int PingIntervalMs = 25000;
    private const int PingTimeoutMs = 60000;
    private const int MaxPayload = 104857600;

    private readonly SemaphoreSlim _writeLock = new(1, 1);
    private readonly CancellationTokenSource _shutdownCts = new();
    private CancellationTokenSource? _pingTimeoutCts;
    private Task? _pingLoopTask;

    public string Sid { get; }
    public WebSocket WebSocket { get; }
    public bool IsClosed { get; private set; }
    public DateTime LastActive { get; private set; }

    public event Func<EngineIoPacket, Task>? OnMessageReceived;

    public EngineIoConnection(string sid, WebSocket webSocket)
    {
        Sid = sid;
        WebSocket = webSocket;
        LastActive = DateTime.UtcNow;
    }

    public async Task SendOpenPacketAsync()
    {
        var payload = $"{{\"sid\":\"{Sid}\",\"upgrades\":[],\"pingInterval\":{PingIntervalMs},\"pingTimeout\":{PingTimeoutMs},\"maxPayload\":{MaxPayload}}}";
        await SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Open, payload));
    }

    public async Task SendFrameAsync(EngineIoPacket packet)
    {
        if (IsClosed) return;

        var encoded = packet.Encode();
        var bytes = Encoding.UTF8.GetBytes(encoded);

        RegistryMetrics.Instance.IncrementWriteQueueDepth();
        await _writeLock.WaitAsync(_shutdownCts.Token);
        try
        {
            if (WebSocket.State == WebSocketState.Open)
            {
                await WebSocket.SendAsync(
                    new ArraySegment<byte>(bytes),
                    WebSocketMessageType.Text,
                    endOfMessage: true,
                    _shutdownCts.Token);
            }
        }
        finally
        {
            _writeLock.Release();
            RegistryMetrics.Instance.DecrementWriteQueueDepth();
            RegistryMetrics.Instance.IncrementFramesSent();
        }
    }

    public async Task ReceiveLoopAsync()
    {
        _pingLoopTask = PingLoopAsync();

        var buffer = new byte[4096];

        while (WebSocket.State == WebSocketState.Open && !_shutdownCts.IsCancellationRequested)
        {
            using var ms = new MemoryStream();
            WebSocketReceiveResult result;

            do
            {
                result = await WebSocket.ReceiveAsync(
                    new ArraySegment<byte>(buffer), _shutdownCts.Token);

                if (result.MessageType == WebSocketMessageType.Close)
                {
                    await CloseAsync();
                    return;
                }

                ms.Write(buffer, 0, result.Count);

                if (ms.Length > MaxPayload)
                {
                    await CloseAsync();
                    return;
                }
            } while (!result.EndOfMessage);

            if (result.MessageType == WebSocketMessageType.Text)
            {
                var text = Encoding.UTF8.GetString(ms.GetBuffer(), 0, (int)ms.Length);
                LastActive = DateTime.UtcNow;

                RegistryMetrics.Instance.IncrementFramesReceived();
                var packet = EngineIoPacket.Decode(text);

                ResetPingTimeout();

                switch (packet.Type)
                {
                    case EngineIoPacketType.Pong:
                        // pong 已收到, 定时器已在 ResetPingTimeout 中重置
                        break;

                    case EngineIoPacketType.Close:
                        await CloseAsync();
                        return;

                    case EngineIoPacketType.Message:
                        var handler = OnMessageReceived;
                        if (handler != null)
                        {
                            RegistryMetrics.Instance.IncrementInFlightDispatches();
                            _ = DispatchMessageAsync(handler, packet);
                        }
                        break;

                    case EngineIoPacketType.Ping:
                        await SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Pong, ""));
                        break;
                }
            }
        }
    }

    private static async Task DispatchMessageAsync(Func<EngineIoPacket, Task> handler, EngineIoPacket packet)
    {
        try
        {
            await handler(packet);
        }
        catch (Exception ex)
        {
            Console.Error.WriteLine($"[EngineIoConnection] Unhandled message exception: {ex}");
        }
        finally
        {
            RegistryMetrics.Instance.DecrementInFlightDispatches();
        }
    }

    private async Task PingLoopAsync()
    {
        ResetPingTimeout();

        using var pingTimer = new PeriodicTimer(TimeSpan.FromMilliseconds(PingIntervalMs));

        while (await pingTimer.WaitForNextTickAsync(_shutdownCts.Token))
        {
            if (IsClosed || WebSocket.State != WebSocketState.Open) break;

            await SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Ping, ""));

            ResetPingTimeout();
        }
    }

    private void ResetPingTimeout()
    {
        var oldCts = Interlocked.Exchange(ref _pingTimeoutCts, new CancellationTokenSource());
        try { oldCts?.Cancel(); } catch { }
        try { oldCts?.Dispose(); } catch { }

        var cts = _pingTimeoutCts!;
        _ = Task.Run(async () =>
        {
            try
            {
                await Task.Delay(PingTimeoutMs, cts.Token);
                await CloseAsync();
            }
            catch (OperationCanceledException) { }
        });
    }

    public async Task CloseAsync()
    {
        if (IsClosed) return;
        IsClosed = true;

        try
        {
            await _shutdownCts.CancelAsync();
        }
        catch { }

        try
        {
            await SendFrameAsync(new EngineIoPacket(EngineIoPacketType.Close, ""));
        }
        catch { }

        try
        {
            if (WebSocket.State == WebSocketState.Open)
            {
                await WebSocket.CloseAsync(
                    WebSocketCloseStatus.NormalClosure, "Closing", CancellationToken.None);
            }
        }
        catch { }
    }

    public async ValueTask DisposeAsync()
    {
        await CloseAsync();
        _shutdownCts.Dispose();
        try { _pingTimeoutCts?.Dispose(); } catch { }
        _writeLock.Dispose();
        WebSocket.Dispose();
    }
}
