// 注册中心 QPS 调试指标 — 进程级单例计数器
// 所有累计计数器为 long + Interlocked，瞬时值（在途/排队）亦用 Interlocked 包裹。
// 放置于 Protocol 层（而非 App 层）：EngineIoConnection / SocketIoConnectionSession 等
// 协议层组件需写入计数器，而 Protocol 不能反向引用 App（会形成循环依赖）。
using System.Threading;

namespace Queeny.Registry.Protocol.Metrics;

/// <summary>
/// 进程级 QPS 调试指标单例。计数器线程安全，Snapshot() 返回一致性快照。
/// 生产用途：配合周期日志（RegistryHostedService）与 /metrics 端点定位性能瓶颈。
/// </summary>
public sealed class RegistryMetrics
{
    /// <summary>全局共享单例（生产代码统一经此访问）。</summary>
    public static RegistryMetrics Instance { get; } = new();

    // ---- 连接层 ----
    private long _connectionsAccepted;
    private long _connectionsClosed;
    private long _framesReceived;
    private long _framesSent;
    private long _writeQueueDepth;        // 瞬时：写锁等待者数
    private long _inFlightDispatches;     // 瞬时：在途消息处理器数
    private long _inFlightForwardCalls;   // 瞬时：在途转发调用数（等待 provider ack）

    // ---- 会话层 ----
    private long _inboundEvents;
    private long _inboundAcks;
    private long _outboundAckTimeouts;
    private long _outboundAcksIssued;

    // ---- 业务事件累计 ----
    private long _speCount;
    private long _fseCount;
    private long _sdipeCount;
    private long _spieCount;
    private long _scppeCount;
    private long _scpxpeCount;
    private long _scpeCount;
    private long _spieInFlight;           // 瞬时：$SPIE 在途代理调用数
    private long _spieTimeouts;
    private long _spieFailures;

    // ---- Redis 总线 ----
    private long _busPublishTotal;
    private long _busReceiveTotal;
    private long _busDroppedNonJson;
    private long _busDispatched;

    // ---- 连接层 ----

    public void IncrementConnectionsAccepted() => Interlocked.Increment(ref _connectionsAccepted);

    public void IncrementConnectionsClosed() => Interlocked.Increment(ref _connectionsClosed);

    public void IncrementFramesReceived() => Interlocked.Increment(ref _framesReceived);

    public void IncrementFramesSent() => Interlocked.Increment(ref _framesSent);

    public void IncrementWriteQueueDepth() => Interlocked.Increment(ref _writeQueueDepth);

    public void DecrementWriteQueueDepth() => Interlocked.Decrement(ref _writeQueueDepth);

    public void IncrementInFlightDispatches() => Interlocked.Increment(ref _inFlightDispatches);

    public void DecrementInFlightDispatches() => Interlocked.Decrement(ref _inFlightDispatches);

    public void IncrementInFlightForwardCalls() => Interlocked.Increment(ref _inFlightForwardCalls);

    public void DecrementInFlightForwardCalls() => Interlocked.Decrement(ref _inFlightForwardCalls);

    // ---- 会话层 ----

    public void IncrementInboundEvents() => Interlocked.Increment(ref _inboundEvents);

    public void IncrementInboundAcks() => Interlocked.Increment(ref _inboundAcks);

    public void IncrementOutboundAckTimeouts() => Interlocked.Increment(ref _outboundAckTimeouts);

    public void IncrementOutboundAcksIssued() => Interlocked.Increment(ref _outboundAcksIssued);

    // ---- 业务事件 ----

    public void IncrementSpe() => Interlocked.Increment(ref _speCount);

    public void IncrementFse() => Interlocked.Increment(ref _fseCount);

    public void IncrementSdipe() => Interlocked.Increment(ref _sdipeCount);

    public void IncrementSpie() => Interlocked.Increment(ref _spieCount);

    public void IncrementScppe() => Interlocked.Increment(ref _scppeCount);

    public void IncrementScpxpe() => Interlocked.Increment(ref _scpxpeCount);

    public void IncrementScpe() => Interlocked.Increment(ref _scpeCount);

    public void IncrementSpieInFlight() => Interlocked.Increment(ref _spieInFlight);

    public void DecrementSpieInFlight() => Interlocked.Decrement(ref _spieInFlight);

    public void IncrementSpieTimeouts() => Interlocked.Increment(ref _spieTimeouts);

    public void IncrementSpieFailures() => Interlocked.Increment(ref _spieFailures);

    // ---- Redis 总线 ----

    public void IncrementBusPublish() => Interlocked.Increment(ref _busPublishTotal);

    public void IncrementBusReceive() => Interlocked.Increment(ref _busReceiveTotal);

    public void IncrementBusDroppedNonJson() => Interlocked.Increment(ref _busDroppedNonJson);

    public void IncrementBusDispatched() => Interlocked.Increment(ref _busDispatched);

    /// <summary>读取全部计数器的一致性快照（瞬时值 + 累计值）。</summary>
    public RegistryMetricsSnapshot Snapshot() => new()
    {
        ConnectionsAccepted = Interlocked.Read(ref _connectionsAccepted),
        ConnectionsClosed = Interlocked.Read(ref _connectionsClosed),
        FramesReceived = Interlocked.Read(ref _framesReceived),
        FramesSent = Interlocked.Read(ref _framesSent),
        WriteQueueDepth = Interlocked.Read(ref _writeQueueDepth),
        InFlightDispatches = Interlocked.Read(ref _inFlightDispatches),
        InFlightForwardCalls = Interlocked.Read(ref _inFlightForwardCalls),
        InboundEvents = Interlocked.Read(ref _inboundEvents),
        InboundAcks = Interlocked.Read(ref _inboundAcks),
        OutboundAckTimeouts = Interlocked.Read(ref _outboundAckTimeouts),
        OutboundAcksIssued = Interlocked.Read(ref _outboundAcksIssued),
        SpeCount = Interlocked.Read(ref _speCount),
        FseCount = Interlocked.Read(ref _fseCount),
        SdipeCount = Interlocked.Read(ref _sdipeCount),
        SpieCount = Interlocked.Read(ref _spieCount),
        ScppeCount = Interlocked.Read(ref _scppeCount),
        ScpxpeCount = Interlocked.Read(ref _scpxpeCount),
        ScpeCount = Interlocked.Read(ref _scpeCount),
        SpieInFlight = Interlocked.Read(ref _spieInFlight),
        SpieTimeouts = Interlocked.Read(ref _spieTimeouts),
        SpieFailures = Interlocked.Read(ref _spieFailures),
        BusPublishTotal = Interlocked.Read(ref _busPublishTotal),
        BusReceiveTotal = Interlocked.Read(ref _busReceiveTotal),
        BusDroppedNonJson = Interlocked.Read(ref _busDroppedNonJson),
        BusDispatched = Interlocked.Read(ref _busDispatched)
    };
}

/// <summary>
/// RegistryMetrics 的一致性快照。累计计数器用于周期日志计算增量 QPS，
/// 瞬时值（WriteQueueDepth / InFlightDispatches / InFlightForwardCalls / SpieInFlight）
/// 直接反映当前负载。
/// </summary>
public sealed record RegistryMetricsSnapshot
{
    // 连接层
    public long ConnectionsAccepted { get; init; }
    public long ConnectionsClosed { get; init; }
    public long FramesReceived { get; init; }
    public long FramesSent { get; init; }
    public long WriteQueueDepth { get; init; }
    public long InFlightDispatches { get; init; }
    public long InFlightForwardCalls { get; init; }

    // 会话层
    public long InboundEvents { get; init; }
    public long InboundAcks { get; init; }
    public long OutboundAckTimeouts { get; init; }
    public long OutboundAcksIssued { get; init; }

    // 业务事件累计
    public long SpeCount { get; init; }
    public long FseCount { get; init; }
    public long SdipeCount { get; init; }
    public long SpieCount { get; init; }
    public long ScppeCount { get; init; }
    public long ScpxpeCount { get; init; }
    public long ScpeCount { get; init; }
    public long SpieInFlight { get; init; }
    public long SpieTimeouts { get; init; }
    public long SpieFailures { get; init; }

    // Redis 总线
    public long BusPublishTotal { get; init; }
    public long BusReceiveTotal { get; init; }
    public long BusDroppedNonJson { get; init; }
    public long BusDispatched { get; init; }
}
