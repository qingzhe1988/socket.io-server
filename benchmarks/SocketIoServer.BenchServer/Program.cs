using System.Globalization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.Logging;
using SocketIo.Protocol.AspNetCore;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

var builder = WebApplication.CreateBuilder(args);
builder.Logging.ClearProviders();
builder.WebHost.UseUrls("http://127.0.0.1:0");

await using var app = builder.Build();

var server = new SocketIoServer(new SocketIoServerOptions
{
    Path = "/socket.io/",
    HttpCompression = false,
    PerMessageDeflate = false,
    MaxHttpBufferSize = 1_000_000,
});
var benchRoom = server.To("bench");

server.OnConnection(socket =>
{
    socket.On("join", async context =>
    {
        var room = context.Args.Length > 0 ? context.Args[0]?.ToString() ?? "bench" : "bench";
        await socket.JoinAsync(room);
        if (context.Ack is not null)
        {
            await context.Ack(Array.Empty<object?>());
        }
    });

    socket.On("echo", async context =>
    {
        if (context.Ack is not null)
        {
            await context.Ack(context.Args);
        }
    });

    socket.On("broadcast", async context =>
    {
        var count = context.Args.Length > 0
            ? Convert.ToInt32(context.Args[0]?.ToString(), CultureInfo.InvariantCulture)
            : 0;
        var payload = context.Args.Length > 1 ? context.Args[1] : null;
        for (var i = 0; i < count; i++)
        {
            await benchRoom.EmitAsync("bench-broadcast", new object?[] { payload });
        }

        if (context.Ack is not null)
        {
            await context.Ack(Array.Empty<object?>());
        }
    });

    return Task.CompletedTask;
});

var memoryTracker = new BenchMemoryTracker();
using var memoryTimer = new Timer(_ => memoryTracker.Sample(), null, TimeSpan.FromMilliseconds(50), TimeSpan.FromMilliseconds(50));

app.UseWebSockets();
app.UseSocketIo(server);
app.MapGet("/health", () => "ok");
app.MapGet("/bench-memory", (HttpRequest request) =>
{
    var reset = string.Equals(request.Query["reset"].ToString(), "true", StringComparison.OrdinalIgnoreCase);
    var snapshot = memoryTracker.GetSnapshot(reset);
    return Results.Json(new
    {
        server = "csharp",
        rssBytes = snapshot.RssBytes,
        peakRssBytes = snapshot.PeakRssBytes,
        gcHeapBytes = snapshot.GcHeapBytes,
        peakGcHeapBytes = snapshot.PeakGcHeapBytes,
        allocatedBytes = snapshot.AllocatedBytes,
        gen0Collections = snapshot.Gen0Collections,
        gen1Collections = snapshot.Gen1Collections,
        gen2Collections = snapshot.Gen2Collections,
    });
});

await app.StartAsync();
var port = new Uri(app.Urls.First()).Port;
Console.WriteLine($"BENCH_READY {port}");
await Console.Out.FlushAsync();
await app.WaitForShutdownAsync();

internal sealed record BenchMemorySnapshot(
    long RssBytes,
    long PeakRssBytes,
    long GcHeapBytes,
    long PeakGcHeapBytes,
    long AllocatedBytes,
    int Gen0Collections,
    int Gen1Collections,
    int Gen2Collections);

internal sealed class BenchMemoryTracker
{
    private readonly object _gate = new();
    private long _peakRssBytes;
    private long _peakGcHeapBytes;
    private long _allocatedBase;
    private int _gen0Base;
    private int _gen1Base;
    private int _gen2Base;

    public BenchMemoryTracker()
    {
        var rss = Environment.WorkingSet;
        var heap = GC.GetTotalMemory(false);
        _peakRssBytes = rss;
        _peakGcHeapBytes = heap;
        _allocatedBase = GC.GetTotalAllocatedBytes(false);
        _gen0Base = GC.CollectionCount(0);
        _gen1Base = GC.CollectionCount(1);
        _gen2Base = GC.CollectionCount(2);
    }

    public void Sample()
    {
        var rss = Environment.WorkingSet;
        var heap = GC.GetTotalMemory(false);
        lock (_gate)
        {
            if (rss > _peakRssBytes)
            {
                _peakRssBytes = rss;
            }

            if (heap > _peakGcHeapBytes)
            {
                _peakGcHeapBytes = heap;
            }
        }
    }

    public BenchMemorySnapshot GetSnapshot(bool reset)
    {
        var rss = Environment.WorkingSet;
        var heap = GC.GetTotalMemory(false);
        var allocated = GC.GetTotalAllocatedBytes(false);
        var gen0 = GC.CollectionCount(0);
        var gen1 = GC.CollectionCount(1);
        var gen2 = GC.CollectionCount(2);
        lock (_gate)
        {
            if (reset)
            {
                _peakRssBytes = rss;
                _peakGcHeapBytes = heap;
                _allocatedBase = allocated;
                _gen0Base = gen0;
                _gen1Base = gen1;
                _gen2Base = gen2;
            }
            else
            {
                if (rss > _peakRssBytes)
                {
                    _peakRssBytes = rss;
                }

                if (heap > _peakGcHeapBytes)
                {
                    _peakGcHeapBytes = heap;
                }
            }

            return new BenchMemorySnapshot(
                rss,
                _peakRssBytes,
                heap,
                _peakGcHeapBytes,
                allocated - _allocatedBase,
                gen0 - _gen0Base,
                gen1 - _gen1Base,
                gen2 - _gen2Base);
        }
    }
}
