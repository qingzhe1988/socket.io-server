using System.Globalization;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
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

app.UseWebSockets();
app.UseSocketIo(server);
app.MapGet("/health", () => "ok");

await app.StartAsync();
var port = new Uri(app.Urls.First()).Port;
Console.WriteLine($"BENCH_READY {port}");
await Console.Out.FlushAsync();
await app.WaitForShutdownAsync();
