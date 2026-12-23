using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.TestHostApp;

internal sealed class FeatureScenario
{
    public FeatureScenario()
    {
        var options = new SocketIoServerOptions
        {
            Path = "/socket.io/",
            HttpCompression = true,
            PerMessageDeflate = true,
            ConnectionStateRecovery = new ConnectionStateRecoveryOptions
            {
                MaxDisconnectionDuration = 10_000,
                SkipMiddlewares = true,
            },
            AllowRequest = request =>
                request.Query.TryGetValue("deny", out var deny) && deny == "1"
                    ? EngineIoHandshakeError.Forbidden("denied-by-allow-request")
                    : null,
            AllowRequestAsync = async (request, cancellationToken) =>
            {
                await Task.Yield();
                cancellationToken.ThrowIfCancellationRequested();
                return request.Query.TryGetValue("deny-async", out var denyAsync) && denyAsync == "1"
                    ? EngineIoHandshakeError.Forbidden("denied-by-async-allow-request")
                    : null;
            },
        };
        Server = new SocketIoServer(options);
        Server.Engine.Use(async (request, next) =>
        {
            if (request.Query.TryGetValue("deny-middleware", out var deny) && deny == "1")
            {
                await next(EngineIoHandshakeError.Forbidden("denied-by-engine-middleware"));
                return;
            }

            await next();
        });
        Server.OnConnection(async socket =>
        {
            socket.On("echo", async context =>
            {
                if (context.Ack is not null)
                {
                    await context.Ack(context.Args).ConfigureAwait(false);
                }
            });
            socket.On("send-message", async context =>
            {
                await socket.SendAsync(new object?[] { "from-send" }).ConfigureAwait(false);
            });
            socket.On("drop", async context =>
            {
                if (context.Ack is not null)
                {
                    await context.Ack(Array.Empty<object?>()).ConfigureAwait(false);
                }

                if (socket.Conn is EngineIoConnection connection)
                {
                    _ = Task.Run(async () =>
                    {
                        await Task.Delay(50).ConfigureAwait(false);
                        await connection.CloseAsync().ConfigureAwait(false);
                        await Task.Delay(150).ConfigureAwait(false);
                        await Server.To("recovery-room")
                            .EmitAsync("missed", new object?[] { "after-drop" })
                            .ConfigureAwait(false);
                    });
                }
            });

            if (socket.Recovered)
            {
                var counter = socket.Data.TryGetPropertyValue("counter", out var value) && value is not null
                    ? value.GetValue<int>()
                    : -1;
                await socket.EmitAsync(
                        "recovered-state",
                        new object?[] { socket.Id, counter, socket.Rooms.Contains("recovery-room") })
                    .ConfigureAwait(false);
            }
            else
            {
                socket.Data["counter"] = 1;
                await socket.JoinAsync("recovery-room").ConfigureAwait(false);
                await socket.EmitAsync("welcome", new object?[] { "hello" }).ConfigureAwait(false);
            }
        });

        InitialServer = new SocketIoServer(new SocketIoServerOptions
        {
            Path = "/initial/",
            InitialPacket = "hello-initial",
            HttpCompression = false,
            PerMessageDeflate = false,
        });
    }

    public SocketIoServer Server { get; }

    public SocketIoServer InitialServer { get; }
}
