using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class EioProtocolSuiteScenario
{
    public EioProtocolSuiteScenario()
    {
        var options = new SocketIoServerOptions
        {
            Path = "/engine.io/",
            PingInterval = 300,
            PingTimeout = 200,
            MaxHttpBufferSize = 1_000_000,
            Cors = new SocketIoCorsOptions { Origin = "*" },
            Cookie = false,
            ServeClient = false,
        };
        Engine = new EngineIoServer(options);
        Engine.PacketReceived += OnPacketReceived;
    }

    public EngineIoServer Engine { get; }

    private void OnPacketReceived(EngineIoConnection connection, EngineIoPacket packet)
    {
        if (packet.Type != EngineIoPacketType.Message)
        {
            return;
        }

        _ = EchoAsync(connection, packet);
    }

    private static async Task EchoAsync(EngineIoConnection connection, EngineIoPacket packet)
    {
        try
        {
            var echo = packet.IsBinary
                ? new EngineIoPacket(EngineIoPacketType.Message, packet.BinaryData!)
                : new EngineIoPacket(EngineIoPacketType.Message, packet.Data);
            await connection.SendFrameAsync(echo).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Connection may close concurrently with the echo.
        }
    }
}

internal sealed class SioProtocolSuiteScenario
{
    public SioProtocolSuiteScenario()
    {
        var options = new SocketIoServerOptions
        {
            Path = "/socket.io/",
            ConnectTimeout = 1000,
            PingInterval = 300,
            PingTimeout = 200,
            MaxHttpBufferSize = 1_000_000,
            Cors = new SocketIoCorsOptions { Origin = "*" },
            Cookie = false,
            ServeClient = false,
        };
        Server = new SocketIoServer(options);
        ConfigureNamespace(Server.Sockets);
        ConfigureNamespace(Server.Of("/custom"));
    }

    public SocketIoServer Server { get; }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    private static void ConfigureNamespace(SocketIoNamespace @namespace)
    {
        @namespace.OnConnection(async socket =>
        {
            socket.On("message", async context =>
            {
                await socket.EmitAsync("message-back", context.Args).ConfigureAwait(false);
            });
            socket.On("message-with-ack", async context =>
            {
                if (context.Ack is not null)
                {
                    await context.Ack(context.Args).ConfigureAwait(false);
                }
            });
            await socket.EmitAsync("auth", new object?[] { socket.Handshake.Auth }).ConfigureAwait(false);
        });
    }
}

internal static class RawEngineIoHost
{
    public static IApplicationBuilder UseRawEngineIo(this IApplicationBuilder app, EngineIoServer engine)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentNullException.ThrowIfNull(engine);
        return app.Use(next => new RawEngineIoMiddleware(next, engine).InvokeAsync);
    }

    private sealed class RawEngineIoMiddleware
    {
        private static readonly UTF8Encoding StrictUtf8 =
            new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);

        private readonly RequestDelegate _next;
        private readonly EngineIoServer _engine;

        public RawEngineIoMiddleware(RequestDelegate next, EngineIoServer engine)
        {
            _next = next;
            _engine = engine;
        }

        public async Task InvokeAsync(HttpContext context)
        {
            var requestPath = context.Request.Path.Value ?? "/";
            var rawTarget = context.Features.Get<IHttpRequestFeature>()?.RawTarget;
            var queryString = string.Empty;
            if (!string.IsNullOrEmpty(rawTarget))
            {
                var question = rawTarget.IndexOf('?');
                if (question >= 0)
                {
                    requestPath = rawTarget[..question];
                    queryString = rawTarget[(question + 1)..];
                }
                else
                {
                    requestPath = rawTarget;
                }
            }
            else if (context.Request.QueryString.HasValue)
            {
                queryString = context.Request.QueryString.Value!.TrimStart('?');
            }

            var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
            foreach (var header in context.Request.Headers)
            {
                headers[header.Key] = header.Value.ToString();
            }

            var isUpgrade = IsWebSocketUpgradeRequest(context);
            var request = new EngineIoHttpRequest
            {
                Method = context.Request.Method,
                Path = requestPath,
                QueryString = queryString,
                Query = ParseQuery(queryString),
                Headers = headers,
                Body = context.Request.Body,
                ContentLength = context.Request.ContentLength is >= 0 ? context.Request.ContentLength : null,
                RemoteAddress = context.Connection.RemoteIpAddress?.ToString() ?? string.Empty,
                Secure = context.Request.IsHttps,
                RequestAborted = context.RequestAborted,
            };

            if (!_engine.MatchesPath(request))
            {
                await _next(context).ConfigureAwait(false);
                return;
            }

            var limitFeature = context.Features.Get<IHttpMaxRequestBodySizeFeature>();
            if (limitFeature is not null && !limitFeature.IsReadOnly)
            {
                limitFeature.MaxRequestBodySize = _engine.Options.MaxHttpBufferSize;
            }

            if (!isUpgrade)
            {
                var response = await _engine.ProcessHttpRequestAsync(request, context.RequestAborted).ConfigureAwait(false);
                await WriteResponseAsync(context, response).ConfigureAwait(false);
                return;
            }

            var probe = await _engine.ProcessHttpRequestAsync(request, context.RequestAborted).ConfigureAwait(false);
            if (probe.StatusCode != StatusCodes.Status200OK)
            {
                await WriteResponseAsync(context, probe).ConfigureAwait(false);
                return;
            }

            var webSocketFeature = context.Features.Get<IHttpWebSocketFeature>();
            if (webSocketFeature is null || !webSocketFeature.IsWebSocketRequest)
            {
                context.Response.StatusCode = StatusCodes.Status400BadRequest;
                context.Response.ContentLength = 0;
                return;
            }

            WebSocket webSocket;
            try
            {
                webSocket = await webSocketFeature
                    .AcceptAsync(new WebSocketAcceptContext { KeepAliveInterval = Timeout.InfiniteTimeSpan })
                    .ConfigureAwait(false);
            }
            catch (Exception)
            {
                if (!context.Response.HasStarted)
                {
                    context.Response.StatusCode = StatusCodes.Status400BadRequest;
                    context.Response.ContentLength = 0;
                }

                return;
            }

            try
            {
                await _engine
                    .ProcessWebSocketAsync(
                        request,
                        new TestHostEngineIoWebSocket(webSocket, _engine.Options.MaxHttpBufferSize, StrictUtf8),
                        context.RequestAborted)
                    .ConfigureAwait(false);
            }
            finally
            {
                try
                {
                    if (webSocket.State is WebSocketState.Open or WebSocketState.CloseReceived)
                    {
                        await webSocket
                            .CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None)
                            .ConfigureAwait(false);
                    }
                }
                catch
                {
                }

                if (webSocket.State != WebSocketState.Aborted)
                {
                    webSocket.Dispose();
                }
            }
        }

        private static async Task WriteResponseAsync(HttpContext context, EngineIoHttpResponse response)
        {
            context.Response.StatusCode = response.StatusCode;
            foreach (var header in response.Headers)
            {
                context.Response.Headers[header.Key] = header.Value;
            }

            if (!string.IsNullOrEmpty(response.ContentType) && !context.Response.Headers.ContainsKey("Content-Type"))
            {
                context.Response.ContentType = response.ContentType;
            }

            if (response.Body.Length > 0)
            {
                if (!context.Response.Headers.ContainsKey("Content-Length"))
                {
                    context.Response.ContentLength = response.Body.Length;
                }

                await context.Response.Body.WriteAsync(response.Body, context.RequestAborted).ConfigureAwait(false);
            }
            else if (response.StatusCode is not (StatusCodes.Status204NoContent or StatusCodes.Status304NotModified)
                     && !context.Response.Headers.ContainsKey("Content-Length"))
            {
                context.Response.ContentLength = 0;
            }
        }

        private static bool IsWebSocketUpgradeRequest(HttpContext context)
        {
            return context.Request.Headers.TryGetValue("Upgrade", out var upgrade)
                && upgrade.ToString().Contains("websocket", StringComparison.OrdinalIgnoreCase)
                && context.Request.Headers.TryGetValue("Connection", out var connection)
                && connection.ToString().Contains("upgrade", StringComparison.OrdinalIgnoreCase);
        }

        private static IReadOnlyDictionary<string, string> ParseQuery(string queryString)
        {
            var query = new Dictionary<string, string>(StringComparer.Ordinal);
            if (string.IsNullOrEmpty(queryString))
            {
                return query;
            }

            foreach (var part in queryString.Split('&', StringSplitOptions.RemoveEmptyEntries))
            {
                var equals = part.IndexOf('=');
                var rawKey = equals >= 0 ? part[..equals] : part;
                var rawValue = equals >= 0 ? part[(equals + 1)..] : string.Empty;
                var key = Uri.UnescapeDataString(rawKey.Replace('+', ' '));
                var value = Uri.UnescapeDataString(rawValue.Replace('+', ' '));
                if (!query.ContainsKey(key))
                {
                    query[key] = value;
                }
            }

            return query;
        }
    }
}

internal sealed class TestHostEngineIoWebSocket : IEngineIoWebSocket
{
    private readonly WebSocket _webSocket;
    private readonly long? _maxPayload;
    private readonly UTF8Encoding _strictUtf8;
    private readonly SemaphoreSlim _sendLock = new(1, 1);

    public TestHostEngineIoWebSocket(WebSocket webSocket, long? maxPayload, UTF8Encoding strictUtf8)
    {
        _webSocket = webSocket ?? throw new ArgumentNullException(nameof(webSocket));
        if (maxPayload is <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(maxPayload),
                maxPayload,
                "Max payload must be null (unbounded) or a positive byte count.");
        }

        _maxPayload = maxPayload;
        _strictUtf8 = strictUtf8 ?? throw new ArgumentNullException(nameof(strictUtf8));
        if (_strictUtf8.DecoderFallback is not DecoderExceptionFallback)
        {
            throw new ArgumentException(
                "A strict UTF-8 decoder with exception fallback is required.",
                nameof(strictUtf8));
        }
    }

    public bool IsOpen => _webSocket.State == WebSocketState.Open;

    public async Task<EngineIoWebSocketMessage?> ReceiveAsync(CancellationToken cancellationToken = default)
    {
        var state = _webSocket.State;
        if (state is WebSocketState.Closed or WebSocketState.Aborted)
        {
            return null;
        }

        var buffer = new byte[8 * 1024];
        using var payload = new MemoryStream();
        long messageLength = 0;
        while (true)
        {
            var receiveBuffer = new ArraySegment<byte>(buffer, 0, GetReceiveBufferSize(messageLength));
            var result = await _webSocket
                .ReceiveAsync(receiveBuffer, cancellationToken)
                .ConfigureAwait(false);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                int? closeStatus = result.CloseStatus.HasValue ? (int)result.CloseStatus.Value : null;
                return EngineIoWebSocketMessage.Close(closeStatus, result.CloseStatusDescription);
            }

            var nextLength = messageLength + result.Count;
            if (_maxPayload is { } maxPayload && nextLength > maxPayload)
            {
                throw await CloseAndCreatePayloadTooLargeExceptionAsync(nextLength, maxPayload).ConfigureAwait(false);
            }

            payload.Write(buffer, 0, result.Count);
            messageLength = nextLength;
            if (!result.EndOfMessage)
            {
                continue;
            }

            if (result.MessageType == WebSocketMessageType.Text)
            {
                string text;
                try
                {
                    text = _strictUtf8.GetString(
                        payload.GetBuffer(),
                        0,
                        checked((int)payload.Length));
                }
                catch (DecoderFallbackException)
                {
                    throw await CloseAndCreateInvalidUtf8ExceptionAsync().ConfigureAwait(false);
                }

                return EngineIoWebSocketMessage.FromText(text);
            }

            return EngineIoWebSocketMessage.FromBinary(payload.ToArray());
        }
    }

    private int GetReceiveBufferSize(long messageLength)
    {
        if (_maxPayload is not { } maxPayload)
        {
            return 8 * 1024;
        }

        var remaining = maxPayload - messageLength;
        return remaining >= 8 * 1024
            ? 8 * 1024
            : (int)(remaining + 1);
    }

    private async Task<EngineIoWebSocketPayloadTooLargeException> CloseAndCreatePayloadTooLargeExceptionAsync(
        long payloadLength,
        long maxPayload)
    {
        try
        {
            await CloseAsync(WebSocketTransport.MessageTooBigStatus, string.Empty, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // The payload error is still reported to the caller even if the host close fails.
        }

        return new EngineIoWebSocketPayloadTooLargeException(payloadLength, maxPayload);
    }

    private async Task<InvalidDataException> CloseAndCreateInvalidUtf8ExceptionAsync()
    {
        try
        {
            await CloseAsync(WebSocketTransport.InvalidPayloadStatus, string.Empty, CancellationToken.None)
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Protocol error handling is best-effort and must still surface the frame error.
        }

        return new InvalidDataException("Text frame contains invalid UTF-8.");
    }

    public Task SendTextAsync(string text, CancellationToken cancellationToken = default) =>
        SendAsync(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text, cancellationToken);

    public Task SendBinaryAsync(ReadOnlyMemory<byte> data, CancellationToken cancellationToken = default) =>
        SendAsync(data.ToArray(), WebSocketMessageType.Binary, cancellationToken);

    public async Task CloseAsync(int statusCode, string? reason = null, CancellationToken cancellationToken = default)
    {
        await _sendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_webSocket.State is not (WebSocketState.Open or WebSocketState.CloseReceived))
            {
                return;
            }

            try
            {
                await _webSocket
                    .CloseOutputAsync(MapCloseStatus(statusCode), reason ?? string.Empty, cancellationToken)
                    .ConfigureAwait(false);
            }
            catch (ArgumentException)
            {
                _webSocket.Abort();
            }
            catch (WebSocketException)
            {
                _webSocket.Abort();
            }
        }
        finally
        {
            _sendLock.Release();
        }
    }

    private async Task SendAsync(byte[] data, WebSocketMessageType type, CancellationToken cancellationToken)
    {
        await _sendLock.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_webSocket.State == WebSocketState.Open)
            {
                await _webSocket
                    .SendAsync(data, type, endOfMessage: true, cancellationToken)
                    .ConfigureAwait(false);
            }
        }
        finally
        {
            _sendLock.Release();
        }
    }

    private static WebSocketCloseStatus MapCloseStatus(int statusCode)
    {
        if (statusCode is 1000 or 0 or 1005 or 1006 or 1015)
        {
            return WebSocketCloseStatus.NormalClosure;
        }

        if (Enum.IsDefined(typeof(WebSocketCloseStatus), statusCode))
        {
            return (WebSocketCloseStatus)statusCode;
        }

        return WebSocketCloseStatus.NormalClosure;
    }
}
