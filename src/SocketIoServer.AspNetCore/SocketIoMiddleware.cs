using System.Net.WebSockets;
using System.Text;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Http.Features;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Path-scoped middleware translating ASP.NET Core HTTP requests and WebSocket upgrades to the
/// host-agnostic Engine.IO seam, leaving unmatched requests to downstream middleware.
/// </summary>
internal sealed class SocketIoMiddleware
{
    private const string MissingWebSocketsMessage =
        "Socket.IO WebSocket upgrades require the ASP.NET Core WebSockets middleware. " +
        "Call 'app.UseWebSockets()' before 'app.UseSocketIo(...)' in the request pipeline.";

    private const long ChunkedEncodingWorstCaseRatio = 6;
    private const long ChunkedEncodingTerminatorBytes = 5;

    private readonly RequestDelegate _next;
    private readonly ISocketIoServer _serverContract;
    private readonly string _effectivePath;
    private readonly string _corePath;
    private readonly long? _maxHttpBufferSize;
    private readonly UTF8Encoding _strictUtf8 =
        new(encoderShouldEmitUTF8Identifier: false, throwOnInvalidBytes: true);
    private readonly SocketIoCorsOptions? _cors;

    public SocketIoMiddleware(RequestDelegate next, SocketIoServer server, string effectivePath)
    {
        _next = next ?? throw new ArgumentNullException(nameof(next));
        _serverContract = server ?? throw new ArgumentNullException(nameof(server));
        _effectivePath = effectivePath ?? throw new ArgumentNullException(nameof(effectivePath));
        _corePath = server.Options.NormalizedPath;
        _maxHttpBufferSize = server.Options.MaxHttpBufferSize;
        _cors = server.Options.Cors;
    }

    public async Task InvokeAsync(HttpContext context)
    {
        ArgumentNullException.ThrowIfNull(context);

        var (requestPath, queryString) = GetRawPathAndQuery(context);
        var requestUrl = string.IsNullOrEmpty(queryString) ? requestPath : requestPath + "?" + queryString;
        if (!EngineIoPathMatcher.Matches(requestUrl, _effectivePath))
        {
            await _next(context).ConfigureAwait(false);
            return;
        }

        ApplyRequestBodyLimit(context);

        var corePath = ResolveCorePath(requestPath);
        var request = CreateEngineIoRequest(context, corePath, queryString);
        if (IsWebSocketUpgradeRequest(context))
        {
            await HandleWebSocketAsync(context, request).ConfigureAwait(false);
            return;
        }

        var response = await _serverContract.Engine
            .ProcessHttpRequestAsync(request, context.RequestAborted)
            .ConfigureAwait(false);
        await WriteResponseAsync(context, response).ConfigureAwait(false);
    }

    private async Task HandleWebSocketAsync(HttpContext context, EngineIoHttpRequest request)
    {
        var engine = _serverContract.Engine;
        var probe = await engine
            .ProcessHttpRequestAsync(request, context.RequestAborted)
            .ConfigureAwait(false);

        if (probe.StatusCode != StatusCodes.Status200OK)
        {
            await WriteResponseAsync(context, probe).ConfigureAwait(false);
            return;
        }

        var webSocketFeature = context.Features.Get<IHttpWebSocketFeature>();
        if (webSocketFeature is null)
        {
            if (!LooksLikeValidWebSocketRequest(context.Request))
            {
                await WriteBadRequestAsync(context).ConfigureAwait(false);
                return;
            }

            throw new InvalidOperationException(MissingWebSocketsMessage);
        }

        if (!webSocketFeature.IsWebSocketRequest)
        {
            await WriteBadRequestAsync(context).ConfigureAwait(false);
            return;
        }

        WebSocket webSocket;
        IReadOnlyList<string> appliedHeaders = Array.Empty<string>();
        try
        {
            appliedHeaders = HostOptionsObservability.ApplyWebSocketResponseHeaders(context, request, _cors);
            webSocket = await webSocketFeature
                .AcceptAsync(new WebSocketAcceptContext { KeepAliveInterval = Timeout.InfiniteTimeSpan })
                .ConfigureAwait(false);
        }
        catch (Exception exception) when (exception is InvalidOperationException or WebSocketException)
        {
            if (!context.Response.HasStarted)
            {
                HostOptionsObservability.RemoveResponseHeaders(context, appliedHeaders);
                await WriteBadRequestAsync(context).ConfigureAwait(false);
                return;
            }

            throw;
        }

        try
        {
            var adapter = new AspNetCoreEngineIoWebSocket(webSocket, _maxHttpBufferSize, _strictUtf8);
            await engine
                .ProcessWebSocketAsync(request, adapter, context.RequestAborted)
                .ConfigureAwait(false);
        }
        finally
        {
            try
            {
                if (webSocket.State == WebSocketState.Open)
                {
                    await webSocket
                        .CloseOutputAsync(WebSocketCloseStatus.NormalClosure, "Closing", CancellationToken.None)
                        .ConfigureAwait(false);
                }
                else if (webSocket.State == WebSocketState.CloseReceived)
                {
                    await webSocket
                        .CloseOutputAsync(WebSocketCloseStatus.NormalClosure, null, CancellationToken.None)
                        .ConfigureAwait(false);
                }
            }
            catch (Exception)
            {
                // The connection is already gone or aborted; disposal below releases the socket.
            }

            if (webSocket.State != WebSocketState.Aborted)
            {
                // Disposing an aborted WebSocket makes ASP.NET Core's AbortStream call
                // HttpContext.Abort (TCP RST), which can discard an already-sent close frame such as
                // the host-generated invalid-UTF8 1007. Let Kestrel tear down the upgraded request.
                webSocket.Dispose();
            }
        }
    }

    private string ResolveCorePath(string requestPath)
    {
        if (string.Equals(_effectivePath, _corePath, StringComparison.Ordinal))
        {
            return requestPath;
        }

        var remainder = requestPath.StartsWith(_effectivePath, StringComparison.Ordinal)
            ? requestPath[_effectivePath.Length..]
            : string.Empty;
        return _corePath + remainder;
    }

    private void ApplyRequestBodyLimit(HttpContext context)
    {
        var feature = context.Features.Get<IHttpMaxRequestBodySizeFeature>();
        if (feature is null || feature.IsReadOnly)
        {
            return;
        }

        feature.MaxRequestBodySize = ResolveHostRequestBodyLimit(context.Request);
    }

    private long? ResolveHostRequestBodyLimit(HttpRequest request)
    {
        if (_maxHttpBufferSize is not { } max)
        {
            return null;
        }

        if (!HeaderContainsToken(request, "Transfer-Encoding", "chunked"))
        {
            return max;
        }

        // Kestrel counts the encoded chunked framing bytes (chunk size lines, CRLFs and the final
        // zero chunk) against MaxRequestBodySize. A valid chunked body of exactly `max` decoded bytes
        // can therefore exceed `max` at the host layer even though Engine.IO must accept it (Node
        // counts decoded payload bytes). The worst case is one-byte chunks: 3 bytes for the size
        // line + 1 payload byte + 2 trailing CRLF bytes = 6 encoded bytes per payload byte, plus the
        // 5-byte terminator. Core still enforces the exact decoded limit (`totalBytes > max` -> 413).
        var hostLimit = max > (long.MaxValue - ChunkedEncodingTerminatorBytes) / ChunkedEncodingWorstCaseRatio
            ? long.MaxValue
            : (max * ChunkedEncodingWorstCaseRatio) + ChunkedEncodingTerminatorBytes;
        return hostLimit;
    }

    private static EngineIoHttpRequest CreateEngineIoRequest(
        HttpContext context,
        string corePath,
        string queryString)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var header in context.Request.Headers)
        {
            headers[header.Key] = header.Value.ToString();
        }

        var contentLength = context.Request.ContentLength;
        if (contentLength is < 0)
        {
            contentLength = null;
        }

        return new EngineIoHttpRequest
        {
            Method = context.Request.Method,
            Path = corePath,
            QueryString = queryString,
            Query = EngineIoRequestQuery.ParseQueryString(queryString),
            Headers = headers,
            Body = new AspNetCoreEngineIoRequestBodyStream(context.Request.Body),
            ContentLength = contentLength,
            RemoteAddress = context.Connection.RemoteIpAddress?.ToString() ?? string.Empty,
            Secure = context.Request.IsHttps,
            RequestAborted = context.RequestAborted,
        };
    }

    private static async Task WriteResponseAsync(HttpContext context, EngineIoHttpResponse response)
    {
        ArgumentNullException.ThrowIfNull(response);

        var httpResponse = context.Response;
        httpResponse.StatusCode = response.StatusCode;

        foreach (var header in response.Headers)
        {
            httpResponse.Headers[header.Key] = header.Value;
        }

        if (!string.IsNullOrEmpty(response.ContentType)
            && !httpResponse.Headers.ContainsKey("Content-Type"))
        {
            httpResponse.ContentType = response.ContentType;
        }

        var body = response.Body ?? Array.Empty<byte>();
        if (body.Length > 0)
        {
            if (!httpResponse.Headers.ContainsKey("Content-Length"))
            {
                httpResponse.ContentLength = body.Length;
            }

            await httpResponse.Body.WriteAsync(body, context.RequestAborted).ConfigureAwait(false);
        }
        else if (httpResponse.StatusCode is not (StatusCodes.Status204NoContent or StatusCodes.Status304NotModified)
                 && !httpResponse.Headers.ContainsKey("Content-Length"))
        {
            httpResponse.ContentLength = 0;
        }
    }

    private static async Task WriteBadRequestAsync(HttpContext context)
    {
        context.Response.StatusCode = StatusCodes.Status400BadRequest;
        context.Response.ContentLength = 0;
        await Task.CompletedTask;
    }

    private static (string Path, string QueryString) GetRawPathAndQuery(HttpContext context)
    {
        var rawTarget = context.Features.Get<IHttpRequestFeature>()?.RawTarget;
        if (!string.IsNullOrEmpty(rawTarget))
        {
            if (rawTarget[0] == '/')
            {
                return SplitPathAndQuery(rawTarget);
            }

            if (Uri.TryCreate(rawTarget, UriKind.Absolute, out var absolute))
            {
                return SplitPathAndQuery(absolute.PathAndQuery);
            }

            return (rawTarget, string.Empty);
        }

        var path = context.Request.PathBase.Add(context.Request.Path).Value;
        if (string.IsNullOrEmpty(path))
        {
            path = "/";
        }

        var queryString = context.Request.QueryString.HasValue ? context.Request.QueryString.Value! : string.Empty;
        if (queryString.StartsWith('?'))
        {
            queryString = queryString[1..];
        }

        return (path, queryString);
    }

    private static (string Path, string QueryString) SplitPathAndQuery(string pathAndQuery)
    {
        var queryIndex = pathAndQuery.IndexOf('?');
        if (queryIndex < 0)
        {
            return (pathAndQuery, string.Empty);
        }

        return (pathAndQuery[..queryIndex], pathAndQuery[(queryIndex + 1)..]);
    }

    private static bool IsWebSocketUpgradeRequest(HttpContext context) =>
        HeaderContainsToken(context.Request, "Upgrade", "websocket");

    private static bool LooksLikeValidWebSocketRequest(HttpRequest request)
    {
        if (!HttpMethods.IsGet(request.Method)
            || !string.Equals(request.Protocol, "HTTP/1.1", StringComparison.OrdinalIgnoreCase)
            || !HeaderContainsToken(request, "Connection", "Upgrade")
            || !HeaderContainsToken(request, "Upgrade", "websocket")
            || !string.Equals(request.Headers["Sec-WebSocket-Version"].ToString(), "13", StringComparison.Ordinal))
        {
            return false;
        }

        return !string.IsNullOrEmpty(request.Headers["Sec-WebSocket-Key"].ToString());
    }

    private static bool HeaderContainsToken(HttpRequest request, string headerName, string token)
    {
        if (!request.Headers.TryGetValue(headerName, out var values))
        {
            return false;
        }

        foreach (var value in values)
        {
            if (string.IsNullOrEmpty(value))
            {
                continue;
            }

            foreach (var part in value.Split(','))
            {
                if (string.Equals(part.Trim(), token, StringComparison.OrdinalIgnoreCase))
                {
                    return true;
                }
            }
        }

        return false;
    }
}
