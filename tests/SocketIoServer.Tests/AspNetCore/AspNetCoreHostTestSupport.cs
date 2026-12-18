using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.AspNetCore;

internal sealed class TestHttpHost : IAsyncDisposable
{
    private readonly WebApplication _app;

    private TestHttpHost(WebApplication app, string baseAddress)
    {
        _app = app;
        BaseAddress = baseAddress;
        Port = new Uri(baseAddress).Port;
        Client = new HttpClient { BaseAddress = new Uri(baseAddress), Timeout = TimeSpan.FromSeconds(10) };
    }

    public HttpClient Client { get; }

    public string BaseAddress { get; }

    public int Port { get; }

    public Uri ToHttpUri(string pathAndQuery) => new(new Uri(BaseAddress), pathAndQuery);

    public Uri ToWebSocketUri(string pathAndQuery) => new($"ws://127.0.0.1:{Port}{pathAndQuery}");

    public static async Task<TestHttpHost> StartAsync(
        Action<WebApplication> configure,
        bool useWebSockets = true)
    {
        ArgumentNullException.ThrowIfNull(configure);

        var builder = WebApplication.CreateBuilder(new WebApplicationOptions
        {
            ApplicationName = typeof(TestHttpHost).Assembly.GetName().Name,
            EnvironmentName = Environments.Production,
        });
        builder.Logging.ClearProviders();
        builder.WebHost.UseKestrel(options => options.Listen(IPAddress.Loopback, 0));

        var app = builder.Build();
        try
        {
            if (useWebSockets)
            {
                app.UseWebSockets();
            }

            configure(app);
            await app.StartAsync().WaitAsync(TimeSpan.FromSeconds(5)).ConfigureAwait(false);

            var addresses = app.Services
                .GetRequiredService<IServer>()
                .Features
                .Get<IServerAddressesFeature>()!
                .Addresses;
            var baseAddress = addresses.First();
            return new TestHttpHost(app, baseAddress);
        }
        catch
        {
            try
            {
                await app.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }

            throw;
        }
    }

    public async Task<string> ReadResponseHeaderBlockAsync(string rawRequest)
    {
        ArgumentNullException.ThrowIfNull(rawRequest);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, Port, cts.Token).ConfigureAwait(false);
        await using var stream = tcp.GetStream();
        var requestBytes = Encoding.ASCII.GetBytes(rawRequest);
        await stream.WriteAsync(requestBytes, cts.Token).ConfigureAwait(false);
        await stream.FlushAsync(cts.Token).ConfigureAwait(false);

        var buffer = new byte[4096];
        var collected = new MemoryStream();
        while (true)
        {
            var read = await stream.ReadAsync(buffer, cts.Token).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            collected.Write(buffer, 0, read);
            var text = Encoding.ASCII.GetString(collected.GetBuffer(), 0, checked((int)collected.Length));
            if (text.Contains("\r\n\r\n", StringComparison.Ordinal))
            {
                return text;
            }
        }

        return Encoding.ASCII.GetString(collected.GetBuffer(), 0, checked((int)collected.Length));
    }

    public async Task<RawHttpResult> SendRawRequestAsync(byte[] requestBytes)
    {
        ArgumentNullException.ThrowIfNull(requestBytes);

        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(10));
        using var tcp = new TcpClient();
        await tcp.ConnectAsync(IPAddress.Loopback, Port, cts.Token).ConfigureAwait(false);
        await using var stream = tcp.GetStream();
        await stream.WriteAsync(requestBytes, cts.Token).ConfigureAwait(false);
        await stream.FlushAsync(cts.Token).ConfigureAwait(false);

        using var collected = new MemoryStream();
        var buffer = new byte[8192];
        while (true)
        {
            var read = await stream.ReadAsync(buffer, cts.Token).ConfigureAwait(false);
            if (read == 0)
            {
                break;
            }

            collected.Write(buffer, 0, read);
        }

        var all = collected.ToArray();
        var headerEnd = FindHeaderEnd(all);
        if (headerEnd < 0)
        {
            throw new InvalidDataException(
                $"HTTP response did not contain a complete header block: {Encoding.ASCII.GetString(all)}");
        }

        var headerText = Encoding.ASCII.GetString(all, 0, headerEnd);
        var lines = headerText.Split("\r\n", StringSplitOptions.RemoveEmptyEntries);
        if (lines.Length == 0)
        {
            throw new InvalidDataException("HTTP response header block was empty.");
        }

        var statusParts = lines[0].Split(' ', StringSplitOptions.RemoveEmptyEntries);
        if (statusParts.Length < 2 || !int.TryParse(statusParts[1], out var statusCode))
        {
            throw new InvalidDataException($"Invalid HTTP status line: {lines[0]}");
        }

        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        for (var i = 1; i < lines.Length; i++)
        {
            var line = lines[i];
            var colon = line.IndexOf(':');
            if (colon <= 0)
            {
                continue;
            }

            var name = line[..colon].Trim();
            var value = line[(colon + 1)..].Trim();
            headers[name] = headers.TryGetValue(name, out var existing) ? existing + ", " + value : value;
        }

        var bodyStart = Math.Min(headerEnd, all.Length);
        var body = all[bodyStart..];
        return new RawHttpResult(statusCode, headers, body);
    }

    private static int FindHeaderEnd(byte[] data)
    {
        for (var i = 3; i < data.Length; i++)
        {
            if (data[i - 3] == (byte)'\r'
                && data[i - 2] == (byte)'\n'
                && data[i - 1] == (byte)'\r'
                && data[i] == (byte)'\n')
            {
                return i + 1;
            }
        }

        return -1;
    }

    public async ValueTask DisposeAsync()
    {
        Client.Dispose();
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(5));
        try
        {
            await _app.StopAsync(cts.Token).ConfigureAwait(false);
        }
        catch (OperationCanceledException)
        {
        }

        await _app.DisposeAsync().ConfigureAwait(false);
    }
}

internal static class SocketIoTestClient
{
    public static CancellationTokenSource NewTimeout() => new(TimeSpan.FromSeconds(10));

    public static async Task SendTextAsync(WebSocket webSocket, string text, CancellationToken cancellationToken)
    {
        await webSocket
            .SendAsync(Encoding.UTF8.GetBytes(text), WebSocketMessageType.Text, endOfMessage: true, cancellationToken)
            .ConfigureAwait(false);
    }

    public static async Task<string> ReceiveTextAsync(WebSocket webSocket, CancellationToken cancellationToken)
    {
        var buffer = new byte[8192];
        using var message = new MemoryStream();
        while (true)
        {
            var result = await webSocket.ReceiveAsync(buffer, cancellationToken).ConfigureAwait(false);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                throw new Xunit.Sdk.XunitException(
                    $"WebSocket closed before expected text message: {result.CloseStatus} {result.CloseStatusDescription}");
            }

            if (result.MessageType != WebSocketMessageType.Text)
            {
                throw new Xunit.Sdk.XunitException($"Expected a text WebSocket frame, got {result.MessageType}.");
            }

            message.Write(buffer, 0, result.Count);
            if (result.EndOfMessage)
            {
                return Encoding.UTF8.GetString(message.GetBuffer(), 0, checked((int)message.Length));
            }
        }
    }

    public static async Task<string> ReceiveUntilTextAsync(
        WebSocket webSocket,
        Func<string, bool> predicate,
        CancellationToken cancellationToken)
    {
        while (true)
        {
            var text = await ReceiveTextAsync(webSocket, cancellationToken).ConfigureAwait(false);
            if (predicate(text))
            {
                return text;
            }
        }
    }

    public static async Task<WebSocket> ConnectSocketIoWebSocketAsync(
        Uri uri,
        CancellationToken cancellationToken,
        string? connectAuthJson = null)
    {
        var webSocket = new ClientWebSocket();
        try
        {
            await webSocket.ConnectAsync(uri, cancellationToken).ConfigureAwait(false);
            var openPacket = await ReceiveTextAsync(webSocket, cancellationToken).ConfigureAwait(false);
            Assert.StartsWith("0", openPacket, StringComparison.Ordinal);
            await SendTextAsync(
                webSocket,
                "40" + (connectAuthJson ?? string.Empty),
                cancellationToken).ConfigureAwait(false);
            var connectAck = await ReceiveUntilTextAsync(
                webSocket,
                text => text.StartsWith("40", StringComparison.Ordinal),
                cancellationToken).ConfigureAwait(false);
            Assert.StartsWith("40", connectAck, StringComparison.Ordinal);
            return webSocket;
        }
        catch
        {
            webSocket.Dispose();
            throw;
        }
    }

    public static async Task<(string Sid, string OpenBody)> PollingHandshakeAsync(
        HttpClient client,
        string pathAndQuery,
        CancellationToken cancellationToken)
    {
        using var response = await client.GetAsync(pathAndQuery, cancellationToken).ConfigureAwait(false);
        var body = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        Assert.StartsWith("0", body, StringComparison.Ordinal);
        using var document = JsonDocument.Parse(body[1..]);
        var sid = document.RootElement.GetProperty("sid").GetString();
        Assert.False(string.IsNullOrEmpty(sid));
        return (sid!, body);
    }

    public static async Task<HttpResponseMessage> PollingPostAsync(
        HttpClient client,
        string path,
        string sid,
        string payload,
        CancellationToken cancellationToken)
    {
        var uri = $"{path}?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}";
        using var content = new StringContent(payload, Encoding.UTF8, "text/plain");
        return await client.PostAsync(uri, content, cancellationToken).ConfigureAwait(false);
    }

    public static async Task<string> PollingGetTextAsync(
        HttpClient client,
        string path,
        string sid,
        CancellationToken cancellationToken)
    {
        var uri = $"{path}?EIO=4&transport=polling&sid={Uri.EscapeDataString(sid)}";
        using var response = await client.GetAsync(uri, cancellationToken).ConfigureAwait(false);
        var body = await response.Content.ReadAsStringAsync(cancellationToken).ConfigureAwait(false);
        Assert.Equal(HttpStatusCode.OK, response.StatusCode);
        return body;
    }
}

internal sealed record RawHttpResult(int StatusCode, Dictionary<string, string> Headers, byte[] Body);
