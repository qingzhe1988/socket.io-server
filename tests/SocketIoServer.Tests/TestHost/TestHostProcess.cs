using System.Diagnostics;
using System.Net;
using System.Net.Http;
using System.Net.Sockets;
using System.Net.WebSockets;
using System.Text;
using System.Text.Json;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.TestHost;

internal sealed class TestHostProcess : IAsyncDisposable
{
    private readonly Process _process;
    private readonly StringBuilder _stdout = new();
    private readonly StringBuilder _stderr = new();
    private readonly string? _readyFile;
    private bool _stopped;

    private TestHostProcess(Process process, string? readyFile)
    {
        _process = process;
        _readyFile = readyFile;
    }

    public string BaseUrl { get; private set; } = string.Empty;

    public int Port { get; private set; }

    public HttpClient Client { get; private set; } = null!;

    public string StdOut
    {
        get
        {
            lock (_stdout)
            {
                return _stdout.ToString();
            }
        }
    }

    public string StdErr
    {
        get
        {
            lock (_stderr)
            {
                return _stderr.ToString();
            }
        }
    }

    public bool HasExited => _process.HasExited;

    public int ExitCode => _process.ExitCode;

    public static async Task<TestHostProcess> StartAsync(
        string[] args,
        bool useReadyFile = true,
        CancellationToken cancellationToken = default)
    {
        var root = TestHostTestSupport.FindRepoRoot();
        var dll = await TestHostTestSupport.EnsureTestHostBuiltAsync(root, cancellationToken);
        var readyFile = useReadyFile
            ? Path.Combine(Path.GetTempPath(), $"socketio-testhost-{Guid.NewGuid():N}.ready")
            : null;
        var allArgs = new List<string>();
        allArgs.AddRange(args);
        if (readyFile is not null)
        {
            allArgs.Add("--ready-file");
            allArgs.Add(readyFile);
        }

        var startInfo = new ProcessStartInfo
        {
            FileName = "dotnet",
            WorkingDirectory = root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        startInfo.ArgumentList.Add(dll);
        foreach (var arg in allArgs)
        {
            startInfo.ArgumentList.Add(arg);
        }

        var process = new Process { StartInfo = startInfo, EnableRaisingEvents = true };
        var host = new TestHostProcess(process, readyFile);
        process.OutputDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (host._stdout)
                {
                    host._stdout.AppendLine(e.Data);
                }
            }
        };
        process.ErrorDataReceived += (_, e) =>
        {
            if (e.Data is not null)
            {
                lock (host._stderr)
                {
                    host._stderr.AppendLine(e.Data);
                }
            }
        };

        Assert.True(process.Start(), "Failed to start TestHost process.");
        process.BeginOutputReadLine();
        process.BeginErrorReadLine();

        try
        {
            var url = await host.WaitForReadyAsync(cancellationToken);
            host.BaseUrl = url;
            host.Port = new Uri(url).Port;
            host.Client = new HttpClient { BaseAddress = new Uri(url), Timeout = TimeSpan.FromSeconds(10) };
            return host;
        }
        catch
        {
            host.Kill();
            throw;
        }
    }

    public static async Task<(int ExitCode, string StdOut, string StdErr)> RunToExitAsync(
        string[] args,
        CancellationToken cancellationToken = default)
    {
        var root = TestHostTestSupport.FindRepoRoot();
        var dll = await TestHostTestSupport.EnsureTestHostBuiltAsync(root, cancellationToken);
        var startInfo = new ProcessStartInfo
        {
            FileName = "dotnet",
            WorkingDirectory = root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        startInfo.ArgumentList.Add(dll);
        foreach (var arg in args)
        {
            startInfo.ArgumentList.Add(arg);
        }

        using var process = new Process { StartInfo = startInfo };
        Assert.True(process.Start(), "Failed to start TestHost process.");
        var stdoutTask = process.StandardOutput.ReadToEndAsync(cancellationToken);
        var stderrTask = process.StandardError.ReadToEndAsync(cancellationToken);
        try
        {
            await process.WaitForExitAsync(cancellationToken).WaitAsync(TimeSpan.FromSeconds(20));
        }
        catch
        {
            if (!process.HasExited)
            {
                process.Kill(entireProcessTree: true);
            }

            throw;
        }

        return (process.ExitCode, await stdoutTask, await stderrTask);
    }

    private async Task<string> WaitForReadyAsync(CancellationToken cancellationToken)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(20));
        while (!timeout.IsCancellationRequested)
        {
            if (_process.HasExited)
            {
                throw new Xunit.Sdk.XunitException(
                    $"TestHost exited early with code {_process.ExitCode}. StdOut: {StdOut} StdErr: {StdErr}");
            }

            if (_readyFile is not null && File.Exists(_readyFile))
            {
                var content = (await File.ReadAllTextAsync(_readyFile, timeout.Token)).Trim();
                if (Uri.TryCreate(content, UriKind.Absolute, out var readyUri)
                    && readyUri.Scheme is "http" or "https"
                    && readyUri.Port > 0)
                {
                    return content;
                }
            }

            if (_readyFile is null)
            {
                var match = System.Text.RegularExpressions.Regex.Match(
                    StdOut,
                    @"READY\s+(?<url>https?://[^\s]+)");
                if (match.Success)
                {
                    return match.Groups["url"].Value;
                }
            }

            // Bounded harness startup wait: polling an external console process readiness signal.
            try
            {
                await Task.Delay(25, timeout.Token);
            }
            catch (OperationCanceledException)
            {
                break;
            }
        }

        throw new Xunit.Sdk.XunitException(
            $"TestHost did not report readiness within the bounded wait. StdOut: {StdOut} StdErr: {StdErr}");
    }

    public async Task<string> GetTextAsync(string path, CancellationToken cancellationToken = default)
    {
        using var response = await Client.GetAsync(path, cancellationToken);
        var body = await response.Content.ReadAsStringAsync(cancellationToken);
        Assert.True(response.IsSuccessStatusCode, $"GET {path} returned {(int)response.StatusCode}: {body}");
        return body;
    }

    public async Task<JsonElement> GetJsonAsync(string path, CancellationToken cancellationToken = default)
    {
        var body = await GetTextAsync(path, cancellationToken);
        return JsonDocument.Parse(body).RootElement.Clone();
    }

    public async Task<JsonElement> PostJsonAsync(
        string path,
        object body,
        CancellationToken cancellationToken = default)
    {
        using var content = new StringContent(JsonSerializer.Serialize(body), Encoding.UTF8, "application/json");
        using var response = await Client.PostAsync(path, content, cancellationToken);
        var text = await response.Content.ReadAsStringAsync(cancellationToken);
        Assert.True(
            response.IsSuccessStatusCode,
            $"POST {path} returned {(int)response.StatusCode}: {text}");
        return JsonDocument.Parse(text).RootElement.Clone();
    }

    public async Task<WebSocket> ConnectWebSocketAsync(
        string pathAndQuery,
        IReadOnlyDictionary<string, string>? headers = null,
        CancellationToken cancellationToken = default)
    {
        var socket = new ClientWebSocket();
        if (headers is not null)
        {
            foreach (var pair in headers)
            {
                socket.Options.SetRequestHeader(pair.Key, pair.Value);
            }
        }

        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        await socket.ConnectAsync(new Uri($"ws://127.0.0.1:{Port}{pathAndQuery}"), timeout.Token);
        return socket;
    }

    public async Task SendTextAsync(WebSocket socket, string text, CancellationToken cancellationToken = default)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        await socket.SendAsync(
            Encoding.UTF8.GetBytes(text),
            WebSocketMessageType.Text,
            endOfMessage: true,
            timeout.Token);
    }

    public async Task SendBinaryAsync(WebSocket socket, byte[] data, CancellationToken cancellationToken = default)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(10));
        await socket.SendAsync(
            data,
            WebSocketMessageType.Binary,
            endOfMessage: true,
            timeout.Token);
    }

    public async Task<SocketFrame> ReceiveFrameAsync(
        WebSocket socket,
        bool pongOnPing = true,
        CancellationToken cancellationToken = default)
    {
        using var timeout = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken);
        timeout.CancelAfter(TimeSpan.FromSeconds(5));
        var buffer = new byte[16 * 1024];
        using var payload = new MemoryStream();
        while (true)
        {
            var result = await socket.ReceiveAsync(new ArraySegment<byte>(buffer), timeout.Token);
            if (result.MessageType == WebSocketMessageType.Close)
            {
                return new SocketFrame(WebSocketMessageType.Close, null, Array.Empty<byte>(), result.CloseStatus, result.CloseStatusDescription);
            }

            payload.Write(buffer, 0, result.Count);
            if (!result.EndOfMessage)
            {
                continue;
            }

            if (result.MessageType == WebSocketMessageType.Text)
            {
                var text = Encoding.UTF8.GetString(payload.GetBuffer(), 0, checked((int)payload.Length));
                if (pongOnPing && text == "2")
                {
                    await SendTextAsync(socket, "3", cancellationToken);
                    payload.SetLength(0);
                    continue;
                }

                return new SocketFrame(WebSocketMessageType.Text, text, Array.Empty<byte>(), null, null);
            }

            return new SocketFrame(WebSocketMessageType.Binary, null, payload.ToArray(), null, null);
        }
    }

    public async Task<string> ReceiveTextUntilAsync(
        WebSocket socket,
        Func<string, bool> predicate,
        CancellationToken cancellationToken = default)
    {
        while (true)
        {
            var frame = await ReceiveFrameAsync(socket, pongOnPing: true, cancellationToken);
            if (frame.Type == WebSocketMessageType.Close)
            {
                throw new Xunit.Sdk.XunitException(
                    $"WebSocket closed before matching text: {frame.CloseStatus} {frame.CloseReason}");
            }

            if (frame.Type == WebSocketMessageType.Text && frame.Text is not null)
            {
                if (predicate(frame.Text))
                {
                    return frame.Text;
                }
            }
        }
    }

    public async Task<SocketIoConnectResult> ConnectSocketIoAsync(
        string pathAndQuery,
        string? connectPayload = null,
        IReadOnlyDictionary<string, string>? headers = null,
        string? @namespace = null,
        CancellationToken cancellationToken = default)
    {
        var webSocket = await ConnectWebSocketAsync(pathAndQuery, headers, cancellationToken);
        var open = await ReceiveFrameAsync(webSocket, pongOnPing: false, cancellationToken);
        Assert.Equal(WebSocketMessageType.Text, open.Type);
        Assert.StartsWith("0", open.Text, StringComparison.Ordinal);

        var namespacePrefix = string.IsNullOrEmpty(@namespace) || @namespace == "/"
            ? "40"
            : $"40{@namespace},";
        await SendTextAsync(webSocket, namespacePrefix + connectPayload, cancellationToken);

        var connectAck = await ReceiveTextUntilAsync(
            webSocket,
            text => text.StartsWith(namespacePrefix, StringComparison.Ordinal),
            cancellationToken);
        var jsonStart = connectAck.IndexOf('{', StringComparison.Ordinal);
        Assert.True(jsonStart >= 0, $"Unexpected CONNECT ack: {connectAck}");
        var sid = JsonDocument.Parse(connectAck[jsonStart..]).RootElement.GetProperty("sid").GetString()!;
        return new SocketIoConnectResult(webSocket, sid);
    }

    public async Task StopGracefullyAsync(CancellationToken cancellationToken = default)
    {
        if (_stopped)
        {
            return;
        }

        _stopped = true;
        Client?.Dispose();
        if (!_process.HasExited)
        {
            using var kill = Process.Start(new ProcessStartInfo
            {
                FileName = "kill",
                ArgumentList = { "-TERM", _process.Id.ToString(System.Globalization.CultureInfo.InvariantCulture) },
                UseShellExecute = false,
                RedirectStandardError = true,
                RedirectStandardOutput = true,
            });
            if (kill is not null)
            {
                await kill.WaitForExitAsync(cancellationToken);
            }

            try
            {
                await _process.WaitForExitAsync(cancellationToken).WaitAsync(TimeSpan.FromSeconds(10));
            }
            catch
            {
                Kill();
                throw;
            }
        }
    }

    public void Kill()
    {
        try
        {
            if (!_process.HasExited)
            {
                _process.Kill(entireProcessTree: true);
                _process.WaitForExit(5000);
            }
        }
        catch
        {
        }
    }

    public async ValueTask DisposeAsync()
    {
        try
        {
            if (!_process.HasExited)
            {
                await StopGracefullyAsync();
            }
        }
        catch
        {
            Kill();
        }
        finally
        {
            Client?.Dispose();
            _process.Dispose();
            if (_readyFile is not null)
            {
                try
                {
                    File.Delete(_readyFile);
                }
                catch
                {
                }
            }
        }
    }
}

internal sealed record SocketFrame(
    WebSocketMessageType Type,
    string? Text,
    byte[] Bytes,
    WebSocketCloseStatus? CloseStatus,
    string? CloseReason);

internal sealed record SocketIoConnectResult(WebSocket WebSocket, string SocketId) : IAsyncDisposable
{
    public async ValueTask DisposeAsync()
    {
        try
        {
            if (WebSocket.State is WebSocketState.Open or WebSocketState.CloseReceived)
            {
                using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                await WebSocket.CloseAsync(WebSocketCloseStatus.NormalClosure, "test done", cts.Token);
            }
        }
        catch
        {
        }
        finally
        {
            WebSocket.Dispose();
        }
    }
}

internal static class TestHostTestSupport
{
    public static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "SocketIoServer.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new InvalidOperationException($"Could not locate SocketIoServer.slnx above {AppContext.BaseDirectory}");
    }

    public static async Task<string> EnsureTestHostBuiltAsync(string root, CancellationToken cancellationToken)
    {
        var configuration = new DirectoryInfo(AppContext.BaseDirectory.TrimEnd(Path.DirectorySeparatorChar)).Parent?.Name ?? "Debug";
        var dll = Path.Combine(
            root,
            "tests",
            "SocketIoServer.TestHost",
            "bin",
            configuration,
            "net10.0",
            "SocketIoServer.TestHost.dll");
        var csproj = Path.Combine(root, "tests", "SocketIoServer.TestHost", "SocketIoServer.TestHost.csproj");
        if (File.Exists(dll) && !IsTestHostSourceNewer(Path.GetDirectoryName(csproj)!, dll))
        {
            return dll;
        }

        var startInfo = new ProcessStartInfo
        {
            FileName = "dotnet",
            WorkingDirectory = root,
            RedirectStandardOutput = true,
            RedirectStandardError = true,
            UseShellExecute = false,
        };
        startInfo.ArgumentList.Add("build");
        startInfo.ArgumentList.Add(csproj);
        startInfo.ArgumentList.Add("-c");
        startInfo.ArgumentList.Add(configuration);
        startInfo.ArgumentList.Add("--nologo");
        startInfo.ArgumentList.Add("-v");
        startInfo.ArgumentList.Add("quiet");
        using var process = Process.Start(startInfo) ?? throw new InvalidOperationException("Could not start dotnet build.");
        var stdout = await process.StandardOutput.ReadToEndAsync(cancellationToken);
        var stderr = await process.StandardError.ReadToEndAsync(cancellationToken);
        await process.WaitForExitAsync(cancellationToken);
        if (process.ExitCode != 0 || !File.Exists(dll))
        {
            throw new Xunit.Sdk.XunitException(
                $"Could not build TestHost (exit {process.ExitCode}). StdOut: {stdout} StdErr: {stderr}");
        }

        return dll;
    }

    private static bool IsTestHostSourceNewer(string sourceDirectory, string dll)
    {
        var dllTime = File.GetLastWriteTimeUtc(dll);
        foreach (var file in Directory.EnumerateFiles(sourceDirectory, "*.cs", SearchOption.AllDirectories)
                     .Concat(Directory.EnumerateFiles(sourceDirectory, "*.csproj")))
        {
            if (file.Contains($"{Path.DirectorySeparatorChar}obj{Path.DirectorySeparatorChar}", StringComparison.Ordinal)
                || file.Contains($"{Path.DirectorySeparatorChar}bin{Path.DirectorySeparatorChar}", StringComparison.Ordinal))
            {
                continue;
            }

            if (File.GetLastWriteTimeUtc(file) > dllTime)
            {
                return true;
            }
        }

        return false;
    }

    public static string Base64(string value) => Convert.ToBase64String(Encoding.UTF8.GetBytes(value));

    public static string Json(object? value) => JsonSerializer.Serialize(value);
}
