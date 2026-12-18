using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Diagnostics;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

internal static class HandshakeTestFixture
{
    private static readonly Lazy<JsonDocument> Document = new(LoadFixtureDocument);

    public static JsonElement EngineIo => Document.Value.RootElement.GetProperty("engineIo");

    public static JsonElement SocketIo => Document.Value.RootElement.GetProperty("socketIo");

    private static JsonDocument LoadFixtureDocument()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            var candidate = Path.Combine(
                directory.FullName,
                "tests",
                "interop",
                "fixtures",
                "node-behavior.json");
            if (File.Exists(candidate))
            {
                return JsonDocument.Parse(File.ReadAllText(candidate));
            }

            directory = directory.Parent;
        }

        throw new FileNotFoundException(
            "Could not locate tests/interop/fixtures/node-behavior.json above " + AppContext.BaseDirectory);
    }
}

internal sealed class RecordingDiagnostics : ISocketIoDiagnostics
{
    private readonly object _gate = new();

    public List<(string RemoteAddress, int Code, string Message)> ConnectionErrors { get; } = new();

    public List<(string Sid, string Transport)> ConnectionOpenedCalls { get; } = new();

    public void ConnectionOpened(string sid, string transport)
    {
        lock (_gate)
        {
            ConnectionOpenedCalls.Add((sid, transport));
        }
    }

    public void ConnectionClosed(string sid, string? reason) { }

    public void PacketReceived(string sid, string packetType) { }

    public void PacketSent(string sid, string packetType) { }

    public void ConnectionError(string remoteAddress, int code, string message)
    {
        lock (_gate)
        {
            ConnectionErrors.Add((remoteAddress, code, message));
        }
    }

    public void SocketConnected(string namespaceName, string socketId) { }

    public void SocketDisconnected(string namespaceName, string socketId, string? reason) { }

    public void AckTimeout(string scope) { }
}

internal static class HandshakeTestRequests
{
    public static EngineIoHttpRequest Create(
        string method = "GET",
        string path = "/socket.io/",
        string queryString = "",
        IReadOnlyDictionary<string, string>? query = null,
        IReadOnlyDictionary<string, string>? headers = null,
        string remoteAddress = "127.0.0.1")
    {
        return new EngineIoHttpRequest
        {
            Method = method,
            Path = path,
            QueryString = queryString,
            Query = query ?? new Dictionary<string, string>(StringComparer.Ordinal),
            Headers = headers ?? new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase),
            RemoteAddress = remoteAddress,
        };
    }

    public static IReadOnlyDictionary<string, string> Headers(params (string Key, string Value)[] pairs)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var (key, value) in pairs)
        {
            headers[key] = value;
        }

        return headers;
    }

    public static IReadOnlyDictionary<string, string> Query(params (string Key, string Value)[] pairs)
    {
        var query = new Dictionary<string, string>(StringComparer.Ordinal);
        foreach (var (key, value) in pairs)
        {
            query[key] = value;
        }

        return query;
    }
}

internal static class HandshakeTestHeaders
{
    public static Dictionary<string, string> FromFixture(JsonElement headersElement)
    {
        var headers = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var property in headersElement.EnumerateObject())
        {
            headers[property.Name] = property.Value.GetString() ?? string.Empty;
        }

        return headers;
    }

    public static Dictionary<string, string> CorsSubset(IReadOnlyDictionary<string, string> headers)
    {
        var subset = new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);
        foreach (var pair in headers)
        {
            var key = pair.Key.ToLowerInvariant();
            if (key.StartsWith("access-control-", StringComparison.Ordinal)
                || key == "vary"
                || key == "content-type")
            {
                subset[key] = pair.Value;
            }
        }

        return subset;
    }

    public static void AssertEqual(
        IReadOnlyDictionary<string, string> expected,
        IReadOnlyDictionary<string, string> actual)
    {
        Assert.Equal(expected.Count, actual.Count);
        foreach (var pair in expected)
        {
            Assert.True(
                actual.TryGetValue(pair.Key, out var value),
                $"Missing header '{pair.Key}' in [{string.Join(", ", actual.Select(entry => entry.Key))}]");
            Assert.Equal(pair.Value, value);
        }
    }
}
