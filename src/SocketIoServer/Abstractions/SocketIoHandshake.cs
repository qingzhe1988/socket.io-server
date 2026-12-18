using System.Text.Json.Nodes;

namespace Queeny.Registry.Protocol.Abstractions;

/// <summary>
/// Socket.IO handshake metadata captured for a connected socket.
/// Header names and query keys follow Node normalization (lower-case headers and full query values).
/// </summary>
public sealed class SocketIoHandshake
{
    /// <summary>Authentication payload sent in the namespace CONNECT packet.</summary>
    public JsonObject Auth { get; init; } = new();

    /// <summary>HTTP request headers normalized by header name.</summary>
    public IReadOnlyDictionary<string, string> Headers { get; init; } =
        new Dictionary<string, string>(StringComparer.OrdinalIgnoreCase);

    /// <summary>HTTP request query parameters captured at connect time.</summary>
    public IReadOnlyDictionary<string, string> Query { get; init; } =
        new Dictionary<string, string>(StringComparer.Ordinal);

    /// <summary>Remote peer address.</summary>
    public string Address { get; init; } = string.Empty;

    /// <summary>Handshake issue time as Unix epoch milliseconds.</summary>
    public long Issued { get; init; }

    /// <summary>Request URL, including path and query string.</summary>
    public string Url { get; init; } = string.Empty;

    /// <summary>Whether the handshake was received over a secure (TLS) connection.</summary>
    public bool Secure { get; init; }

    /// <summary>Whether the handshake is a cross-domain request.</summary>
    public bool Xdomain { get; init; }
}
