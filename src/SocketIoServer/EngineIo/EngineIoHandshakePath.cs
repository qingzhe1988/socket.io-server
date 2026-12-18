using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Path matching using Node Engine.IO 6.6.13 <c>Server.attach()</c> semantics:
/// the request URL must start with the normalized configured path (case-sensitive, query string included).
/// </summary>
public static class EngineIoPathMatcher
{
    /// <summary>
    /// Whether <paramref name="request"/> targets the configured Engine.IO path. Requests that do not
    /// match must be passed through untouched (no CORS or validation processing).
    /// </summary>
    /// <param name="request">Host-agnostic request.</param>
    /// <param name="options">Server options supplying <see cref="SocketIoServerOptions.NormalizedPath"/>.</param>
    /// <returns><see langword="true"/> when the request belongs to this Engine.IO endpoint.</returns>
    public static bool Matches(EngineIoHttpRequest request, SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(request);
        ArgumentNullException.ThrowIfNull(options);
        return Matches(request.Url, options.NormalizedPath);
    }

    /// <summary>
    /// Node attach check <c>path === req.url.slice(0, path.length)</c>, equivalent to
    /// <see cref="string.StartsWith(string, StringComparison)"/> with ordinal comparison.
    /// </summary>
    /// <param name="requestPathOrUrl">Request path or path plus query string.</param>
    /// <param name="normalizedPath">Normalized configured path.</param>
    /// <returns><see langword="true"/> when the request targets the normalized path.</returns>
    public static bool Matches(string requestPathOrUrl, string normalizedPath)
    {
        ArgumentNullException.ThrowIfNull(requestPathOrUrl);
        ArgumentException.ThrowIfNullOrWhiteSpace(normalizedPath);
        return requestPathOrUrl.StartsWith(normalizedPath, StringComparison.Ordinal);
    }
}
