using System.Net;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Query parsing helpers matching Node's <c>new URL(req.url, ...).searchParams</c> behavior as used by
/// Engine.IO 6.6.13 <c>Server.prepare()</c>.
/// </summary>
public static class EngineIoRequestQuery
{
    /// <summary>
    /// Parses a query string (with or without a leading <c>?</c>) into a case-sensitive dictionary,
    /// decoding <c>+</c> as space and percent-encoded UTF-8. Duplicate keys keep the last value,
    /// matching <c>Object.fromEntries(url.searchParams.entries())</c>.
    /// </summary>
    /// <param name="queryString">Raw query string.</param>
    /// <returns>Parsed query parameters.</returns>
    public static IReadOnlyDictionary<string, string> ParseQueryString(string? queryString)
    {
        var result = new Dictionary<string, string>(StringComparer.Ordinal);
        if (string.IsNullOrEmpty(queryString))
        {
            return result;
        }

        var span = queryString.AsSpan();
        if (span[0] == '?')
        {
            span = span[1..];
        }

        if (span.IsEmpty)
        {
            return result;
        }

        var start = 0;
        for (var i = 0; i <= span.Length; i++)
        {
            if (i != span.Length && span[i] != '&')
            {
                continue;
            }

            var segment = span[start..i];
            start = i + 1;
            if (segment.IsEmpty)
            {
                continue;
            }

            var equalsIndex = segment.IndexOf('=');
            string key;
            string value;
            if (equalsIndex < 0)
            {
                key = Decode(segment);
                value = string.Empty;
            }
            else
            {
                key = Decode(segment[..equalsIndex]);
                value = Decode(segment[(equalsIndex + 1)..]);
            }

            result[key] = value;
        }

        return result;
    }

    /// <summary>
    /// Resolves the effective Engine.IO query parameters for a request. Values parsed from
    /// <see cref="EngineIoHttpRequest.QueryString"/> take precedence (matching Node URL parsing);
    /// entries supplied only through <see cref="EngineIoHttpRequest.Query"/> are then merged in.
    /// </summary>
    /// <param name="request">Request to inspect.</param>
    /// <returns>Case-sensitive query parameters.</returns>
    public static IReadOnlyDictionary<string, string> GetQuery(EngineIoHttpRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);

        var query = new Dictionary<string, string>(StringComparer.Ordinal);
        if (!string.IsNullOrEmpty(request.QueryString))
        {
            foreach (var pair in ParseQueryString(request.QueryString))
            {
                query[pair.Key] = pair.Value;
            }
        }

        if (request.Query is not null)
        {
            foreach (var pair in request.Query)
            {
                if (!query.ContainsKey(pair.Key))
                {
                    query[pair.Key] = pair.Value;
                }
            }
        }

        return query;
    }

    private static string Decode(ReadOnlySpan<char> value) => WebUtility.UrlDecode(value.ToString());
}

/// <summary>Case-insensitive header lookup over the host-agnostic request abstraction.</summary>
internal static class EngineIoRequestHeaders
{
    public static string? Get(EngineIoHttpRequest request, string name)
    {
        if (request.Headers is null)
        {
            return null;
        }

        if (request.Headers.TryGetValue(name, out var value))
        {
            return value;
        }

        foreach (var pair in request.Headers)
        {
            if (string.Equals(pair.Key, name, StringComparison.OrdinalIgnoreCase))
            {
                return pair.Value;
            }
        }

        return null;
    }
}
