using System.Diagnostics.CodeAnalysis;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// CORS header helpers matching the Node <c>cors</c> package behavior used by Engine.IO 6.6.13
/// (<c>this.use(require("cors")(this.opts.cors))</c>).
/// </summary>
public static class EngineIoCors
{
    /// <summary>Whether CORS processing is enabled for the supplied options.</summary>
    /// <param name="cors">CORS options, or <see langword="null"/> when disabled.</param>
    /// <returns><see langword="true"/> when <see cref="SocketIoCorsOptions.Origin"/> is not <see langword="false"/>.</returns>
    public static bool IsEnabled(SocketIoCorsOptions? cors) => cors is { IsEnabled: true };

    /// <summary>Whether the request is a CORS preflight (<c>OPTIONS</c>, case-insensitive).</summary>
    /// <param name="request">Request to inspect.</param>
    /// <returns><see langword="true"/> for an <c>OPTIONS</c> request.</returns>
    public static bool IsPreflightRequest(EngineIoHttpRequest request)
    {
        ArgumentNullException.ThrowIfNull(request);
        return string.Equals(request.Method, "OPTIONS", StringComparison.OrdinalIgnoreCase);
    }

    /// <summary>
    /// Applies actual-response CORS headers (origin and credentials) to <paramref name="response"/>,
    /// preserving and appending to any existing <c>Vary</c> header. No headers are modified when CORS
    /// is disabled or <see cref="SocketIoCorsOptions.Origin"/> is <see langword="false"/>.
    /// </summary>
    /// <param name="response">Response to update.</param>
    /// <param name="request">Incoming request (used for <c>Origin</c>).</param>
    /// <param name="cors">CORS options.</param>
    public static void ApplyResponseHeaders(
        EngineIoHttpResponse response,
        EngineIoHttpRequest request,
        SocketIoCorsOptions? cors)
    {
        ArgumentNullException.ThrowIfNull(response);
        ArgumentNullException.ThrowIfNull(request);

        if (!IsEnabled(cors))
        {
            return;
        }

        Apply(response, request, cors!, preflight: false);
    }

    /// <summary>
    /// Handles a CORS preflight request. When CORS is enabled and the method is <c>OPTIONS</c>, returns
    /// a <c>204</c> response with <c>Content-Length: 0</c> and Node-compatible CORS headers; otherwise
    /// returns <see langword="false"/> so the request continues to handshake validation.
    /// </summary>
    /// <param name="request">Incoming request.</param>
    /// <param name="cors">CORS options.</param>
    /// <param name="response">Preflight response when handled.</param>
    /// <returns><see langword="true"/> when the preflight was handled.</returns>
    public static bool TryHandlePreflight(
        EngineIoHttpRequest request,
        SocketIoCorsOptions? cors,
        [NotNullWhen(true)] out EngineIoHttpResponse? response)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!IsEnabled(cors) || !IsPreflightRequest(request))
        {
            response = null;
            return false;
        }

        var result = new EngineIoHttpResponse
        {
            StatusCode = 204,
            Body = Array.Empty<byte>(),
        };
        Apply(result, request, cors!, preflight: true);
        result.Headers["Content-Length"] = "0";
        response = result;
        return true;
    }

    private static void Apply(
        EngineIoHttpResponse response,
        EngineIoHttpRequest request,
        SocketIoCorsOptions cors,
        bool preflight)
    {
        var varyTokens = new List<string>();
        ApplyOriginHeaders(response.Headers, request, cors, varyTokens);

        if (cors.Credentials)
        {
            response.Headers["Access-Control-Allow-Credentials"] = "true";
        }

        if (preflight)
        {
            response.Headers["Access-Control-Allow-Methods"] = string.Join(",", cors.Methods);
            ApplyAllowedHeaders(response.Headers, request, cors, varyTokens);
        }

        if (varyTokens.Count > 0)
        {
            AppendVary(response.Headers, varyTokens);
        }
    }

    private static void ApplyOriginHeaders(
        Dictionary<string, string> headers,
        EngineIoHttpRequest request,
        SocketIoCorsOptions cors,
        List<string> varyTokens)
    {
        var origin = cors.Origin;
        if (origin is string fixedOrigin)
        {
            if (string.Equals(fixedOrigin, "*", StringComparison.Ordinal))
            {
                headers["Access-Control-Allow-Origin"] = "*";
            }
            else
            {
                headers["Access-Control-Allow-Origin"] = fixedOrigin;
                varyTokens.Add("Origin");
            }

            return;
        }

        if (origin is string[] allowedOrigins)
        {
            var requestOrigin = EngineIoRequestHeaders.Get(request, "Origin");
            var allowed = false;
            if (requestOrigin is not null)
            {
                foreach (var candidate in allowedOrigins)
                {
                    if (string.Equals(candidate, requestOrigin, StringComparison.Ordinal))
                    {
                        allowed = true;
                        break;
                    }
                }
            }

            if (allowed)
            {
                headers["Access-Control-Allow-Origin"] = requestOrigin!;
            }

            varyTokens.Add("Origin");
        }
    }

    private static void ApplyAllowedHeaders(
        Dictionary<string, string> headers,
        EngineIoHttpRequest request,
        SocketIoCorsOptions cors,
        List<string> varyTokens)
    {
        var allowedHeaders = cors.AllowedHeaders;
        if (allowedHeaders is null)
        {
            varyTokens.Add("Access-Control-Request-Headers");
            var requested = EngineIoRequestHeaders.Get(request, "Access-Control-Request-Headers");
            if (!string.IsNullOrEmpty(requested))
            {
                headers["Access-Control-Allow-Headers"] = requested;
            }

            return;
        }

        var joined = string.Join(",", allowedHeaders);
        if (joined.Length > 0)
        {
            headers["Access-Control-Allow-Headers"] = joined;
        }
    }

    private static void AppendVary(Dictionary<string, string> headers, IReadOnlyList<string> tokens)
    {
        var parts = new List<string>();
        if (headers.TryGetValue("Vary", out var existing) && !string.IsNullOrWhiteSpace(existing))
        {
            foreach (var part in existing.Split(
                ',',
                StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries))
            {
                parts.Add(part);
            }
        }

        foreach (var token in tokens)
        {
            var present = false;
            foreach (var part in parts)
            {
                if (string.Equals(part, token, StringComparison.OrdinalIgnoreCase))
                {
                    present = true;
                    break;
                }
            }

            if (!present)
            {
                parts.Add(token);
            }
        }

        if (parts.Count > 0)
        {
            headers["Vary"] = string.Join(", ", parts);
        }
    }
}
