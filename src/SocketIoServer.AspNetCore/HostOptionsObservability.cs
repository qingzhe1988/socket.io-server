using Microsoft.AspNetCore.Http;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Host-side option wiring helpers that reuse core Engine.IO composition rules and keep host
/// observability surfaces isolated from protocol logic.
/// </summary>
internal static class HostOptionsObservability
{
    /// <summary>
    /// Applies the core-composed CORS response headers to an accepted WebSocket upgrade response,
    /// matching Node Engine.IO's cors middleware headers on <c>101 Switching Protocols</c>.
    /// </summary>
    /// <param name="context">HTTP context for the WebSocket upgrade.</param>
    /// <param name="request">Host-agnostic Engine.IO request.</param>
    /// <param name="cors">Configured CORS options.</param>
    /// <returns>The response header names that were applied.</returns>
    public static IReadOnlyList<string> ApplyWebSocketResponseHeaders(
        HttpContext context,
        EngineIoHttpRequest request,
        SocketIoCorsOptions? cors)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(request);

        var response = new EngineIoHttpResponse();
        EngineIoCors.ApplyResponseHeaders(response, request, cors);
        if (response.Headers.Count == 0)
        {
            return Array.Empty<string>();
        }

        var applied = new List<string>(response.Headers.Count);
        foreach (var header in response.Headers)
        {
            context.Response.Headers[header.Key] = header.Value;
            applied.Add(header.Key);
        }

        return applied;
    }

    /// <summary>Removes response headers previously applied by <see cref="ApplyWebSocketResponseHeaders"/>.</summary>
    /// <param name="context">HTTP context for the WebSocket upgrade.</param>
    /// <param name="headerNames">Header names to remove.</param>
    public static void RemoveResponseHeaders(HttpContext context, IReadOnlyList<string> headerNames)
    {
        ArgumentNullException.ThrowIfNull(context);
        ArgumentNullException.ThrowIfNull(headerNames);

        foreach (var name in headerNames)
        {
            context.Response.Headers.Remove(name);
        }
    }
}
