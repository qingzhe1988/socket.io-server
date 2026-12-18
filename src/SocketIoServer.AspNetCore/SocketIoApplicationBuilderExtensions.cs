using Microsoft.AspNetCore.Builder;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// ASP.NET Core application builder extensions for hosting a <see cref="SocketIoServer"/>.
/// </summary>
public static class SocketIoApplicationBuilderExtensions
{
    /// <summary>
    /// Adds path-scoped Socket.IO middleware handling Engine.IO HTTP long-polling and WebSocket
    /// upgrades while leaving all other HTTP requests and WebSocket upgrades untouched for downstream
    /// middleware. Call <c>app.UseWebSockets()</c> before this method to enable WebSocket upgrades.
    /// </summary>
    /// <param name="app">Application builder.</param>
    /// <param name="server">Socket.IO server whose Engine.IO endpoint is mounted.</param>
    /// <param name="pathOverride">
    /// Optional path override applied to this endpoint. The path uses the same trailing-slash
    /// normalization as <see cref="SocketIoServerOptions.NormalizedPath"/>.
    /// </param>
    /// <returns>The application builder for chaining.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="app"/> or <paramref name="server"/> is <see langword="null"/>.</exception>
    /// <exception cref="ArgumentException"><paramref name="pathOverride"/> is invalid.</exception>
    public static IApplicationBuilder UseSocketIo(
        this IApplicationBuilder app,
        SocketIoServer server,
        string? pathOverride = null)
    {
        ArgumentNullException.ThrowIfNull(app);
        ArgumentNullException.ThrowIfNull(server);

        var effectivePath = ResolveEffectivePath(server, pathOverride);
        return app.Use(next => new SocketIoMiddleware(next, server, effectivePath).InvokeAsync);
    }

    internal static string ResolveEffectivePath(SocketIoServer server, string? pathOverride)
    {
        ArgumentNullException.ThrowIfNull(server);
        if (pathOverride is null)
        {
            return server.Options.NormalizedPath;
        }

        if (string.IsNullOrWhiteSpace(pathOverride)
            || !pathOverride.StartsWith('/')
            || pathOverride.Contains('?')
            || pathOverride.Contains('#')
            || pathOverride.Any(char.IsWhiteSpace)
            || pathOverride.Any(char.IsControl))
        {
            throw new ArgumentException(
                "pathOverride must start with '/' and must not contain whitespace, query strings or fragments.",
                nameof(pathOverride));
        }

        return SocketIoServerOptions.NormalizePath(pathOverride, server.Options.AddTrailingSlash);
    }
}
