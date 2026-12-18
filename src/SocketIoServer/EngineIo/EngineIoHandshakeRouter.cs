using System.Diagnostics.CodeAnalysis;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>Outcome of routing an Engine.IO HTTP request or WebSocket upgrade.</summary>
public enum EngineIoRouteAction
{
    /// <summary>Request path did not match; caller must pass it through untouched.</summary>
    PassThrough,

    /// <summary>CORS preflight handled with a 204 response.</summary>
    Preflight,

    /// <summary>Validation failed and <see cref="EngineIoRouteResult.Response"/> contains the error response.</summary>
    Error,

    /// <summary>Validation succeeded; caller creates/resumes the session using <see cref="EngineIoRouteResult.Validation"/>.</summary>
    Valid,
}

/// <summary>Result of <see cref="EngineIoRequestRouter.Route"/>.</summary>
public sealed class EngineIoRouteResult
{
    private EngineIoRouteResult(
        EngineIoRouteAction action,
        EngineIoHandshakeValidationResult? validation,
        EngineIoHttpResponse? response)
    {
        Action = action;
        Validation = validation;
        Response = response;
    }

    /// <summary>Routing outcome.</summary>
    public EngineIoRouteAction Action { get; }

    /// <summary>Whether this router handled the request (anything other than <see cref="EngineIoRouteAction.PassThrough"/>).</summary>
    public bool IsHandled => Action != EngineIoRouteAction.PassThrough;

    /// <summary>Validation result when the request was validated (valid or error).</summary>
    public EngineIoHandshakeValidationResult? Validation { get; }

    /// <summary>Response to send for preflight or error outcomes; <see langword="null"/> for pass-through/valid.</summary>
    public EngineIoHttpResponse? Response { get; }

    internal static EngineIoRouteResult CreatePassThrough() =>
        new(EngineIoRouteAction.PassThrough, null, null);

    internal static EngineIoRouteResult CreatePreflight(EngineIoHttpResponse response) =>
        new(EngineIoRouteAction.Preflight, null, response);

    internal static EngineIoRouteResult CreateError(
        EngineIoHandshakeValidationResult validation,
        EngineIoHttpResponse response) =>
        new(EngineIoRouteAction.Error, validation, response);

    internal static EngineIoRouteResult CreateValid(EngineIoHandshakeValidationResult validation) =>
        new(EngineIoRouteAction.Valid, validation, null);
}

/// <summary>
/// Path-scoped Engine.IO request router combining path matching, CORS preflight handling, handshake
/// validation and Node-compatible error responses. Non-matching requests and upgrades are returned as
/// <see cref="EngineIoRouteAction.PassThrough"/> without CORS headers, validation or error events.
/// </summary>
public sealed class EngineIoRequestRouter
{
    private readonly SocketIoServerOptions _options;
    private readonly EngineIoHandshakeValidator _validator;

    /// <summary>Creates a router for the supplied server options.</summary>
    /// <param name="options">Server options.</param>
    public EngineIoRequestRouter(SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
        _validator = new EngineIoHandshakeValidator(options);
    }

    /// <summary>Server options used by this router.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Handshake validator used by this router (exposes request/connection error events).</summary>
    public EngineIoHandshakeValidator Validator => _validator;

    /// <summary>Whether <paramref name="request"/> targets the configured Engine.IO path.</summary>
    /// <param name="request">Request to check.</param>
    /// <returns><see langword="true"/> when the request belongs to this endpoint.</returns>
    public bool MatchesPath(EngineIoHttpRequest request) =>
        EngineIoPathMatcher.Matches(request, _options);

    /// <summary>
    /// Creates a CORS preflight response when the request matches the configured path, CORS is enabled
    /// and the method is <c>OPTIONS</c>.
    /// </summary>
    /// <param name="request">Incoming request.</param>
    /// <param name="response">Preflight response when handled.</param>
    /// <returns><see langword="true"/> when a preflight response was created.</returns>
    public bool TryCreatePreflightResponse(
        EngineIoHttpRequest request,
        [NotNullWhen(true)] out EngineIoHttpResponse? response)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!MatchesPath(request))
        {
            response = null;
            return false;
        }

        return EngineIoCors.TryHandlePreflight(request, _options.Cors, out response);
    }

    /// <summary>
    /// Routes and validates an Engine.IO HTTP request or WebSocket upgrade.
    /// </summary>
    /// <param name="request">Incoming request.</param>
    /// <param name="isUpgrade">Whether this is a WebSocket upgrade.</param>
    /// <param name="sessionLookup">Returns the existing session for a <c>sid</c>, or <see langword="null"/> when unknown.</param>
    /// <param name="allowRequest">Optional handshake authorization hook.</param>
    /// <returns>Routing outcome with response/validation details.</returns>
    public EngineIoRouteResult Route(
        EngineIoHttpRequest request,
        bool isUpgrade = false,
        Func<string, EngineIoHandshakeSession?>? sessionLookup = null,
        Func<EngineIoHttpRequest, EngineIoHandshakeError?>? allowRequest = null)
    {
        ArgumentNullException.ThrowIfNull(request);

        if (!MatchesPath(request))
        {
            return EngineIoRouteResult.CreatePassThrough();
        }

        if (TryCreatePreflightResponse(request, out var preflight))
        {
            return EngineIoRouteResult.CreatePreflight(preflight);
        }

        var validation = _validator.Validate(request, isUpgrade, sessionLookup, allowRequest);
        if (!validation.IsValid)
        {
            var error = validation.Error!;
            var response = isUpgrade
                ? EngineIoErrorResponses.CreateUpgradeRejectionResponse(error)
                : EngineIoErrorResponses.CreateHttpResponse(error);

            // CORS middleware runs before verify for HTTP requests, so actual error responses carry
            // CORS headers. Node abortUpgrade writes directly to the socket and does not include them.
            if (!isUpgrade)
            {
                EngineIoCors.ApplyResponseHeaders(response, request, _options.Cors);
            }

            return EngineIoRouteResult.CreateError(validation, response);
        }

        return EngineIoRouteResult.CreateValid(validation);
    }
}
