using System.Collections.ObjectModel;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Diagnostics;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Existing Engine.IO session details consulted during request validation.
/// </summary>
/// <param name="Sid">Session identifier.</param>
/// <param name="Transport">Current transport name (<c>polling</c> or <c>websocket</c>).</param>
/// <param name="Protocol">Negotiated Engine.IO protocol revision (<c>4</c>).</param>
public sealed record EngineIoHandshakeSession(string Sid, string Transport, int Protocol);

/// <summary>
/// Result of validating an Engine.IO polling request or WebSocket upgrade against Node 6.6.13 verify/handshake rules.
/// </summary>
public sealed class EngineIoHandshakeValidationResult
{
    internal EngineIoHandshakeValidationResult(
        EngineIoHandshakeError? error,
        string? transport,
        string? sid,
        int protocol,
        bool isHandshake,
        bool isUpgrade,
        IReadOnlyDictionary<string, string> query,
        EngineIoHandshakeSession? existingSession)
    {
        Error = error;
        Transport = transport;
        Sid = sid;
        Protocol = protocol;
        IsHandshake = isHandshake;
        IsUpgrade = isUpgrade;
        Query = query;
        ExistingSession = existingSession;
    }

    /// <summary>Whether validation succeeded.</summary>
    public bool IsValid => Error is null;

    /// <summary>Validation error when <see cref="IsValid"/> is <see langword="false"/>.</summary>
    public EngineIoHandshakeError? Error { get; }

    /// <summary>Raw <c>transport</c> query value, or <see langword="null"/> when missing.</summary>
    public string? Transport { get; }

    /// <summary>Raw non-empty <c>sid</c> query value, or <see langword="null"/> for new handshakes.</summary>
    public string? Sid { get; }

    /// <summary>Computed Engine.IO protocol revision: <c>4</c> when <c>EIO=4</c>, otherwise <c>3</c>.</summary>
    public int Protocol { get; }

    /// <summary>Whether this request starts a new Engine.IO session (no <c>sid</c>).</summary>
    public bool IsHandshake { get; }

    /// <summary>Whether this request is a WebSocket upgrade.</summary>
    public bool IsUpgrade { get; }

    /// <summary>Whether the request carried a non-empty <c>sid</c>.</summary>
    public bool HasSid => !string.IsNullOrEmpty(Sid);

    /// <summary>Parsed query parameters used for validation.</summary>
    public IReadOnlyDictionary<string, string> Query { get; }

    /// <summary>Existing session when a known <c>sid</c> was supplied.</summary>
    public EngineIoHandshakeSession? ExistingSession { get; }
}

/// <summary>
/// Validates Engine.IO requests against Node Engine.IO 6.6.13 <c>Server.verify()</c> and
/// <c>BaseServer.handshake()</c> protocol-version rules, and exposes request error events/diagnostics.
/// </summary>
public sealed class EngineIoHandshakeValidator
{
    private readonly SocketIoServerOptions _options;

    /// <summary>Creates a validator using the supplied server options and diagnostics hook.</summary>
    /// <param name="options">Server options (transports, diagnostics).</param>
    public EngineIoHandshakeValidator(SocketIoServerOptions options)
    {
        ArgumentNullException.ThrowIfNull(options);
        _options = options;
    }

    /// <summary>Server options used by this validator.</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Diagnostics hook supplied through the server options.</summary>
    public ISocketIoDiagnostics Diagnostics => _options.Diagnostics;

    /// <summary>
    /// Raised for every request rejected by validation, matching Node's <c>connection_error</c>
    /// event. <see cref="EngineIoConnectionErrorEventArgs.Error"/> carries the code, message and context.
    /// </summary>
    public event Action<EngineIoConnectionErrorEventArgs>? ConnectionError;

    /// <summary>
    /// Validates an Engine.IO HTTP request or WebSocket upgrade.
    /// </summary>
    /// <param name="request">Host-agnostic request.</param>
    /// <param name="isUpgrade">Whether this request is a WebSocket upgrade.</param>
    /// <param name="sessionLookup">Returns the existing session for a <c>sid</c>, or <see langword="null"/> when unknown.</param>
    /// <param name="allowRequest">
    /// Optional handshake authorization hook matching Node <c>allowRequest</c>: return <see langword="null"/>
    /// to allow or <see cref="EngineIoHandshakeError.Forbidden"/> to reject with a custom message.
    /// </param>
    /// <returns>Validation result with parsed fields or a Node-compatible error.</returns>
    public EngineIoHandshakeValidationResult Validate(
        EngineIoHttpRequest request,
        bool isUpgrade = false,
        Func<string, EngineIoHandshakeSession?>? sessionLookup = null,
        Func<EngineIoHttpRequest, EngineIoHandshakeError?>? allowRequest = null)
    {
        ArgumentNullException.ThrowIfNull(request);

        var query = EngineIoRequestQuery.GetQuery(request);
        query.TryGetValue("transport", out var rawTransport);
        query.TryGetValue("sid", out var rawSid);
        var isHandshake = string.IsNullOrEmpty(rawSid);
        if (isHandshake)
        {
            rawSid = null;
        }

        var protocol = query.TryGetValue("EIO", out var eio)
            && string.Equals(eio, "4", StringComparison.Ordinal)
            ? 4
            : 3;

        EngineIoHandshakeError? error = null;
        EngineIoHandshakeSession? existingSession = null;

        // Node Server.verify() order: transport, Origin header, sid/session, then handshake rules.
        if (!IsTransportAllowed(rawTransport))
        {
            error = CreateError(EngineIoErrorCode.UnknownTransport, context =>
                context["transport"] = rawTransport);
        }
        else if (HasInvalidOriginHeader(request, out var invalidOrigin))
        {
            error = CreateError(EngineIoErrorCode.BadRequest, context =>
            {
                context["name"] = "INVALID_ORIGIN";
                context["origin"] = invalidOrigin;
            });
        }
        else if (isHandshake is false)
        {
            var session = sessionLookup?.Invoke(rawSid!);
            if (session is null)
            {
                error = CreateError(EngineIoErrorCode.UnknownSid, context =>
                    context["sid"] = rawSid);
            }
            else
            {
                existingSession = session;
                if (!isUpgrade
                    && !string.Equals(session.Transport, rawTransport, StringComparison.Ordinal))
                {
                    error = CreateError(EngineIoErrorCode.BadRequest, context =>
                    {
                        context["name"] = "TRANSPORT_MISMATCH";
                        context["transport"] = rawTransport;
                        context["previousTransport"] = session.Transport;
                    });
                }
                else if (session.Protocol != protocol)
                {
                    error = CreateError(EngineIoErrorCode.BadRequest, context =>
                    {
                        context["name"] = "PROTOCOL_MISMATCH";
                        context["protocol"] = protocol;
                        context["previousProtocol"] = session.Protocol;
                    });
                }
            }
        }
        else
        {
            if (!string.Equals(request.Method, "GET", StringComparison.Ordinal))
            {
                error = CreateError(EngineIoErrorCode.BadHandshakeMethod, context =>
                    context["method"] = request.Method);
            }
            else if (string.Equals(rawTransport, "websocket", StringComparison.Ordinal) && !isUpgrade)
            {
                error = CreateError(EngineIoErrorCode.BadRequest, context =>
                    context["name"] = "TRANSPORT_HANDSHAKE_ERROR");
            }
            else if (allowRequest is not null)
            {
                var denied = allowRequest(request);
                if (denied is not null)
                {
                    error = denied;
                }
            }

            // Node BaseServer.handshake(): EIO3 requests are rejected unless allowEIO3 is enabled
            // (this implementation never enables EIO3).
            if (error is null && protocol != 4)
            {
                error = CreateError(EngineIoErrorCode.UnsupportedProtocolVersion, context =>
                    context["protocol"] = protocol);
            }
        }

        var result = new EngineIoHandshakeValidationResult(
            error,
            rawTransport,
            rawSid,
            protocol,
            isHandshake,
            isUpgrade,
            CopyQuery(query),
            existingSession);

        if (error is not null)
        {
            _options.Diagnostics.ConnectionError(request.RemoteAddress, error.CodeValue, error.Message);
            ConnectionError?.Invoke(new EngineIoConnectionErrorEventArgs(request, error, isUpgrade));
        }

        return result;
    }

    private bool IsTransportAllowed(string? transport)
    {
        if (transport is null || string.Equals(transport, "webtransport", StringComparison.Ordinal))
        {
            return false;
        }

        foreach (var allowed in _options.Transports)
        {
            if (string.Equals(allowed, transport, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }

    private static bool HasInvalidOriginHeader(EngineIoHttpRequest request, out string? origin)
    {
        origin = EngineIoRequestHeaders.Get(request, "Origin");
        if (origin is null)
        {
            return false;
        }

        // Matches Node's validHdrChars table: HTAB (9), 32-126, and obs-text 128-255 are valid.
        foreach (var character in origin)
        {
            if (character == '\t'
                || (character >= 32 && character <= 126)
                || (character >= 128 && character <= 255))
            {
                continue;
            }

            return true;
        }

        return false;
    }

    private static EngineIoHandshakeError CreateError(
        EngineIoErrorCode code,
        Action<Dictionary<string, object?>> configure)
    {
        var context = new Dictionary<string, object?>(StringComparer.Ordinal);
        configure(context);
        return EngineIoHandshakeError.Create(code, context);
    }

    private static IReadOnlyDictionary<string, string> CopyQuery(IReadOnlyDictionary<string, string> query)
    {
        var copy = new Dictionary<string, string>(query.Count, StringComparer.Ordinal);
        foreach (var pair in query)
        {
            copy[pair.Key] = pair.Value;
        }

        return new ReadOnlyDictionary<string, string>(copy);
    }
}
