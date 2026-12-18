// Engine.IO polling-to-WebSocket upgrade policy: available upgrades, candidate validation and error mapping.
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Outcome of validating a candidate WebSocket upgrade against an existing Engine.IO session.
/// </summary>
public enum EngineIoUpgradeRejection
{
    /// <summary>The candidate upgrade is accepted.</summary>
    None = 0,

    /// <summary>The supplied <c>sid</c> is missing or does not match an existing session.</summary>
    UnknownSid,

    /// <summary>The candidate transport is not an allowed upgrade transport (must be <c>websocket</c>).</summary>
    InvalidTransport,

    /// <summary>Another upgrade is already in progress for the session.</summary>
    AlreadyUpgrading,

    /// <summary>The session has already been upgraded.</summary>
    AlreadyUpgraded,

    /// <summary>Upgrades are disabled or the configured transports do not allow a WebSocket upgrade.</summary>
    UpgradeNotAllowed,

    /// <summary>The session is closing, closed or disposed.</summary>
    SessionClosed,
}

/// <summary>
/// Upgrade policy helpers matching Node Engine.IO 6.6.13 <c>Server.upgrades()</c>,
/// <c>Socket.getAvailableUpgrades()</c>, <c>Server.verify()</c> and <c>Server.onWebSocket()</c>.
/// </summary>
public static class EngineIoUpgradePolicy
{
    private static readonly IReadOnlyList<string> PollingToWebSocketUpgrades =
        Array.AsReadOnly(new[] { WebSocketTransport.TransportName });

    private static readonly IReadOnlyList<string> NoUpgrades = Array.Empty<string>();

    /// <summary>
    /// Returns the Engine.IO <c>upgrades</c> list advertised for a connection using <paramref name="transportName"/>:
    /// <c>["websocket"]</c> only when both <c>polling</c> and <c>websocket</c> are configured and
    /// <see cref="SocketIoServerOptions.AllowUpgrades"/> is enabled.
    /// </summary>
    /// <param name="options">Server options.</param>
    /// <param name="transportName">Current connection transport name.</param>
    /// <returns>Available upgrade transport names in Node order.</returns>
    public static IReadOnlyList<string> GetAvailableUpgrades(SocketIoServerOptions options, string transportName)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (!options.AllowUpgrades
            || !string.Equals(transportName, PollingTransport.TransportName, StringComparison.Ordinal))
        {
            return NoUpgrades;
        }

        var pollingEnabled = false;
        var websocketEnabled = false;
        foreach (var transport in options.Transports)
        {
            if (string.Equals(transport, PollingTransport.TransportName, StringComparison.Ordinal))
            {
                pollingEnabled = true;
            }
            else if (string.Equals(transport, WebSocketTransport.TransportName, StringComparison.Ordinal))
            {
                websocketEnabled = true;
            }
        }

        return pollingEnabled && websocketEnabled ? PollingToWebSocketUpgrades : NoUpgrades;
    }

    /// <summary>
    /// Validates a candidate WebSocket upgrade request against a session.
    /// </summary>
    /// <param name="options">Server options.</param>
    /// <param name="sid">Candidate <c>sid</c> query value.</param>
    /// <param name="transport">Candidate <c>transport</c> query value.</param>
    /// <param name="sessionExists">Whether the session referenced by <paramref name="sid"/> exists.</param>
    /// <param name="isUpgrading">Whether the session is currently upgrading.</param>
    /// <param name="isUpgraded">Whether the session was already upgraded.</param>
    /// <param name="isClosed">Whether the session is closing/closed.</param>
    /// <returns>A rejection reason, or <see cref="EngineIoUpgradeRejection.None"/> when accepted.</returns>
    public static EngineIoUpgradeRejection ValidateCandidate(
        SocketIoServerOptions options,
        string? sid,
        string? transport,
        bool sessionExists,
        bool isUpgrading,
        bool isUpgraded,
        bool isClosed)
    {
        ArgumentNullException.ThrowIfNull(options);

        if (string.IsNullOrEmpty(transport)
            || !string.Equals(transport, WebSocketTransport.TransportName, StringComparison.Ordinal)
            || !ContainsTransport(options, transport))
        {
            return EngineIoUpgradeRejection.InvalidTransport;
        }

        if (string.IsNullOrEmpty(sid) || !sessionExists)
        {
            return EngineIoUpgradeRejection.UnknownSid;
        }

        if (isClosed)
        {
            return EngineIoUpgradeRejection.SessionClosed;
        }

        if (isUpgrading)
        {
            return EngineIoUpgradeRejection.AlreadyUpgrading;
        }

        if (isUpgraded)
        {
            return EngineIoUpgradeRejection.AlreadyUpgraded;
        }

        if (GetAvailableUpgrades(options, PollingTransport.TransportName).Count == 0)
        {
            return EngineIoUpgradeRejection.UpgradeNotAllowed;
        }

        return EngineIoUpgradeRejection.None;
    }

    /// <summary>
    /// Maps an upgrade rejection to the Engine.IO handshake error used for <c>connection_error</c> reporting.
    /// Unknown/invalid sid and transport rejections map to Node error codes 1 and 0; duplicate/closed
    /// candidates are closed at the WebSocket layer without a handshake error in Node and return <see langword="null"/>.
    /// </summary>
    /// <param name="rejection">Upgrade rejection reason.</param>
    /// <param name="sid">Optional candidate <c>sid</c>.</param>
    /// <param name="transport">Optional candidate transport.</param>
    /// <returns>Handshake error when one applies, otherwise <see langword="null"/>.</returns>
    public static EngineIoHandshakeError? ToHandshakeError(
        EngineIoUpgradeRejection rejection,
        string? sid = null,
        string? transport = null)
    {
        switch (rejection)
        {
            case EngineIoUpgradeRejection.UnknownSid:
                return EngineIoHandshakeError.Create(
                    EngineIoErrorCode.UnknownSid,
                    new Dictionary<string, object?>(StringComparer.Ordinal) { ["sid"] = sid });

            case EngineIoUpgradeRejection.InvalidTransport:
                return EngineIoHandshakeError.Create(
                    EngineIoErrorCode.UnknownTransport,
                    new Dictionary<string, object?>(StringComparer.Ordinal) { ["transport"] = transport });

            default:
                return null;
        }
    }

    private static bool ContainsTransport(SocketIoServerOptions options, string transport)
    {
        foreach (var allowed in options.Transports)
        {
            if (string.Equals(allowed, transport, StringComparison.Ordinal))
            {
                return true;
            }
        }

        return false;
    }
}
