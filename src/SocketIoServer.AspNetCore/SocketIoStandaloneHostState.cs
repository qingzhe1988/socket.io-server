namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Observable lifecycle state of a <see cref="SocketIoStandaloneHost"/>.
/// </summary>
public enum SocketIoStandaloneHostState
{
    /// <summary>The host is stopped and not listening.</summary>
    Stopped,

    /// <summary>The host is starting a listener.</summary>
    Starting,

    /// <summary>The host is listening and accepting connections.</summary>
    Running,

    /// <summary>The host was paused; it is not listening but can be restarted with its saved options.</summary>
    Paused,

    /// <summary>The last start/rebind/restart operation failed. The host is not listening.</summary>
    Faulted,
}
