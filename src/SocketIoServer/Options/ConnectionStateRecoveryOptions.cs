namespace SocketIo.Protocol.Options;

/// <summary>
/// Connection state recovery settings matching Node Socket.IO 4.8
/// <c>connectionStateRecovery</c> defaults.
/// </summary>
public sealed class ConnectionStateRecoveryOptions
{
    /// <summary>
    /// Maximum time in milliseconds after a temporary disconnection during which the session can
    /// be restored. Defaults to <c>120000</c> (2 minutes); must be positive.
    /// </summary>
    public int MaxDisconnectionDuration { get; init; } = 120_000;

    /// <summary>
    /// Whether namespace middlewares are skipped when an existing session is restored.
    /// Defaults to <see langword="true"/>.
    /// </summary>
    public bool SkipMiddlewares { get; init; } = true;

    /// <summary>Validates option values and returns this instance.</summary>
    /// <returns>This options instance.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="MaxDisconnectionDuration"/> is not positive.</exception>
    public ConnectionStateRecoveryOptions Validate()
    {
        if (MaxDisconnectionDuration <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxDisconnectionDuration),
                MaxDisconnectionDuration,
                "MaxDisconnectionDuration must be a positive number of milliseconds.");
        }

        return this;
    }
}
