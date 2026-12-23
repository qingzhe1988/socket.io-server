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

    /// <summary>
    /// Maximum number of recent event packets retained for replay. Defaults to <c>10000</c>;
    /// oldest packets are evicted first when exceeded.
    /// </summary>
    public int MaxRetainedPackets { get; init; } = 10_000;

    /// <summary>
    /// Maximum estimated retained event payload bytes. Defaults to <c>16777216</c> (16 MiB);
    /// oldest packets are evicted first when exceeded and oversized single packets are not retained.
    /// </summary>
    public long MaxRetainedBytes { get; init; } = 16 * 1024 * 1024;

    /// <summary>
    /// Maximum number of disconnected sessions retained for recovery. Defaults to <c>10000</c>;
    /// the oldest disconnected session is evicted first when exceeded.
    /// </summary>
    public int MaxRetainedSessions { get; init; } = 10_000;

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

        if (MaxRetainedPackets <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxRetainedPackets),
                MaxRetainedPackets,
                "MaxRetainedPackets must be positive.");
        }

        if (MaxRetainedBytes <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxRetainedBytes),
                MaxRetainedBytes,
                "MaxRetainedBytes must be positive.");
        }

        if (MaxRetainedSessions <= 0)
        {
            throw new ArgumentOutOfRangeException(
                nameof(MaxRetainedSessions),
                MaxRetainedSessions,
                "MaxRetainedSessions must be positive.");
        }

        return this;
    }
}
