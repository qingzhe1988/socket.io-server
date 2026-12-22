using System.Globalization;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;

namespace SocketIo.Protocol.Adapters;

/// <summary>Session snapshot persisted when a recoverable socket disconnects.</summary>
public sealed class SocketIoPersistedSession
{
    /// <summary>Socket identifier to restore.</summary>
    public string SocketId { get; init; } = string.Empty;

    /// <summary>Private session identifier sent to the client as <c>pid</c>.</summary>
    public string PrivateSessionId { get; init; } = string.Empty;

    /// <summary>Rooms joined by the socket at disconnect time.</summary>
    public IReadOnlySet<string> Rooms { get; init; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Per-socket data object at disconnect time.</summary>
    public JsonObject Data { get; init; } = new();
}

/// <summary>Session state restored for a reconnecting socket, including missed events.</summary>
public sealed class SocketIoRecoveredSession
{
    /// <summary>Restored socket identifier.</summary>
    public string SocketId { get; init; } = string.Empty;

    /// <summary>Restored private session identifier.</summary>
    public string PrivateSessionId { get; init; } = string.Empty;

    /// <summary>Restored room memberships.</summary>
    public IReadOnlySet<string> Rooms { get; init; } = new HashSet<string>(StringComparer.Ordinal);

    /// <summary>Restored per-socket data object.</summary>
    public JsonObject Data { get; init; } = new();

    /// <summary>Events emitted after the client's last known offset.</summary>
    public IReadOnlyList<AdapterBroadcastPacket> MissedPackets { get; init; } =
        Array.Empty<AdapterBroadcastPacket>();
}

/// <summary>Optional adapter contract enabling connection state recovery.</summary>
public interface IConnectionStateRecoveryAdapter
{
    /// <summary>Persists a disconnected socket session for later restoration.</summary>
    /// <param name="session">Session snapshot.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    Task PersistSessionAsync(
        SocketIoPersistedSession session,
        CancellationToken cancellationToken = default);

    /// <summary>Restores a session by private id and last received event offset.</summary>
    /// <param name="privateSessionId">Private session identifier (<c>pid</c>).</param>
    /// <param name="offset">Last event offset received by the client.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The restored session and missed events, or <see langword="null"/> when unavailable.</returns>
    Task<SocketIoRecoveredSession?> RestoreSessionAsync(
        string privateSessionId,
        string offset,
        CancellationToken cancellationToken = default);
}

/// <summary>
/// In-memory adapter with connection state recovery matching Node Socket.IO 4.8
/// <c>SessionAwareAdapter</c>: retains recoverable event packets for the configured duration,
/// appends an offset to each packet, and replays missed packets on reconnect.
/// </summary>
public sealed class SessionAwareAdapter : InMemoryAdapter, IConnectionStateRecoveryAdapter
{
    private readonly object _recoveryGate = new();
    private readonly TimeProvider _timeProvider;
    private readonly ConnectionStateRecoveryOptions _recoveryOptions;
    private readonly Dictionary<string, StoredSession> _sessions = new(StringComparer.Ordinal);
    private readonly List<StoredPacket> _packets = new();
    private long _nextOffset;

    /// <summary>Creates a session-aware adapter for a namespace.</summary>
    /// <param name="namespace">Adapter-facing namespace view.</param>
    /// <param name="timeProvider">Optional time source; defaults to <see cref="TimeProvider.System"/>.</param>
    /// <param name="options">Optional recovery options; defaults to Node defaults.</param>
    public SessionAwareAdapter(
        IAdapterNamespace @namespace,
        TimeProvider? timeProvider = null,
        ConnectionStateRecoveryOptions? options = null)
        : base(@namespace, timeProvider)
    {
        _timeProvider = timeProvider ?? TimeProvider.System;
        _recoveryOptions = (options ?? new ConnectionStateRecoveryOptions()).Validate();
    }

    /// <inheritdoc />
    public override async Task Broadcast(
        AdapterBroadcastPacket packet,
        BroadcastOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(packet);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        if (packet.Type == SocketIoPacketType.Event
            && !packet.Id.HasValue
            && !options.IsVolatile)
        {
            var offset = NextOffset();
            var data = new object?[packet.Data.Length + 1];
            Array.Copy(packet.Data, data, packet.Data.Length);
            data[^1] = offset;
            lock (_recoveryGate)
            {
                PruneLocked(_timeProvider.GetUtcNow());
                _packets.Add(new StoredPacket(
                    offset,
                    packet.Namespace,
                    data,
                    new HashSet<string>(options.Rooms, StringComparer.Ordinal),
                    new HashSet<string>(options.Except, StringComparer.Ordinal),
                    _timeProvider.GetUtcNow()));
            }

            packet = new AdapterBroadcastPacket(packet.Type, packet.Namespace, data, packet.Id);
        }

        await base.Broadcast(packet, options, cancellationToken).ConfigureAwait(false);
    }

    /// <inheritdoc />
    public Task PersistSessionAsync(
        SocketIoPersistedSession session,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(session);
        cancellationToken.ThrowIfCancellationRequested();
        if (string.IsNullOrEmpty(session.SocketId) || string.IsNullOrEmpty(session.PrivateSessionId))
        {
            return Task.CompletedTask;
        }

        var now = _timeProvider.GetUtcNow();
        lock (_recoveryGate)
        {
            PruneLocked(now);
            var rooms = new HashSet<string>(session.Rooms, StringComparer.Ordinal);
            _sessions[session.PrivateSessionId] = new StoredSession(
                session.SocketId,
                session.PrivateSessionId,
                rooms,
                (JsonObject)session.Data.DeepClone(),
                now);
        }

        return Task.CompletedTask;
    }

    /// <inheritdoc />
    public Task<SocketIoRecoveredSession?> RestoreSessionAsync(
        string privateSessionId,
        string offset,
        CancellationToken cancellationToken = default)
    {
        if (string.IsNullOrEmpty(privateSessionId))
        {
            throw new ArgumentException("Private session id must not be empty.", nameof(privateSessionId));
        }

        ArgumentNullException.ThrowIfNull(offset);
        cancellationToken.ThrowIfCancellationRequested();

        var now = _timeProvider.GetUtcNow();
        lock (_recoveryGate)
        {
            PruneLocked(now);
            if (!_sessions.TryGetValue(privateSessionId, out var session))
            {
                return Task.FromResult<SocketIoRecoveredSession?>(null);
            }

            if (now - session.DisconnectedAt > TimeSpan.FromMilliseconds(_recoveryOptions.MaxDisconnectionDuration))
            {
                _sessions.Remove(privateSessionId);
                return Task.FromResult<SocketIoRecoveredSession?>(null);
            }

            var offsetIndex = -1;
            for (var index = 0; index < _packets.Count; index++)
            {
                if (string.Equals(_packets[index].Id, offset, StringComparison.Ordinal))
                {
                    offsetIndex = index;
                    break;
                }
            }

            if (offsetIndex < 0)
            {
                return Task.FromResult<SocketIoRecoveredSession?>(null);
            }

            var missed = new List<AdapterBroadcastPacket>();
            for (var index = offsetIndex + 1; index < _packets.Count; index++)
            {
                var packet = _packets[index];
                if (ShouldIncludePacket(session.Rooms, packet))
                {
                    missed.Add(new AdapterBroadcastPacket(
                        SocketIoPacketType.Event,
                        packet.Namespace,
                        packet.Data,
                        null));
                }
            }

            var restored = new SocketIoRecoveredSession
            {
                SocketId = session.SocketId,
                PrivateSessionId = session.PrivateSessionId,
                Rooms = new HashSet<string>(session.Rooms, StringComparer.Ordinal),
                Data = (JsonObject)session.Data.DeepClone(),
                MissedPackets = missed,
            };
            return Task.FromResult<SocketIoRecoveredSession?>(restored);
        }
    }

    private string NextOffset() =>
        Interlocked.Increment(ref _nextOffset).ToString("x", CultureInfo.InvariantCulture);

    private void PruneLocked(DateTimeOffset now)
    {
        var cutoff = now - TimeSpan.FromMilliseconds(_recoveryOptions.MaxDisconnectionDuration);
        var sessionKeys = new List<string>();
        foreach (var pair in _sessions)
        {
            if (pair.Value.DisconnectedAt < cutoff)
            {
                sessionKeys.Add(pair.Key);
            }
        }

        foreach (var key in sessionKeys)
        {
            _sessions.Remove(key);
        }

        if (_packets.Count == 0)
        {
            return;
        }

        var firstAlive = 0;
        while (firstAlive < _packets.Count && _packets[firstAlive].EmittedAt < cutoff)
        {
            firstAlive++;
        }

        if (firstAlive > 0)
        {
            _packets.RemoveRange(0, firstAlive);
        }
    }

    private static bool ShouldIncludePacket(IReadOnlySet<string> sessionRooms, StoredPacket packet)
    {
        var included = packet.Rooms.Count == 0
            || sessionRooms.Any(packet.Rooms.Contains);
        if (!included)
        {
            return false;
        }

        foreach (var except in packet.Except)
        {
            if (sessionRooms.Contains(except))
            {
                return false;
            }
        }

        return true;
    }

    private sealed record StoredSession(
        string SocketId,
        string PrivateSessionId,
        HashSet<string> Rooms,
        JsonObject Data,
        DateTimeOffset DisconnectedAt);

    private sealed record StoredPacket(
        string Id,
        string Namespace,
        object?[] Data,
        HashSet<string> Rooms,
        HashSet<string> Except,
        DateTimeOffset EmittedAt);
}
