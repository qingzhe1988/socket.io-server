using System.Collections;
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
    private readonly Queue<StoredPacket> _packets = new();
    private long _retainedPacketBytes;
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
            var estimatedBytes = EstimateRetainedBytes(data);
            lock (_recoveryGate)
            {
                PruneLocked(_timeProvider.GetUtcNow());
                if (estimatedBytes <= _recoveryOptions.MaxRetainedBytes)
                {
                    while (_packets.Count >= _recoveryOptions.MaxRetainedPackets
                        || _retainedPacketBytes + estimatedBytes > _recoveryOptions.MaxRetainedBytes)
                    {
                        if (_packets.Count == 0)
                        {
                            break;
                        }

                        var evicted = _packets.Dequeue();
                        _retainedPacketBytes -= evicted.EstimatedBytes;
                    }

                    _packets.Enqueue(new StoredPacket(
                        offset,
                        packet.Namespace,
                        data,
                        new HashSet<string>(options.Rooms, StringComparer.Ordinal),
                        new HashSet<string>(options.Except, StringComparer.Ordinal),
                        _timeProvider.GetUtcNow(),
                        estimatedBytes));
                    _retainedPacketBytes += estimatedBytes;
                }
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
            if (!_sessions.ContainsKey(session.PrivateSessionId)
                && _sessions.Count >= _recoveryOptions.MaxRetainedSessions)
            {
                var oldestKey = default(string);
                var oldestTime = DateTimeOffset.MaxValue;
                foreach (var pair in _sessions)
                {
                    if (pair.Value.DisconnectedAt < oldestTime)
                    {
                        oldestTime = pair.Value.DisconnectedAt;
                        oldestKey = pair.Key;
                    }
                }

                if (oldestKey is not null)
                {
                    _sessions.Remove(oldestKey);
                }
            }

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

            var packetSnapshot = _packets.ToArray();
            var offsetIndex = -1;
            for (var index = 0; index < packetSnapshot.Length; index++)
            {
                if (string.Equals(packetSnapshot[index].Id, offset, StringComparison.Ordinal))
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
            for (var index = offsetIndex + 1; index < packetSnapshot.Length; index++)
            {
                var packet = packetSnapshot[index];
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

        while (_packets.Count > 0 && _packets.Peek().EmittedAt < cutoff)
        {
            var expired = _packets.Dequeue();
            _retainedPacketBytes -= expired.EstimatedBytes;
        }
    }

    private static long EstimateRetainedBytes(object?[] data)
    {
        long total = 0;
        foreach (var value in data)
        {
            total += EstimateValue(value, 0);
        }

        return total;
    }

    private static long EstimateValue(object? value, int depth)
    {
        switch (value)
        {
            case null:
                return 0;
            case string text:
                return 24L + (text.Length * 2L);
            case byte[] bytes:
                return 24L + bytes.Length;
            case ReadOnlyMemory<byte> memory:
                return 24L + memory.Length;
            case IDictionary dictionary when depth < 4:
            {
                long total = 64;
                var count = 0;
                foreach (DictionaryEntry entry in dictionary)
                {
                    if (++count > 1024)
                    {
                        break;
                    }

                    total += EstimateValue(entry.Key, depth + 1)
                        + EstimateValue(entry.Value, depth + 1);
                }

                return total;
            }
            case IEnumerable sequence when depth < 4:
            {
                long total = 64;
                var count = 0;
                foreach (var item in sequence)
                {
                    if (++count > 1024)
                    {
                        break;
                    }

                    total += EstimateValue(item, depth + 1);
                }

                return total;
            }
            default:
                return 64;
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
        DateTimeOffset EmittedAt,
        long EstimatedBytes);
}
