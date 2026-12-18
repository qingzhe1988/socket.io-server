// Engine.IO polling-to-WebSocket upgrade state machine matching Node Engine.IO 6.6.13 Socket._maybeUpgrade.
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>Lifecycle status of a connection's polling-to-WebSocket upgrade.</summary>
public enum EngineIoUpgradeStatus
{
    /// <summary>No upgrade candidate has been started (or a previous failure was cleared).</summary>
    Idle,

    /// <summary>A candidate WebSocket is validating/probing and the upgrade timeout timer is active.</summary>
    Upgrading,

    /// <summary>The upgrade packet was received and the connection adopted the WebSocket transport.</summary>
    Upgraded,

    /// <summary>The candidate timed out, errored, closed or sent an invalid packet; the old polling transport remains.</summary>
    Failed,

    /// <summary>The connection or state machine closed/disposed.</summary>
    Closed,
}

/// <summary>
/// Polling-to-WebSocket upgrade state machine matching Node Engine.IO 6.6.13
/// <c>Socket._maybeUpgrade()</c>:
/// <list type="bullet">
/// <item>Candidate WebSocket validation (<c>sid</c>, transport, duplicate/upgraded/closed rejection).</item>
/// <item>Probe ping <c>2probe</c> replied with pong <c>3probe</c>, <c>upgrading</c> event and a 100ms
/// periodic noop check on the old polling transport.</item>
/// <item>Upgrade packet <c>5</c> discards/closes the old polling transport, adopts the WebSocket transport,
/// emits <c>upgrade</c> and flushes packets buffered by the old polling transport.</item>
/// <item><see cref="SocketIoServerOptions.UpgradeTimeout"/> expiry, candidate errors/closes and connection
/// close/dispose cleanup; the old polling transport stays usable after a failed upgrade.</item>
/// </list>
/// All timing is driven through <see cref="SocketIoServerOptions.TimeProvider"/>; no wall-clock timers or
/// delays are used. No heartbeat timers are created here: the existing <see cref="EngineIoConnection"/>
/// heartbeat continues on the adopted transport.
/// </summary>
public sealed class EngineIoUpgradeStateMachine : IAsyncDisposable
{
    /// <summary>
    /// Close status passed to the candidate transport when Node calls <c>transport.close()</c> without a
    /// WebSocket status code: clients observe <c>1005</c> (no status received).
    /// </summary>
    public const int NoStatusCloseCode = 1005;

    private const string ProbeData = "probe";

    private static readonly TimeSpan NoopInterval = TimeSpan.FromMilliseconds(100);

    private readonly object _sync = new();
    private readonly EngineIoConnection _connection;
    private readonly SocketIoServerOptions _options;

    private EngineIoUpgradeStatus _status = EngineIoUpgradeStatus.Idle;
    private bool _hasUpgraded;
    private bool _disposed;
    private WebSocketTransport? _candidate;
    private IEngineIoConnectionTransport? _oldTransport;
    private ITimer? _upgradeTimeoutTimer;
    private ITimer? _noopIntervalTimer;

    /// <summary>Creates an upgrade state machine for <paramref name="connection"/>.</summary>
    /// <param name="connection">Connection that owns the polling transport and heartbeat timers.</param>
    public EngineIoUpgradeStateMachine(EngineIoConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        _connection = connection;
        _options = connection.Options;
        _connection.Closed += HandleConnectionClosed;
    }

    /// <summary>Connection driven by this state machine.</summary>
    public EngineIoConnection Connection => _connection;

    /// <summary>Server options (upgrade timeout, transports, time source).</summary>
    public SocketIoServerOptions Options => _options;

    /// <summary>Current upgrade lifecycle status.</summary>
    public EngineIoUpgradeStatus Status
    {
        get
        {
            lock (_sync)
            {
                return _status;
            }
        }
    }

    /// <summary>Whether an upgrade candidate is currently being probed.</summary>
    public bool IsUpgrading => Status == EngineIoUpgradeStatus.Upgrading;

    /// <summary>Whether the connection ever completed an upgrade (Node <c>socket.upgraded</c>).</summary>
    public bool HasUpgraded
    {
        get
        {
            lock (_sync)
            {
                return _hasUpgraded;
            }
        }
    }

    /// <summary>Current candidate transport while <see cref="Status"/> is <see cref="EngineIoUpgradeStatus.Upgrading"/>.</summary>
    public WebSocketTransport? Candidate
    {
        get
        {
            lock (_sync)
            {
                return _candidate;
            }
        }
    }

    /// <summary>
    /// Validates a candidate upgrade against this connection without starting it.
    /// </summary>
    /// <param name="sid">Candidate <c>sid</c> query value.</param>
    /// <param name="transport">Candidate <c>transport</c> query value.</param>
    /// <returns>The rejection reason, or <see cref="EngineIoUpgradeRejection.None"/> when accepted.</returns>
    public EngineIoUpgradeRejection ValidateCandidate(string? sid, string? transport)
    {
        lock (_sync)
        {
            return ValidateCandidateLocked(sid, transport);
        }
    }

    /// <summary>
    /// Validates and starts an upgrade candidate for the existing polling connection. On rejection the candidate
    /// WebSocket is closed (without a status code) and the current transport/state is left untouched.
    /// Accepted candidates start the <see cref="SocketIoServerOptions.UpgradeTimeout"/> timer; feed inbound
    /// candidate packets through <see cref="HandleCandidatePacketAsync"/> or
    /// <see cref="RunCandidateReceiveLoopAsync"/>.
    /// </summary>
    /// <param name="sid">Candidate <c>sid</c> query value.</param>
    /// <param name="transport">Candidate <c>transport</c> query value.</param>
    /// <param name="candidate">Candidate WebSocket transport.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The rejection reason, or <see cref="EngineIoUpgradeRejection.None"/> when started.</returns>
    public async Task<EngineIoUpgradeRejection> BeginUpgradeAsync(
        string? sid,
        string? transport,
        WebSocketTransport candidate,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(candidate);
        cancellationToken.ThrowIfCancellationRequested();

        EngineIoUpgradeRejection rejection;
        lock (_sync)
        {
            rejection = ValidateCandidateLocked(sid, transport);
            if (rejection == EngineIoUpgradeRejection.None)
            {
                _status = EngineIoUpgradeStatus.Upgrading;
                _candidate = candidate;
                _oldTransport = _connection.CurrentTransport;
                _upgradeTimeoutTimer = _options.TimeProvider.CreateTimer(
                    OnUpgradeTimeoutElapsed,
                    this,
                    TimeSpan.FromMilliseconds(_options.UpgradeTimeout),
                    Timeout.InfiniteTimeSpan);
            }
        }

        if (rejection != EngineIoUpgradeRejection.None)
        {
            await CloseCandidateAsync(candidate).ConfigureAwait(false);
        }

        return rejection;
    }

    /// <summary>
    /// Validates and starts an upgrade candidate using the <c>sid</c>/<c>transport</c> query parameters of
    /// <paramref name="request"/>.
    /// </summary>
    /// <param name="request">Incoming WebSocket upgrade request.</param>
    /// <param name="candidate">Candidate WebSocket transport.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The rejection reason, or <see cref="EngineIoUpgradeRejection.None"/> when started.</returns>
    public Task<EngineIoUpgradeRejection> BeginUpgradeAsync(
        EngineIoHttpRequest request,
        WebSocketTransport candidate,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(request);
        var query = EngineIoRequestQuery.GetQuery(request);
        query.TryGetValue("sid", out var sid);
        query.TryGetValue("transport", out var transport);
        return BeginUpgradeAsync(sid, transport, candidate, cancellationToken);
    }

    /// <summary>
    /// Processes one decoded packet received from the candidate WebSocket while upgrading: <c>2probe</c>
    /// replies <c>3probe</c> + <c>upgrading</c> event + 100ms noop interval; <c>5</c> adopts the transport;
    /// any other packet closes the candidate and leaves polling intact. After a completed upgrade, packets are
    /// forwarded to <see cref="EngineIoConnection.ReceivePacketAsync"/>.
    /// </summary>
    /// <param name="packet">Decoded candidate packet.</param>
    /// <returns>A task that completes when packet handling finishes.</returns>
    public Task HandleCandidatePacketAsync(EngineIoPacket packet)
    {
        ArgumentNullException.ThrowIfNull(packet);
        return HandleCandidatePacketCoreAsync(packet, null);
    }

    /// <summary>
    /// Runs the candidate WebSocket receive loop: probes/upgrade packets are handled by the upgrade state
    /// machine, and packets received after adoption are forwarded to the connection. Ends when the candidate
    /// closes/errors or the upgrade is aborted.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>A task that completes when the candidate receive loop ends.</returns>
    public async Task RunCandidateReceiveLoopAsync(CancellationToken cancellationToken = default)
    {
        WebSocketTransport? candidate;
        lock (_sync)
        {
            if (_status != EngineIoUpgradeStatus.Upgrading || _candidate is null)
            {
                return;
            }

            candidate = _candidate;
        }

        while (!cancellationToken.IsCancellationRequested)
        {
            var status = Status;
            if (status is not (EngineIoUpgradeStatus.Upgrading or EngineIoUpgradeStatus.Upgraded))
            {
                return;
            }

            EngineIoPacket? packet;
            try
            {
                packet = await candidate.ReceivePacketAsync(cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                return;
            }
            catch (Exception)
            {
                await HandleCandidateTransportErrorAsync().ConfigureAwait(false);
                return;
            }

            if (packet is null)
            {
                await HandleCandidateClosedAsync().ConfigureAwait(false);
                return;
            }

            status = Status;
            if (status == EngineIoUpgradeStatus.Upgrading)
            {
                await HandleCandidatePacketCoreAsync(packet, candidate).ConfigureAwait(false);
            }
            else if (status == EngineIoUpgradeStatus.Upgraded)
            {
                await _connection.ReceivePacketAsync(packet).ConfigureAwait(false);
            }
            else
            {
                return;
            }
        }
    }

    /// <summary>
    /// Handles a candidate transport error while upgrading (fails the upgrade and closes the candidate) or
    /// after upgrade (closes the connection with Node reason <c>transport error</c>).
    /// </summary>
    /// <returns>A task that completes when cleanup finishes.</returns>
    public Task HandleCandidateTransportErrorAsync() => HandleCandidateTerminatedAsync(transportError: true);

    /// <summary>
    /// Handles a candidate remote close while upgrading (fails the upgrade and leaves polling intact) or after
    /// upgrade (closes the connection with Node reason <c>transport close</c>).
    /// </summary>
    /// <returns>A task that completes when cleanup finishes.</returns>
    public Task HandleCandidateClosedAsync() => HandleCandidateTerminatedAsync(transportError: false);

    /// <summary>Disposes upgrade timers/candidate state and detaches from the connection close event.</summary>
    public async ValueTask DisposeAsync()
    {
        ITimer? timeoutTimer = null;
        ITimer? noopTimer = null;
        WebSocketTransport? candidateToClose = null;

        lock (_sync)
        {
            if (_disposed)
            {
                return;
            }

            _disposed = true;
            timeoutTimer = _upgradeTimeoutTimer;
            _upgradeTimeoutTimer = null;
            noopTimer = _noopIntervalTimer;
            _noopIntervalTimer = null;
            if (_status == EngineIoUpgradeStatus.Upgrading && _candidate is not null)
            {
                candidateToClose = _candidate;
                _status = EngineIoUpgradeStatus.Closed;
            }

            _candidate = null;
            _oldTransport = null;
            _connection.Closed -= HandleConnectionClosed;
        }

        timeoutTimer?.Dispose();
        noopTimer?.Dispose();
        if (candidateToClose is not null)
        {
            await CloseCandidateAsync(candidateToClose).ConfigureAwait(false);
        }
    }

    private EngineIoUpgradeRejection ValidateCandidateLocked(string? sid, string? transport)
    {
        var sessionExists = !string.IsNullOrEmpty(sid)
            && string.Equals(sid, _connection.Sid, StringComparison.Ordinal);
        var isClosed = _disposed
            || _status == EngineIoUpgradeStatus.Closed
            || _connection.State is EngineIoConnectionState.Closing or EngineIoConnectionState.Closed;

        return EngineIoUpgradePolicy.ValidateCandidate(
            _options,
            sid,
            transport,
            sessionExists,
            _status == EngineIoUpgradeStatus.Upgrading,
            _hasUpgraded,
            isClosed);
    }

    private async Task HandleCandidatePacketCoreAsync(EngineIoPacket packet, WebSocketTransport? source)
    {
        EngineIoUpgradeStatus status;
        WebSocketTransport? candidate;
        lock (_sync)
        {
            status = _status;
            candidate = _candidate;
        }

        if (status == EngineIoUpgradeStatus.Upgraded)
        {
            await _connection.ReceivePacketAsync(packet).ConfigureAwait(false);
            return;
        }

        if (status != EngineIoUpgradeStatus.Upgrading || candidate is null)
        {
            return;
        }

        if (source is not null && !ReferenceEquals(source, candidate))
        {
            return;
        }

        if (_connection.State != EngineIoConnectionState.Open)
        {
            await FailUpgradeAsync(candidate).ConfigureAwait(false);
            return;
        }

        if (packet.Type == EngineIoPacketType.Ping
            && string.Equals(packet.Data, ProbeData, StringComparison.Ordinal))
        {
            await HandleProbeAsync(candidate).ConfigureAwait(false);
            return;
        }

        if (packet.Type == EngineIoPacketType.Upgrade)
        {
            await CompleteUpgradeAsync(candidate).ConfigureAwait(false);
            return;
        }

        // Any other packet on the candidate while upgrading aborts the upgrade and closes the candidate.
        await FailUpgradeAsync(candidate).ConfigureAwait(false);
    }

    private async Task HandleProbeAsync(WebSocketTransport candidate)
    {
        try
        {
            await candidate.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Pong, ProbeData))
                .ConfigureAwait(false);
        }
        catch (Exception)
        {
            await FailUpgradeAsync(candidate).ConfigureAwait(false);
            return;
        }

        bool stillUpgrading;
        lock (_sync)
        {
            stillUpgrading = _status == EngineIoUpgradeStatus.Upgrading
                && ReferenceEquals(_candidate, candidate);
        }

        if (!stillUpgrading)
        {
            return;
        }

        _connection.RaiseUpgrading(candidate.Name);
        RestartNoopInterval(candidate);
    }

    private async Task CompleteUpgradeAsync(WebSocketTransport candidate)
    {
        ITimer? timeoutTimer = null;
        ITimer? noopTimer = null;
        var canAdopt = false;

        lock (_sync)
        {
            if (_status != EngineIoUpgradeStatus.Upgrading
                || _candidate is null
                || !ReferenceEquals(_candidate, candidate))
            {
                return;
            }

            if (_connection.State == EngineIoConnectionState.Open)
            {
                _status = EngineIoUpgradeStatus.Upgraded;
                _hasUpgraded = true;
                _candidate = null;
                _oldTransport = null;
                timeoutTimer = _upgradeTimeoutTimer;
                _upgradeTimeoutTimer = null;
                noopTimer = _noopIntervalTimer;
                _noopIntervalTimer = null;
                canAdopt = true;
            }
        }

        if (!canAdopt)
        {
            await FailUpgradeAsync(candidate).ConfigureAwait(false);
            return;
        }

        timeoutTimer?.Dispose();
        noopTimer?.Dispose();

        try
        {
            await _connection.AdoptUpgradeTransportAsync(
                candidate,
                () => _connection.RaiseUpgrade(candidate.Name)).ConfigureAwait(false);
        }
        catch (Exception)
        {
            await CloseCandidateAsync(candidate).ConfigureAwait(false);
            await _connection.HandleTransportErrorAsync("upgrade failed").ConfigureAwait(false);
            return;
        }

        if (_connection.State == EngineIoConnectionState.Closing)
        {
            await CloseCandidateAsync(candidate).ConfigureAwait(false);
        }
    }

    private async Task FailUpgradeAsync(WebSocketTransport? expectedCandidate)
    {
        ITimer? timeoutTimer = null;
        ITimer? noopTimer = null;
        WebSocketTransport? candidateToClose = null;

        lock (_sync)
        {
            if (_status != EngineIoUpgradeStatus.Upgrading || _candidate is null)
            {
                return;
            }

            if (expectedCandidate is not null && !ReferenceEquals(_candidate, expectedCandidate))
            {
                return;
            }

            candidateToClose = _candidate;
            var connectionClosed = _connection.State is EngineIoConnectionState.Closing
                or EngineIoConnectionState.Closed;
            _status = connectionClosed ? EngineIoUpgradeStatus.Closed : EngineIoUpgradeStatus.Failed;
            _candidate = null;
            _oldTransport = null;
            timeoutTimer = _upgradeTimeoutTimer;
            _upgradeTimeoutTimer = null;
            noopTimer = _noopIntervalTimer;
            _noopIntervalTimer = null;
        }

        timeoutTimer?.Dispose();
        noopTimer?.Dispose();
        if (candidateToClose is not null)
        {
            await CloseCandidateAsync(candidateToClose).ConfigureAwait(false);
        }
    }

    private async Task HandleCandidateTerminatedAsync(bool transportError)
    {
        EngineIoUpgradeStatus status;
        WebSocketTransport? candidate;
        lock (_sync)
        {
            status = _status;
            candidate = _candidate;
        }

        if (status == EngineIoUpgradeStatus.Upgrading)
        {
            await FailUpgradeAsync(candidate).ConfigureAwait(false);
            return;
        }

        if (status != EngineIoUpgradeStatus.Upgraded)
        {
            return;
        }

        if (transportError)
        {
            await _connection.HandleTransportErrorAsync().ConfigureAwait(false);
        }
        else
        {
            await _connection.HandleTransportCloseAsync().ConfigureAwait(false);
        }
    }

    private void RestartNoopInterval(WebSocketTransport candidate)
    {
        ITimer? previous;
        lock (_sync)
        {
            if (_status != EngineIoUpgradeStatus.Upgrading || !ReferenceEquals(_candidate, candidate))
            {
                return;
            }

            previous = _noopIntervalTimer;
            _noopIntervalTimer = _options.TimeProvider.CreateTimer(
                OnNoopIntervalElapsed,
                this,
                NoopInterval,
                NoopInterval);
        }

        previous?.Dispose();
    }

    private static void OnNoopIntervalElapsed(object? state) =>
        ((EngineIoUpgradeStateMachine)state!).SendNoopIfWritable();

    private void SendNoopIfWritable()
    {
        IEngineIoConnectionTransport? oldTransport;
        lock (_sync)
        {
            if (_status != EngineIoUpgradeStatus.Upgrading || _disposed)
            {
                return;
            }

            oldTransport = _oldTransport;
        }

        if (oldTransport is not PollingTransport polling || !polling.IsWritable)
        {
            return;
        }

        try
        {
            var sendTask = polling.SendPacketAsync(new EngineIoPacket(EngineIoPacketType.Noop, string.Empty));
            if (sendTask.IsFaulted)
            {
                _ = sendTask.Exception;
            }
            else if (!sendTask.IsCompleted)
            {
                _ = ObserveSendAsync(sendTask);
            }
        }
        catch (Exception)
        {
            // Noop writes are best-effort; the polling transport handles its own request errors.
        }
    }

    private static async Task ObserveSendAsync(Task sendTask)
    {
        try
        {
            await sendTask.ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }

    private static void OnUpgradeTimeoutElapsed(object? state)
    {
        var machine = (EngineIoUpgradeStateMachine)state!;
        _ = RunObservedAsync(machine.FailUpgradeAsync(null));
    }

    private void HandleConnectionClosed(string reason, string? description) =>
        _ = RunObservedAsync(HandleConnectionClosedAsync());

    private async Task HandleConnectionClosedAsync()
    {
        ITimer? timeoutTimer = null;
        ITimer? noopTimer = null;
        WebSocketTransport? candidateToClose = null;

        lock (_sync)
        {
            if (_status == EngineIoUpgradeStatus.Upgrading)
            {
                candidateToClose = _candidate;
            }

            _status = EngineIoUpgradeStatus.Closed;
            _candidate = null;
            _oldTransport = null;
            timeoutTimer = _upgradeTimeoutTimer;
            _upgradeTimeoutTimer = null;
            noopTimer = _noopIntervalTimer;
            _noopIntervalTimer = null;
        }

        timeoutTimer?.Dispose();
        noopTimer?.Dispose();
        if (candidateToClose is not null)
        {
            await CloseCandidateAsync(candidateToClose).ConfigureAwait(false);
        }
    }

    private static async Task RunObservedAsync(Task task)
    {
        try
        {
            await task.ConfigureAwait(false);
        }
        catch (Exception)
        {
        }
    }

    private static async Task CloseCandidateAsync(WebSocketTransport candidate)
    {
        try
        {
            await candidate.CloseAsync(NoStatusCloseCode, null).ConfigureAwait(false);
        }
        catch (Exception)
        {
            // Candidate cleanup is best-effort and must not affect the existing polling transport.
        }
    }
}
