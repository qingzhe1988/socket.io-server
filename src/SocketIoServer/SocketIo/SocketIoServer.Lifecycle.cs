using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.EngineIo;

namespace Queeny.Registry.Protocol.SocketIo;

public partial class SocketIoServer
{
    private const string ServerShutdownReason = "server shutting down";

    private readonly object _clientsGate = new();
    private readonly object _lifecycleGate = new();
    private readonly Dictionary<string, SocketIoClient> _clients = new(StringComparer.Ordinal);
    private Task? _closeTask;
    private volatile bool _closing;
    private volatile bool _closed;
    private long _connectionErrorCount;

    internal bool IsClosing => _closing;

    internal bool IsClosed => _closed;

    internal long ConnectionErrorCount => Interlocked.Read(ref _connectionErrorCount);

    internal IReadOnlyList<SocketIoClient> Clients
    {
        get
        {
            lock (_clientsGate)
            {
                return _clients.Values.Distinct().ToArray();
            }
        }
    }

    public Task CloseAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();

        Task closeTask;
        TaskCompletionSource? starter = null;
        lock (_lifecycleGate)
        {
            if (_closeTask is null)
            {
                _closing = true;
                starter = new TaskCompletionSource(TaskCreationOptions.RunContinuationsAsynchronously);
                _closeTask = starter.Task;
            }

            closeTask = _closeTask;
        }

        if (starter is not null)
        {
            _ = RunCloseAsync(starter);
        }

        return cancellationToken.CanBeCanceled ? closeTask.WaitAsync(cancellationToken) : closeTask;
    }

    private void WireEngine(EngineIoServer engine)
    {
        engine.ConnectionOpened += OnEngineConnectionOpened;
        engine.PacketReceived += OnEnginePacketReceived;
        engine.ConnectionClosed += OnEngineConnectionClosed;
        engine.ConnectionError += OnEngineConnectionError;
    }

    private void DetachEngineEvents()
    {
        if (_engine is null)
        {
            return;
        }

        _engine.ConnectionOpened -= OnEngineConnectionOpened;
        _engine.PacketReceived -= OnEnginePacketReceived;
        _engine.ConnectionClosed -= OnEngineConnectionClosed;
        _engine.ConnectionError -= OnEngineConnectionError;
    }

    private void OnEngineConnectionOpened(EngineIoConnection connection)
    {
        if (EnsureClientForConnection(connection) is null && _closing && !connection.IsClosed)
        {
            _ = connection.CloseAsync();
        }
    }

    private void OnEnginePacketReceived(EngineIoConnection connection, EngineIoPacket packet)
    {
        if (packet.Type == EngineIoPacketType.Message)
        {
            _ = EnsureClientForConnection(connection);
        }
    }

    private void OnEngineConnectionClosed(EngineIoConnection connection, string reason, string? description)
    {
        lock (_clientsGate)
        {
            _clients.Remove(connection.Sid);
        }
    }

    private void OnEngineConnectionError(EngineIoConnectionErrorEventArgs args)
    {
        Interlocked.Increment(ref _connectionErrorCount);
    }

    private SocketIoClient? EnsureClientForConnection(EngineIoConnection connection)
    {
        ArgumentNullException.ThrowIfNull(connection);
        lock (_clientsGate)
        {
            if (_clients.TryGetValue(connection.Sid, out var existing))
            {
                return existing;
            }

            if (_closing || connection.IsClosed)
            {
                return null;
            }

            SocketIoClient client;
            var request = connection.HandshakeRequest;
            try
            {
                client = request is null
                    ? new SocketIoClient(connection, _options, this)
                    : new SocketIoClient(connection, _options, this, request);
            }
            catch (Exception)
            {
                return null;
            }

            if (client.IsClosed)
            {
                return null;
            }

            client.Closed += (_, _) => RemoveClient(connection.Sid, client);
            _clients[connection.Sid] = client;
            return client;
        }
    }

    private void RemoveClient(string sid, SocketIoClient client)
    {
        lock (_clientsGate)
        {
            if (_clients.TryGetValue(sid, out var current) && ReferenceEquals(current, client))
            {
                _clients.Remove(sid);
            }
        }
    }

    private async Task RunCloseAsync(TaskCompletionSource completion)
    {
        try
        {
            List<SocketIoNamespace> namespaces;
            lock (_namespacesGate)
            {
                namespaces = _namespaces.Values.Distinct().ToList();
            }

            foreach (var @namespace in namespaces)
            {
                try
                {
                    @namespace.FailPendingServerSideEmits(ServerShutdownReason);
                }
                catch (Exception)
                {
                }
            }

            foreach (var @namespace in namespaces)
            {
                try
                {
                    await @namespace
                        .ShutdownForServerCloseAsync(ServerShutdownReason, CancellationToken.None)
                        .ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }

            var adapterCloseTasks = new List<Task>(namespaces.Count);
            foreach (var @namespace in namespaces)
            {
                adapterCloseTasks.Add(CloseAdapterSafeAsync(@namespace.Adapter));
            }

            if (adapterCloseTasks.Count > 0)
            {
                await Task.WhenAll(adapterCloseTasks).ConfigureAwait(false);
            }

            SocketIoClient[] clients;
            lock (_clientsGate)
            {
                clients = _clients.Values.Distinct().ToArray();
            }

            foreach (var client in clients)
            {
                try
                {
                    await client.CloseAsync(ServerShutdownReason, CancellationToken.None).ConfigureAwait(false);
                }
                catch (Exception)
                {
                }
            }

            lock (_clientsGate)
            {
                _clients.Clear();
            }

            await _engineBackend.CloseAsync(CancellationToken.None).ConfigureAwait(false);
        }
        catch (Exception exception)
        {
            completion.TrySetException(exception);
            return;
        }
        finally
        {
            DetachEngineEvents();
            _closed = true;
            completion.TrySetResult();
        }
    }

    private static async Task CloseAdapterSafeAsync(IAdapter adapter)
    {
        try
        {
            var task = adapter.CloseAsync(CancellationToken.None);
            if (task is not null)
            {
                await task.ConfigureAwait(false);
            }
        }
        catch (Exception)
        {
        }
    }
}
