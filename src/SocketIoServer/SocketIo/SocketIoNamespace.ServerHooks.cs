using Queeny.Registry.Protocol.Adapters;

namespace Queeny.Registry.Protocol.SocketIo;

public partial class SocketIoNamespace
{
    internal IAdapter ReplaceAdapter(IAdapter adapter)
    {
        ArgumentNullException.ThrowIfNull(adapter);
        var previous = Interlocked.Exchange(ref _adapter, adapter);
        Task initTask;
        try
        {
            initTask = adapter.InitAsync() ?? Task.CompletedTask;
        }
        catch (Exception exception)
        {
            ObserveAdapterInit(Task.FromException(exception));
            return previous;
        }

        ObserveAdapterInit(initTask);
        return previous;
    }

    internal async Task ShutdownForServerCloseAsync(string reason, CancellationToken cancellationToken)
    {
        FailPendingServerSideEmits(reason);

        List<SocketIoSocket> connected;
        List<(SocketIoSocket Socket, SocketIoClient? Client, Action<string, string?>? Handler)> preConnect;
        lock (_gate)
        {
            connected = _sockets.Values.Distinct().ToList();
            preConnect = new List<(SocketIoSocket, SocketIoClient?, Action<string, string?>?)>(_preConnectSockets.Count);
            foreach (var pair in _preConnectSockets)
            {
                if (_preConnectCloseHandlers.TryGetValue(pair.Key, out var registration))
                {
                    preConnect.Add((pair.Value, registration.Client, registration.Handler));
                }
                else
                {
                    preConnect.Add((pair.Value, null, null));
                }
            }
        }

        foreach (var socket in connected)
        {
            try
            {
                await socket.ServerShutdownAsync(reason, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                throw;
            }
            catch (Exception)
            {
            }
        }

        foreach (var entry in preConnect)
        {
            if (entry.Client is not null && entry.Handler is not null)
            {
                entry.Client.Closed -= entry.Handler;
            }

            try
            {
                await entry.Socket.AbandonAsync(CancellationToken.None).ConfigureAwait(false);
            }
            catch (Exception)
            {
            }
        }

        lock (_gate)
        {
            foreach (var registration in _preConnectCloseHandlers.Values)
            {
                registration.Client.Closed -= registration.Handler;
            }

            _preConnectSockets.Clear();
            _preConnectCloseHandlers.Clear();
        }
    }
}
