using System.Collections.Concurrent;

namespace Queeny.Registry.Protocol.SocketIo;

public class AckRegistry
{
    private readonly ConcurrentDictionary<int, AckEntry> _entries = new();

    public int Count => _entries.Count;

    public void Register(int ackId, Func<object[], Task> callback)
    {
        _entries[ackId] = new AckEntry(callback, null, CancellationToken.None);
    }

    public void Register(int ackId, Func<object[], Task> callback, int timeoutMs, Action<int> onTimeout)
    {
        var cts = new CancellationTokenSource(timeoutMs);
        var entry = new AckEntry(callback, cts, cts.Token);

        _entries[ackId] = entry;

        cts.Token.Register(() =>
        {
            if (_entries.TryRemove(ackId, out _))
            {
                onTimeout(ackId);
            }
        });
    }

    public async Task InvokeAsync(int ackId, object[] args)
    {
        if (_entries.TryRemove(ackId, out var entry))
        {
            entry.CancelTimeout();
            await entry.Callback(args);
        }
    }

    public bool TryRemove(int ackId)
    {
        if (_entries.TryRemove(ackId, out var entry))
        {
            entry.CancelTimeout();
            return true;
        }
        return false;
    }

    public void Remove(int ackId)
    {
        if (_entries.TryRemove(ackId, out var entry))
        {
            entry.CancelTimeout();
        }
    }

    private sealed class AckEntry
    {
        public Func<object[], Task> Callback { get; }
        private CancellationTokenSource? Cts { get; }

        public AckEntry(
            Func<object[], Task> callback,
            CancellationTokenSource? cts,
            CancellationToken _)
        {
            Callback = callback;
            Cts = cts;
        }

        public void CancelTimeout()
        {
            try { Cts?.Cancel(); }
            catch (ObjectDisposedException) { }
            try { Cts?.Dispose(); }
            catch { }
        }
    }
}
