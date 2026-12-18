using System.Collections.Frozen;
using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;

namespace Queeny.Registry.Protocol.SocketIo;

/// <summary>
/// Remote socket wrapper returned by <c>FetchSocketsAsync</c> for sockets hosted by another server
/// in the cluster. Mirrors Node Socket.IO's <c>RemoteSocket</c> data surface and disconnects through
/// the owning adapter.
/// </summary>
public sealed class RemoteSocket : ISocketIoRemoteSocket
{
    private readonly IAdapter _adapter;
    private readonly string _id;
    private readonly SocketIoHandshake _handshake;
    private readonly IReadOnlySet<string> _rooms;
    private readonly JsonObject _data;

    internal RemoteSocket(IAdapter adapter, SocketIoAdapterSocket details)
    {
        _adapter = adapter ?? throw new ArgumentNullException(nameof(adapter));
        ArgumentNullException.ThrowIfNull(details);
        _id = details.Id ?? string.Empty;
        _handshake = details.Handshake ?? new SocketIoHandshake();
        _rooms = details.Rooms is null
            ? Array.Empty<string>().ToFrozenSet(StringComparer.Ordinal)
            : details.Rooms.ToFrozenSet(StringComparer.Ordinal);
        _data = details.Data ?? new JsonObject();
        IsLocal = details.IsLocal;
    }

    /// <inheritdoc />
    public string Id => _id;

    /// <inheritdoc />
    public SocketIoHandshake Handshake => _handshake;

    /// <inheritdoc />
    public IReadOnlySet<string> Rooms => _rooms;

    /// <inheritdoc />
    public JsonObject Data => _data;

    /// <inheritdoc />
    public bool IsLocal { get; }

    /// <inheritdoc />
    public Task DisconnectAsync(bool close = false, CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        var options = new BroadcastOptions(new[] { _id });
        return _adapter.DisconnectSockets(options, close, cancellationToken);
    }
}
