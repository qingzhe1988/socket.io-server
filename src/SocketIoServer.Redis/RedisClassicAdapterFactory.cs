using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.SocketIo;
using StackExchange.Redis;

namespace Queeny.Registry.Protocol.Redis;

/// <summary>
/// Creates per-namespace factories for the classic <c>@socket.io/redis-adapter</c> compatible
/// adapter. The default parser is notepack/msgpack only; JSON payloads on request/response
/// channels are detected by their first byte (<c>0x7b</c>) like Node.
/// </summary>
public static class RedisClassicAdapterFactory
{
    /// <summary>
    /// Creates an adapter factory bound to the supplied StackExchange.Redis pub/sub clients.
    /// </summary>
    /// <param name="pubClient">Multiplexer used for PUBLISH and PUBSUB NUMSUB.</param>
    /// <param name="subClient">Multiplexer used for SUBSCRIBE/PSUBSCRIBE.</param>
    /// <param name="options">Optional adapter options; defaults match Node.</param>
    /// <returns>A factory that creates one Redis classic adapter per Socket.IO namespace.</returns>
    public static Func<SocketIoNamespace, IAdapter> Create(
        IConnectionMultiplexer pubClient,
        IConnectionMultiplexer subClient,
        RedisClassicAdapterOptions? options = null)
    {
        ArgumentNullException.ThrowIfNull(pubClient);
        ArgumentNullException.ThrowIfNull(subClient);
        var resolvedOptions = (options ?? new RedisClassicAdapterOptions()).Validate();

        return nsp =>
        {
            ArgumentNullException.ThrowIfNull(nsp);
            if (nsp is not IAdapterNamespace adapterNamespace)
            {
                throw new InvalidOperationException(
                    "SocketIoNamespace must implement IAdapterNamespace to create a Redis classic adapter.");
            }

            var pubSub = new StackExchangeRedisClassicPubSub(pubClient, subClient);
            try
            {
                return new RedisClassicAdapter(adapterNamespace, pubSub, resolvedOptions);
            }
            catch
            {
                pubSub.Dispose();
                throw;
            }
        };
    }
}
