namespace Queeny.Registry.Protocol.Redis;

/// <summary>
/// Raised when a classic Redis adapter operation fails because the Redis pub/sub connection is
/// unavailable, closed, or a subscription/publish/NUMSUB command fails.
/// </summary>
public sealed class RedisClassicConnectionException : Exception
{
    /// <summary>Creates an exception with a descriptive message.</summary>
    /// <param name="message">Error message.</param>
    public RedisClassicConnectionException(string message)
        : base(message)
    {
    }

    /// <summary>Creates an exception with a descriptive message and inner cause.</summary>
    /// <param name="message">Error message.</param>
    /// <param name="innerException">Underlying Redis or transport exception.</param>
    public RedisClassicConnectionException(string message, Exception? innerException)
        : base(message, innerException)
    {
    }
}
