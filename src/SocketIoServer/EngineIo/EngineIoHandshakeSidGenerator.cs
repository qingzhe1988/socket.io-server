using System.Buffers.Binary;
using System.Security.Cryptography;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Generates Engine.IO session identifiers matching Node Engine.IO 6.6.13 / <c>base64id</c>:
/// 15 bytes (11 random bytes + 4-byte big-endian sequence number) base64-encoded into 20 URL-safe
/// characters (<c>+</c> replaced by <c>-</c>, <c>/</c> replaced by <c>_</c>, no padding).
/// </summary>
public static class EngineIoSidGenerator
{
    /// <summary>Number of raw bytes encoded into a session ID.</summary>
    public const int ByteCount = 15;

    /// <summary>Length of an encoded Engine.IO session ID.</summary>
    public const int EncodedLength = 20;

    private const int MaxUniqueAttempts = 100;
    private static int _sequenceNumber;

    /// <summary>Generates a new Engine.IO session identifier.</summary>
    /// <returns>20-character URL-safe base64 session identifier.</returns>
    public static string GenerateId()
    {
        Span<byte> buffer = stackalloc byte[ByteCount];
        RandomNumberGenerator.Fill(buffer[..12]);
        var sequence = Interlocked.Increment(ref _sequenceNumber);
        BinaryPrimitives.WriteInt32BigEndian(buffer.Slice(11, 4), sequence);
        return Convert.ToBase64String(buffer)
            .Replace('+', '-')
            .Replace('/', '_');
    }

    /// <summary>
    /// Generates a new Engine.IO session identifier that is not reported as already in use,
    /// retrying up to 100 times to remain collision-safe against an existing session registry.
    /// </summary>
    /// <param name="isInUse">Predicate returning <see langword="true"/> when a candidate ID already exists.</param>
    /// <returns>A unique session identifier.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="isInUse"/> is <see langword="null"/>.</exception>
    /// <exception cref="InvalidOperationException">No unique ID could be generated within 100 attempts.</exception>
    public static string GenerateUniqueId(Func<string, bool> isInUse)
    {
        ArgumentNullException.ThrowIfNull(isInUse);

        for (var attempt = 0; attempt < MaxUniqueAttempts; attempt++)
        {
            var id = GenerateId();
            if (!isInUse(id))
            {
                return id;
            }
        }

        throw new InvalidOperationException(
            $"Unable to generate a unique Engine.IO session ID after {MaxUniqueAttempts} attempts.");
    }
}
