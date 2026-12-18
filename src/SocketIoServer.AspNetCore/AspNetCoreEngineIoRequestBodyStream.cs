using Microsoft.AspNetCore.Http;
using Queeny.Registry.Protocol.EngineIo;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Wraps the ASP.NET Core request body stream and translates host body-limit failures (HTTP 413)
/// into <see cref="EngineIoRequestBodyTooLargeException"/> so Engine.IO core stays host-agnostic.
/// </summary>
internal sealed class AspNetCoreEngineIoRequestBodyStream : Stream
{
    private readonly Stream _inner;

    public AspNetCoreEngineIoRequestBodyStream(Stream inner)
    {
        _inner = inner ?? throw new ArgumentNullException(nameof(inner));
    }

    public override bool CanRead => _inner.CanRead;

    public override bool CanSeek => _inner.CanSeek;

    public override bool CanWrite => _inner.CanWrite;

    public override long Length => _inner.Length;

    public override long Position
    {
        get => _inner.Position;
        set => _inner.Position = value;
    }

    public override void Flush() => _inner.Flush();

    public override int Read(byte[] buffer, int offset, int count)
    {
        try
        {
            return _inner.Read(buffer, offset, count);
        }
        catch (Exception exception) when (IsRequestBodyTooLarge(exception))
        {
            throw new EngineIoRequestBodyTooLargeException(exception);
        }
    }

    public override async Task<int> ReadAsync(
        byte[] buffer,
        int offset,
        int count,
        CancellationToken cancellationToken)
    {
        try
        {
            return await _inner.ReadAsync(buffer, offset, count, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (IsRequestBodyTooLarge(exception))
        {
            throw new EngineIoRequestBodyTooLargeException(exception);
        }
    }

    public override async ValueTask<int> ReadAsync(
        Memory<byte> buffer,
        CancellationToken cancellationToken = default)
    {
        try
        {
            return await _inner.ReadAsync(buffer, cancellationToken).ConfigureAwait(false);
        }
        catch (Exception exception) when (IsRequestBodyTooLarge(exception))
        {
            throw new EngineIoRequestBodyTooLargeException(exception);
        }
    }

    public override long Seek(long offset, SeekOrigin origin) => _inner.Seek(offset, origin);

    public override void SetLength(long value) => _inner.SetLength(value);

    public override void Write(byte[] buffer, int offset, int count) => _inner.Write(buffer, offset, count);

    private static bool IsRequestBodyTooLarge(Exception exception)
    {
        for (Exception? current = exception; current is not null; current = current.InnerException)
        {
            if (current is BadHttpRequestException
                {
                    StatusCode: StatusCodes.Status413PayloadTooLarge,
                })
            {
                return true;
            }
        }

        return false;
    }
}
