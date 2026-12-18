namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Raised by a host HTTP request body stream when the host rejects the body because it exceeds
/// the per-request request-body size limit (HTTP 413). The host adapter translates its own
/// framework-specific limit exception into this core-owned signal so the polling transport can
/// return the Node-compatible empty <c>413</c> response instead of a generic <c>400</c>.
/// </summary>
public sealed class EngineIoRequestBodyTooLargeException : Exception
{
    /// <summary>Creates the exception without an inner host exception.</summary>
    public EngineIoRequestBodyTooLargeException()
        : base("Request body exceeds the configured body size limit.")
    {
    }

    /// <summary>Creates the exception wrapping the host framework's body-limit exception.</summary>
    /// <param name="innerException">Host exception that reported the body-limit violation.</param>
    public EngineIoRequestBodyTooLargeException(Exception innerException)
        : base("Request body exceeds the configured body size limit.", innerException)
    {
    }
}
