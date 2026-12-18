using System.Collections.ObjectModel;
using System.Globalization;
using System.Text;
using System.Text.Encodings.Web;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;

namespace Queeny.Registry.Protocol.EngineIo;

/// <summary>
/// Engine.IO protocol error codes matching Node Engine.IO 6.6.13 <c>Server.errors</c>.
/// </summary>
public enum EngineIoErrorCode
{
    /// <summary>Transport unknown (code 0).</summary>
    UnknownTransport = 0,

    /// <summary>Session ID unknown (code 1).</summary>
    UnknownSid = 1,

    /// <summary>Bad handshake method (code 2).</summary>
    BadHandshakeMethod = 2,

    /// <summary>Bad request (code 3).</summary>
    BadRequest = 3,

    /// <summary>Forbidden (code 4).</summary>
    Forbidden = 4,

    /// <summary>Unsupported protocol version (code 5).</summary>
    UnsupportedProtocolVersion = 5,
}

/// <summary>
/// Node-compatible Engine.IO error messages and HTTP status codes.
/// </summary>
public static class EngineIoErrors
{
    private static readonly string[] Messages =
    {
        "Transport unknown",
        "Session ID unknown",
        "Bad handshake method",
        "Bad request",
        "Forbidden",
        "Unsupported protocol version",
    };

    /// <summary>Returns the standard message for an Engine.IO error code.</summary>
    /// <param name="code">Engine.IO error code.</param>
    /// <returns>Node <c>Server.errorMessages[code]</c> value.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><paramref name="code"/> is not a defined error code.</exception>
    public static string GetMessage(EngineIoErrorCode code)
    {
        var index = (int)code;
        if (index < 0 || index >= Messages.Length)
        {
            throw new ArgumentOutOfRangeException(nameof(code), code, "Unknown Engine.IO error code.");
        }

        return Messages[index];
    }

    /// <summary>
    /// Returns the HTTP status code used by Node <c>abortRequest</c>: <c>403</c> for
    /// <see cref="EngineIoErrorCode.Forbidden"/>, <c>400</c> for every other code.
    /// </summary>
    /// <param name="code">Engine.IO error code.</param>
    /// <returns>HTTP status code.</returns>
    public static int GetHttpStatusCode(EngineIoErrorCode code) =>
        code == EngineIoErrorCode.Forbidden ? 403 : 400;
}

/// <summary>
/// A failed Engine.IO request/handshake validation with Node-compatible code, message and context.
/// </summary>
public sealed class EngineIoHandshakeError
{
    private static readonly IReadOnlyDictionary<string, object?> EmptyContext =
        new ReadOnlyDictionary<string, object?>(new Dictionary<string, object?>(StringComparer.Ordinal));

    private EngineIoHandshakeError(
        EngineIoErrorCode code,
        string message,
        IReadOnlyDictionary<string, object?> context)
    {
        Code = code;
        Message = message;
        Context = context;
    }

    /// <summary>Engine.IO error code (0-5).</summary>
    public EngineIoErrorCode Code { get; }

    /// <summary>Numeric Engine.IO error code.</summary>
    public int CodeValue => (int)Code;

    /// <summary>Standard Node <c>Server.errorMessages[code]</c> message.</summary>
    public string Message { get; }

    /// <summary>Node-compatible <c>connection_error</c> / <c>errorContext</c> dictionary.</summary>
    public IReadOnlyDictionary<string, object?> Context { get; }

    /// <summary>Value of <c>context.name</c> when present (for example <c>PROTOCOL_MISMATCH</c>).</summary>
    public string? ContextName =>
        Context.TryGetValue("name", out var value) && value is string name ? name : null;

    /// <summary>Value of <c>context.message</c> when present (used by <c>allowRequest</c> denials).</summary>
    public string? ContextMessage =>
        Context.TryGetValue("message", out var value) && value is string message ? message : null;

    /// <summary>
    /// Message written to the response body: <c>errorContext.message</c> when non-empty, otherwise
    /// <see cref="Message"/> (Node <c>abortRequest</c>).
    /// </summary>
    public string ResponseMessage =>
        !string.IsNullOrEmpty(ContextMessage) ? ContextMessage! : Message;

    /// <summary>HTTP status code for an HTTP/polling error response.</summary>
    public int HttpStatusCode => EngineIoErrors.GetHttpStatusCode(Code);

    /// <summary>Creates an error for <paramref name="code"/> with an optional Node error context.</summary>
    /// <param name="code">Engine.IO error code.</param>
    /// <param name="context">Optional error context dictionary.</param>
    /// <returns>The created error.</returns>
    public static EngineIoHandshakeError Create(
        EngineIoErrorCode code,
        IReadOnlyDictionary<string, object?>? context = null)
    {
        var message = EngineIoErrors.GetMessage(code);
        if (context is null || context.Count == 0)
        {
            return new EngineIoHandshakeError(code, message, EmptyContext);
        }

        var copy = new Dictionary<string, object?>(context.Count, StringComparer.Ordinal);
        foreach (var pair in context)
        {
            copy[pair.Key] = pair.Value;
        }

        return new EngineIoHandshakeError(
            code,
            message,
            new ReadOnlyDictionary<string, object?>(copy));
    }

    /// <summary>Creates a <see cref="EngineIoErrorCode.Forbidden"/> error compatible with <c>allowRequest</c>.</summary>
    /// <param name="message">Optional custom response message.</param>
    /// <returns>The created forbidden error.</returns>
    public static EngineIoHandshakeError Forbidden(string? message = null)
    {
        if (message is null)
        {
            return Create(EngineIoErrorCode.Forbidden);
        }

        return Create(
            EngineIoErrorCode.Forbidden,
            new Dictionary<string, object?>(StringComparer.Ordinal) { ["message"] = message });
    }
}

/// <summary>
/// Event arguments raised when an Engine.IO request or handshake fails validation.
/// </summary>
public sealed class EngineIoConnectionErrorEventArgs : EventArgs
{
    /// <summary>Creates event arguments for an invalid Engine.IO request.</summary>
    /// <param name="request">The rejected request.</param>
    /// <param name="error">Validation error.</param>
    /// <param name="isUpgrade">Whether the request was a WebSocket upgrade.</param>
    public EngineIoConnectionErrorEventArgs(
        EngineIoHttpRequest request,
        EngineIoHandshakeError error,
        bool isUpgrade)
    {
        Request = request ?? throw new ArgumentNullException(nameof(request));
        Error = error ?? throw new ArgumentNullException(nameof(error));
        IsUpgrade = isUpgrade;
    }

    /// <summary>The rejected request.</summary>
    public EngineIoHttpRequest Request { get; }

    /// <summary>Validation error.</summary>
    public EngineIoHandshakeError Error { get; }

    /// <summary>Whether the request was a WebSocket upgrade.</summary>
    public bool IsUpgrade { get; }

    /// <summary>Engine.IO error code.</summary>
    public EngineIoErrorCode Code => Error.Code;

    /// <summary>Numeric Engine.IO error code.</summary>
    public int CodeValue => Error.CodeValue;

    /// <summary>Standard Node error message (used by <c>connection_error</c>).</summary>
    public string Message => Error.Message;

    /// <summary>HTTP status code for the error response.</summary>
    public int HttpStatusCode => Error.HttpStatusCode;
}

/// <summary>
/// Builds Node-compatible Engine.IO error responses.
/// </summary>
public static class EngineIoErrorResponses
{
    private static readonly JsonWriterOptions WriterOptions = new()
    {
        Encoder = JavaScriptEncoder.UnsafeRelaxedJsonEscaping,
        Indented = false,
    };

    /// <summary>
    /// Builds the HTTP polling error response matching Node <c>abortRequest</c>:
    /// JSON <c>{"code":N,"message":"..."}</c>, <c>Content-Type: application/json</c>,
    /// status <c>403</c> for <see cref="EngineIoErrorCode.Forbidden"/> and <c>400</c> otherwise.
    /// </summary>
    /// <param name="error">Validation error.</param>
    /// <returns>HTTP response.</returns>
    public static EngineIoHttpResponse CreateHttpResponse(EngineIoHandshakeError error)
    {
        ArgumentNullException.ThrowIfNull(error);

        var response = new EngineIoHttpResponse
        {
            StatusCode = error.HttpStatusCode,
            ContentType = "application/json",
            Body = SerializeHttpErrorBody(error),
        };
        response.Headers["Content-Type"] = "application/json";
        return response;
    }

    /// <summary>
    /// Builds the raw WebSocket upgrade rejection response matching Node <c>abortUpgrade</c>:
    /// status <c>400</c>, <c>Content-Type: text/html</c>, <c>Connection: close</c>,
    /// <c>Content-Length</c> equal to the UTF-8 message byte count, body is the message text.
    /// </summary>
    /// <param name="error">Validation error.</param>
    /// <returns>HTTP response.</returns>
    public static EngineIoHttpResponse CreateUpgradeRejectionResponse(EngineIoHandshakeError error)
    {
        ArgumentNullException.ThrowIfNull(error);

        var message = error.ResponseMessage;
        var body = Encoding.UTF8.GetBytes(message);
        var response = new EngineIoHttpResponse
        {
            StatusCode = 400,
            ContentType = "text/html",
            Body = body,
        };
        response.Headers["Connection"] = "close";
        response.Headers["Content-Type"] = "text/html";
        response.Headers["Content-Length"] = body.Length.ToString(CultureInfo.InvariantCulture);
        return response;
    }

    /// <summary>Builds the appropriate error response for an HTTP request or WebSocket upgrade.</summary>
    /// <param name="error">Validation error.</param>
    /// <param name="isUpgrade">Whether the request was a WebSocket upgrade.</param>
    /// <returns>HTTP response.</returns>
    public static EngineIoHttpResponse CreateResponse(EngineIoHandshakeError error, bool isUpgrade) =>
        isUpgrade ? CreateUpgradeRejectionResponse(error) : CreateHttpResponse(error);

    private static byte[] SerializeHttpErrorBody(EngineIoHandshakeError error)
    {
        using var stream = new MemoryStream();
        using (var writer = new Utf8JsonWriter(stream, WriterOptions))
        {
            writer.WriteStartObject();
            writer.WriteNumber("code", error.CodeValue);
            writer.WriteString("message", error.ResponseMessage);
            writer.WriteEndObject();
        }

        return stream.ToArray();
    }
}
