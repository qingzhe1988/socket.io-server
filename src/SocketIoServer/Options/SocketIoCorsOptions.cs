namespace Queeny.Registry.Protocol.Options;

/// <summary>
/// CORS configuration for the Socket.IO / Engine.IO handshake and polling endpoints.
/// A <c>null</c> <see cref="SocketIoServerOptions.Cors"/> value disables CORS; setting
/// <see cref="Origin"/> to <see langword="false"/> also disables CORS headers.
/// </summary>
public sealed class SocketIoCorsOptions
{
    private static readonly IReadOnlyList<string> DefaultMethodsList =
        Array.AsReadOnly(new[] { "GET", "HEAD", "PUT", "PATCH", "POST", "DELETE" });

    private object? _origin = "*";
    private IReadOnlyList<string> _methods = DefaultMethodsList;
    private IReadOnlyList<string>? _allowedHeaders;

    /// <summary>
    /// Allowed origin configuration. Valid values are <see langword="false"/> (disabled),
    /// a non-empty origin string (including <c>"*"</c>), or a non-empty <see cref="string"/> array.
    /// </summary>
    public object? Origin
    {
        get => _origin;
        init => _origin = ValidateOrigin(value);
    }

    /// <summary>
    /// Allowed HTTP methods for CORS preflight responses.
    /// Defaults to <c>GET, HEAD, PUT, PATCH, POST, DELETE</c>, matching Node <c>cors</c> defaults.
    /// </summary>
    public IReadOnlyList<string> Methods
    {
        get => _methods;
        init => _methods = ValidateHeaderOrMethodList(value, nameof(Methods));
    }

    /// <summary>
    /// Explicit allowed request headers for CORS preflight responses.
    /// When <see langword="null"/>, the host reflects the requested headers as Node <c>cors</c> does.
    /// </summary>
    public IReadOnlyList<string>? AllowedHeaders
    {
        get => _allowedHeaders;
        init => _allowedHeaders = value is null
            ? null
            : ValidateHeaderOrMethodList(value, nameof(AllowedHeaders));
    }

    /// <summary>Whether <c>Access-Control-Allow-Credentials: true</c> is emitted.</summary>
    public bool Credentials { get; init; }

    /// <summary>Whether this CORS configuration is enabled (i.e. <see cref="Origin"/> is not <see langword="false"/>).</summary>
    public bool IsEnabled => !(Origin is false);

    /// <summary>Revalidates this CORS configuration and returns it.</summary>
    /// <returns>This instance.</returns>
    /// <exception cref="ArgumentException">A configured value is invalid.</exception>
    public SocketIoCorsOptions Validate()
    {
        _ = ValidateOrigin(_origin);
        _ = ValidateHeaderOrMethodList(_methods, nameof(Methods));
        if (_allowedHeaders is not null)
        {
            _ = ValidateHeaderOrMethodList(_allowedHeaders, nameof(AllowedHeaders));
        }

        return this;
    }

    private static object? ValidateOrigin(object? origin)
    {
        switch (origin)
        {
            case bool enabled:
                if (enabled)
                {
                    throw new ArgumentException(
                        "Origin=true is not supported; use \"*\", a non-empty origin string/array, or false.",
                        nameof(Origin));
                }

                return false;
            case string value:
                if (string.IsNullOrWhiteSpace(value) || value.Any(char.IsControl))
                {
                    throw new ArgumentException(
                        "Origin must be false, a non-empty origin string, or a non-empty string array.",
                        nameof(Origin));
                }

                return value;
            case string[] values:
                if (values.Length == 0)
                {
                    throw new ArgumentException(
                        "Origin array must contain at least one non-empty origin.",
                        nameof(Origin));
                }

                for (var i = 0; i < values.Length; i++)
                {
                    if (values[i] is null || string.IsNullOrWhiteSpace(values[i]) || values[i].Any(char.IsControl))
                    {
                        throw new ArgumentException(
                            "Origin array entries must be non-empty strings.",
                            nameof(Origin));
                    }
                }

                return values.ToArray();
            default:
                throw new ArgumentException(
                    "Origin must be false, a non-empty origin string, or a non-empty string array.",
                    nameof(Origin));
        }
    }

    private static IReadOnlyList<string> ValidateHeaderOrMethodList(IReadOnlyList<string>? values, string paramName)
    {
        if (values is null)
        {
            throw new ArgumentException($"{paramName} must contain at least one non-empty value.", paramName);
        }

        if (values.Count == 0)
        {
            throw new ArgumentException($"{paramName} must contain at least one non-empty value.", paramName);
        }

        var copy = new string[values.Count];
        for (var i = 0; i < values.Count; i++)
        {
            var value = values[i];
            if (string.IsNullOrWhiteSpace(value) || value.Any(char.IsControl))
            {
                throw new ArgumentException($"{paramName} entries must be non-empty strings.", paramName);
            }

            copy[i] = value;
        }

        return Array.AsReadOnly(copy);
    }
}
