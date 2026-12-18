using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography.X509Certificates;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Options for a standalone <see cref="SocketIoStandaloneHost"/> listener.
/// </summary>
public sealed class SocketIoStandaloneHostOptions
{
    private bool _useTls;

    /// <summary>
    /// Host name or IP address literal to bind. Defaults to <c>127.0.0.1</c>.
    /// Ignored when <see cref="Address"/> is set.
    /// </summary>
    public string Host { get; init; } = "127.0.0.1";

    /// <summary>
    /// Optional bind address. When set, overrides <see cref="Host"/>.
    /// </summary>
    public IPAddress? Address { get; init; }

    /// <summary>
    /// TCP port to bind. <c>0</c> selects an ephemeral port; use
    /// <see cref="SocketIoStandaloneHost.BoundAddress"/> or
    /// <see cref="SocketIoStandaloneHost.BoundPort"/> to discover the bound port.
    /// Defaults to <c>0</c>.
    /// </summary>
    public int Port { get; init; }

    /// <summary>
    /// Optional Socket.IO path override for this listener. When <see langword="null"/>, the
    /// server's normalized path is used. Uses the same trailing-slash normalization as
    /// <see cref="Queeny.Registry.Protocol.Options.SocketIoServerOptions.NormalizedPath"/>.
    /// </summary>
    public string? Path { get; init; }

    /// <summary>
    /// Whether to serve HTTPS/TLS. TLS is also enabled when a certificate source is configured.
    /// </summary>
    public bool UseTls
    {
        get => _useTls;
        init => _useTls = value;
    }

    /// <summary>
    /// Alias of <see cref="UseTls"/> matching the router listener configuration's <c>ssl</c> flag.
    /// </summary>
    public bool Ssl
    {
        get => _useTls;
        init => _useTls = value;
    }

    /// <summary>
    /// Optional caller-owned TLS certificate. When supplied it is used for each start without
    /// being disposed by the host.
    /// </summary>
    public X509Certificate2? Certificate { get; init; }

    /// <summary>
    /// Path to a PEM certificate (with <see cref="CertificateKeyFile"/>) or a PKCS#12
    /// (<c>.pfx</c>/<c>.p12</c>) certificate bundle. Reloaded on every start/rebind.
    /// </summary>
    public string? CertificateFile { get; init; }

    /// <summary>
    /// Path to the PEM private key paired with <see cref="CertificateFile"/>.
    /// </summary>
    public string? CertificateKeyFile { get; init; }

    /// <summary>
    /// Optional password for a PKCS#12 certificate file.
    /// </summary>
    public string? CertificatePassword { get; init; }

    /// <summary>
    /// Path to a PKCS#12 (<c>.pfx</c>/<c>.p12</c>) certificate bundle. Cannot be combined with
    /// <see cref="CertificateFile"/>.
    /// </summary>
    public string? PfxFile { get; init; }

    /// <summary>
    /// Validates option values for syntax/range errors without touching the network or filesystem.
    /// </summary>
    /// <returns>This options instance.</returns>
    /// <exception cref="ArgumentOutOfRangeException"><see cref="Port"/> is outside <c>0..65535</c>.</exception>
    /// <exception cref="ArgumentException">The bind host or path is invalid.</exception>
    public SocketIoStandaloneHostOptions Validate()
    {
        if (Port is < 0 or > 65_535)
        {
            throw new ArgumentOutOfRangeException(nameof(Port), Port, "Port must be between 0 and 65535.");
        }

        if (Address is not null)
        {
            if (Address.AddressFamily is not (AddressFamily.InterNetwork or AddressFamily.InterNetworkV6))
            {
                throw new ArgumentException("Address must be an IPv4 or IPv6 address.", nameof(Address));
            }
        }
        else if (string.IsNullOrWhiteSpace(Host) || Host.Any(char.IsWhiteSpace))
        {
            throw new ArgumentException("Host must be a non-empty IP address or host name without whitespace.", nameof(Host));
        }

        if (Path is not null
            && (string.IsNullOrWhiteSpace(Path)
                || !Path.StartsWith('/')
                || Path.Contains('?')
                || Path.Contains('#')
                || Path.Any(char.IsWhiteSpace)
                || Path.Any(char.IsControl)))
        {
            throw new ArgumentException(
                "Path must start with '/' and must not contain whitespace, query strings or fragments.",
                nameof(Path));
        }

        if (!string.IsNullOrWhiteSpace(CertificateFile) && !string.IsNullOrWhiteSpace(PfxFile))
        {
            throw new ArgumentException("Specify either CertificateFile or PfxFile, not both.");
        }

        if (!string.IsNullOrWhiteSpace(CertificateKeyFile)
            && string.IsNullOrWhiteSpace(CertificateFile))
        {
            throw new ArgumentException("CertificateKeyFile requires CertificateFile.", nameof(CertificateKeyFile));
        }

        if (!string.IsNullOrWhiteSpace(PfxFile) && !string.IsNullOrWhiteSpace(CertificateKeyFile))
        {
            throw new ArgumentException("CertificateKeyFile cannot be used with PfxFile.", nameof(CertificateKeyFile));
        }

        return this;
    }

    internal bool RequiresTls => _useTls
        || Certificate is not null
        || !string.IsNullOrWhiteSpace(CertificateFile)
        || !string.IsNullOrWhiteSpace(PfxFile);
}
