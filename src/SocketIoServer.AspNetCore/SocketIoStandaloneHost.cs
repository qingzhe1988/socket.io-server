using System.Net;
using System.Net.Sockets;
using System.Security.Cryptography;
using System.Security.Cryptography.X509Certificates;
using System.Text;
using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.AspNetCore.Hosting.Server;
using Microsoft.AspNetCore.Hosting.Server.Features;
using Microsoft.AspNetCore.Http;
using Microsoft.AspNetCore.Server.Kestrel.Https;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.AspNetCore;

/// <summary>
/// Standalone HTTP/HTTPS listener hosting a <see cref="SocketIoServer"/> on its own Kestrel
/// app, with TLS, port-0 ephemeral binding, pause/restart/rebind and explicit shutdown lifecycle.
/// </summary>
/// <remarks>
/// <para>
/// Each start creates an isolated Kestrel host that only listens on the configured address/port and
/// only serves the Socket.IO path (unmatched requests return 404). Stopping or rebinding the host
/// stops and disposes only its own listener and closes its active Engine.IO connections; it never
/// touches other listeners or the host application pipeline.
/// </para>
/// <para>
/// Calling <see cref="SocketIoServer.CloseAsync"/> closes Socket.IO sessions/engine only and leaves
/// this listener running (matching attached host semantics); call <see cref="StopAsync"/> to stop
/// the listener itself.
/// </para>
/// </remarks>
public sealed class SocketIoStandaloneHost : IAsyncDisposable
{
    private static readonly TimeSpan ListenerShutdownTimeout = TimeSpan.FromSeconds(5);

    private readonly SocketIoServer _server;
    private readonly SemaphoreSlim _operationGate = new(1, 1);
    private SocketIoStandaloneHostOptions _options;
    private string _effectivePath;
    private WebApplication? _app;
    private X509Certificate2? _ownedCertificate;
    private SocketIoStandaloneHostState _state = SocketIoStandaloneHostState.Stopped;
    private bool _disposed;

    private SocketIoStandaloneHost(SocketIoServer server, SocketIoStandaloneHostOptions options)
    {
        _server = server ?? throw new ArgumentNullException(nameof(server));
        _options = options ?? throw new ArgumentNullException(nameof(options));
        _effectivePath = SocketIoApplicationBuilderExtensions.ResolveEffectivePath(server, options.Path);
    }

    /// <summary>The Socket.IO server hosted by this listener.</summary>
    public SocketIoServer Server => _server;

    /// <summary>The current options used by start/restart/rebind operations.</summary>
    public SocketIoStandaloneHostOptions Options => _options;

    /// <summary>The effective normalized Socket.IO path served by this listener.</summary>
    public string Path => _effectivePath;

    /// <summary>
    /// Bound base address (for example <c>http://127.0.0.1:54321</c>) while running; <see langword="null"/>
    /// when stopped, paused or faulted.
    /// </summary>
    public string? BoundAddress { get; private set; }

    /// <summary>Parsed <see cref="BoundAddress"/> while running; <see langword="null"/> otherwise.</summary>
    public Uri? BaseAddress { get; private set; }

    /// <summary>Actual bound TCP port while running (resolves port 0); <c>0</c> otherwise.</summary>
    public int BoundPort { get; private set; }

    /// <summary>Bound endpoint while running; <see langword="null"/> otherwise.</summary>
    public IPEndPoint? BoundEndPoint { get; private set; }

    /// <summary>Current observable lifecycle state.</summary>
    public SocketIoStandaloneHostState State => _state;

    /// <summary>Whether the listener is currently running.</summary>
    public bool IsRunning => _state == SocketIoStandaloneHostState.Running;

    /// <summary>Alias of <see cref="IsRunning"/> indicating the listener is accepting connections.</summary>
    public bool IsListening => IsRunning;

    /// <summary>Whether the listener was paused via <see cref="PauseAsync"/>.</summary>
    public bool IsPaused => _state == SocketIoStandaloneHostState.Paused;

    /// <summary>Last start/rebind/restart error message, or <see langword="null"/> after a successful start.</summary>
    public string? LastError { get; private set; }

    /// <summary>Number of currently connected Engine.IO clients for the hosted server.</summary>
    public int ClientsCount => _server.Engine.ClientsCount;

    /// <summary>The hosted Engine.IO server for direct observability/configuration inspection.</summary>
    public EngineIoServer Engine => _server.Engine;

    /// <summary>Raised when a new Engine.IO session is opened.</summary>
    public event Action<EngineIoConnection> ConnectionOpened
    {
        add => _server.Engine.ConnectionOpened += value;
        remove => _server.Engine.ConnectionOpened -= value;
    }

    /// <summary>Raised when an Engine.IO session closes with a Node-compatible reason.</summary>
    public event Action<EngineIoConnection, string, string?> ConnectionClosed
    {
        add => _server.Engine.ConnectionClosed += value;
        remove => _server.Engine.ConnectionClosed -= value;
    }

    /// <summary>Raised when an Engine.IO request or handshake fails validation (connection_error hook).</summary>
    public event Action<EngineIoConnectionErrorEventArgs> ConnectionError
    {
        add => _server.Engine.ConnectionError += value;
        remove => _server.Engine.ConnectionError -= value;
    }

    /// <summary>
    /// Starts a standalone listener on the configured host/port/path over HTTP or HTTPS.
    /// </summary>
    /// <param name="server">Socket.IO server to mount.</param>
    /// <param name="options">Listener and TLS options.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    /// <returns>The running host instance.</returns>
    /// <exception cref="ArgumentNullException"><paramref name="server"/> or <paramref name="options"/> is <see langword="null"/>.</exception>
    public static async Task<SocketIoStandaloneHost> StartAsync(
        SocketIoServer server,
        SocketIoStandaloneHostOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(server);
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        var host = new SocketIoStandaloneHost(server, options);
        try
        {
            await host._operationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
            try
            {
                await host.StartListenerCoreAsync(options, cancellationToken).ConfigureAwait(false);
            }
            finally
            {
                host._operationGate.Release();
            }

            return host;
        }
        catch
        {
            await host.DisposeAfterFailedStartAsync().ConfigureAwait(false);
            throw;
        }
    }

    /// <summary>
    /// Starts the listener using the saved options when currently stopped or faulted.
    /// No-op when already running.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task StartAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await _operationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            if (_app is not null && _state == SocketIoStandaloneHostState.Running)
            {
                return;
            }

            try
            {
                await StartListenerCoreAsync(_options, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _state = SocketIoStandaloneHostState.Stopped;
                throw;
            }
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <summary>
    /// Stops the current listener and active connections, then starts a new listener with the
    /// supplied options (host/port/path/TLS are reloaded from scratch). If the new listener fails
    /// to bind, the host is left faulted/not listening and the error is surfaced.
    /// </summary>
    /// <param name="options">New listener options.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task RebindAsync(
        SocketIoStandaloneHostOptions options,
        CancellationToken cancellationToken = default)
    {
        ArgumentNullException.ThrowIfNull(options);
        cancellationToken.ThrowIfCancellationRequested();

        await _operationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            _options = options;
            try
            {
                await StopListenerCoreAsync(cancellationToken).ConfigureAwait(false);
                await StartListenerCoreAsync(options, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _state = SocketIoStandaloneHostState.Stopped;
                throw;
            }
            catch (Exception exception)
            {
                LastError = exception.Message;
                _state = SocketIoStandaloneHostState.Faulted;
                throw;
            }
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <summary>
    /// Stops accepting connections and closes active connections while remembering the saved
    /// options so <see cref="RestartAsync(CancellationToken)"/> can resume listening.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task PauseAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await _operationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            await StopListenerCoreAsync(cancellationToken).ConfigureAwait(false);
            LastError = null;
            _state = SocketIoStandaloneHostState.Paused;
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <summary>
    /// Stops any current listener and starts a fresh listener from the saved options.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task RestartAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await _operationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            ThrowIfDisposed();
            try
            {
                await StopListenerCoreAsync(cancellationToken).ConfigureAwait(false);
                await StartListenerCoreAsync(_options, cancellationToken).ConfigureAwait(false);
            }
            catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
            {
                _state = SocketIoStandaloneHostState.Stopped;
                throw;
            }
            catch (Exception exception)
            {
                LastError = exception.Message;
                _state = SocketIoStandaloneHostState.Faulted;
                throw;
            }
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <summary>
    /// Stops any current listener and starts a fresh listener from the supplied options.
    /// </summary>
    /// <param name="options">Options for the restarted listener.</param>
    /// <param name="cancellationToken">Cancellation token.</param>
    public Task RestartAsync(SocketIoStandaloneHostOptions options, CancellationToken cancellationToken = default) =>
        RebindAsync(options, cancellationToken);

    /// <summary>
    /// Stops the listener and closes its active connections. Releases the bound port and is
    /// idempotent; it does not close the hosted <see cref="SocketIoServer"/>.
    /// </summary>
    /// <param name="cancellationToken">Cancellation token.</param>
    public async Task StopAsync(CancellationToken cancellationToken = default)
    {
        cancellationToken.ThrowIfCancellationRequested();
        await _operationGate.WaitAsync(cancellationToken).ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }

            await StopListenerCoreAsync(cancellationToken).ConfigureAwait(false);
            LastError = null;
            _state = SocketIoStandaloneHostState.Stopped;
        }
        finally
        {
            _operationGate.Release();
        }
    }

    /// <summary>Stops the listener (best-effort) and releases owned TLS resources.</summary>
    public async ValueTask DisposeAsync()
    {
        await _operationGate.WaitAsync().ConfigureAwait(false);
        try
        {
            if (_disposed)
            {
                return;
            }

            await StopListenerCoreAsync(CancellationToken.None).ConfigureAwait(false);
            LastError = null;
            _state = SocketIoStandaloneHostState.Stopped;
            _disposed = true;
        }
        finally
        {
            _operationGate.Release();
        }
    }

    private async Task DisposeAfterFailedStartAsync()
    {
        try
        {
            await DisposeAsync().ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private async Task StartListenerCoreAsync(
        SocketIoStandaloneHostOptions options,
        CancellationToken cancellationToken)
    {
        _state = SocketIoStandaloneHostState.Starting;
        X509Certificate2? certificate = null;
        var ownsCertificate = false;
        WebApplication? app = null;
        try
        {
            options.Validate();
            cancellationToken.ThrowIfCancellationRequested();

            var bindAddress = ResolveBindAddress(options);
            var effectivePath = SocketIoApplicationBuilderExtensions.ResolveEffectivePath(_server, options.Path);
            var useTls = options.RequiresTls;
            if (useTls)
            {
                (certificate, ownsCertificate) = LoadCertificate(options);
            }

            var builder = WebApplication.CreateBuilder(new WebApplicationOptions
            {
                ApplicationName = typeof(SocketIoStandaloneHost).Assembly.GetName().Name,
                EnvironmentName = Environments.Production,
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Logging.ClearProviders();
            builder.WebHost.UseKestrel(kestrel =>
            {
                kestrel.Listen(bindAddress, options.Port, listenOptions =>
                {
                    if (certificate is not null)
                    {
                        listenOptions.UseHttps(certificate);
                    }
                });
            });

            app = builder.Build();
            app.UseWebSockets();
            app.UseSocketIo(_server, options.Path);
            app.Run(context =>
            {
                context.Response.StatusCode = StatusCodes.Status404NotFound;
                return Task.CompletedTask;
            });

            await app.StartAsync(cancellationToken).ConfigureAwait(false);
            var bound = ResolveBoundAddress(app, bindAddress, useTls);

            _app = app;
            app = null;
            _ownedCertificate = ownsCertificate ? certificate : null;
            certificate = null;
            _options = options;
            _effectivePath = effectivePath;
            BoundAddress = bound.Address;
            BaseAddress = new Uri(bound.Address, UriKind.Absolute);
            BoundPort = bound.Port;
            BoundEndPoint = new IPEndPoint(bindAddress, bound.Port);
            LastError = null;
            _state = SocketIoStandaloneHostState.Running;
        }
        catch (Exception exception)
        {
            if (app is not null)
            {
                try
                {
                    await app.DisposeAsync().ConfigureAwait(false);
                }
                catch
                {
                }
            }

            if (ownsCertificate)
            {
                certificate?.Dispose();
            }

            LastError = exception.Message;
            _state = SocketIoStandaloneHostState.Faulted;
            throw;
        }
    }

    private async Task StopListenerCoreAsync(CancellationToken cancellationToken)
    {
        var app = _app;
        var ownedCertificate = _ownedCertificate;
        _app = null;
        _ownedCertificate = null;
        BoundAddress = null;
        BaseAddress = null;
        BoundPort = 0;
        BoundEndPoint = null;

        if (app is null)
        {
            ownedCertificate?.Dispose();
            return;
        }

        using var timeoutCts = new CancellationTokenSource(ListenerShutdownTimeout);
        using var linkedCts = CancellationTokenSource.CreateLinkedTokenSource(cancellationToken, timeoutCts.Token);
        var stopToken = linkedCts.Token;
        Task? stopTask = null;
        Exception? stopFailure = null;
        try
        {
            try
            {
                stopTask = app.StopAsync(stopToken);
            }
            catch (Exception exception)
            {
                stopFailure = exception;
            }

            await CloseActiveConnectionsAsync(stopToken).ConfigureAwait(false);

            if (stopTask is not null)
            {
                try
                {
                    await stopTask.WaitAsync(stopToken).ConfigureAwait(false);
                }
                catch (OperationCanceledException) when (!cancellationToken.IsCancellationRequested)
                {
                    // Shutdown timeout elapsed; DisposeAsync below forcibly releases the listener.
                }
                catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
                {
                    stopFailure = new OperationCanceledException(cancellationToken);
                }
                catch (Exception exception) when (stopFailure is null)
                {
                    stopFailure = exception;
                }
            }
        }
        finally
        {
            try
            {
                await app.DisposeAsync().ConfigureAwait(false);
            }
            catch
            {
            }

            ownedCertificate?.Dispose();
            if (stopTask is not null && !stopTask.IsCompleted)
            {
                try
                {
                    await stopTask.WaitAsync(TimeSpan.FromSeconds(1)).ConfigureAwait(false);
                }
                catch
                {
                }
            }
        }

        if (cancellationToken.IsCancellationRequested)
        {
            cancellationToken.ThrowIfCancellationRequested();
        }

        if (stopFailure is not null)
        {
            throw stopFailure;
        }
    }

    private async Task CloseActiveConnectionsAsync(CancellationToken cancellationToken)
    {
        EngineIoConnection[] connections;
        try
        {
            connections = _server.Engine.Connections.ToArray();
        }
        catch
        {
            return;
        }

        if (connections.Length == 0)
        {
            return;
        }

        var tasks = new Task[connections.Length];
        for (var index = 0; index < connections.Length; index++)
        {
            try
            {
                tasks[index] = connections[index].CloseAsync();
            }
            catch
            {
                tasks[index] = Task.CompletedTask;
            }
        }

        try
        {
            await Task.WhenAll(tasks).WaitAsync(cancellationToken).ConfigureAwait(false);
        }
        catch
        {
        }
    }

    private static IPAddress ResolveBindAddress(SocketIoStandaloneHostOptions options)
    {
        if (options.Address is not null)
        {
            return options.Address;
        }

        var host = options.Host.Trim();
        if (IPAddress.TryParse(host, out var parsed))
        {
            return parsed;
        }

        if (string.Equals(host, "localhost", StringComparison.OrdinalIgnoreCase))
        {
            return IPAddress.Loopback;
        }

        IPAddress[] resolved;
        try
        {
            resolved = Dns.GetHostAddresses(host);
        }
        catch (Exception exception) when (exception is SocketException or ArgumentException)
        {
            throw new ArgumentException($"Host '{options.Host}' could not be resolved to a bind address.", nameof(options), exception);
        }

        var chosen = resolved.FirstOrDefault(address => address.AddressFamily == AddressFamily.InterNetwork)
            ?? resolved.FirstOrDefault(address => address.AddressFamily == AddressFamily.InterNetworkV6);
        if (chosen is null)
        {
            throw new ArgumentException($"Host '{options.Host}' did not resolve to an IPv4 or IPv6 address.", nameof(options));
        }

        return chosen;
    }

    private static (string Address, int Port) ResolveBoundAddress(
        WebApplication app,
        IPAddress bindAddress,
        bool useTls)
    {
        string? bound = null;
        try
        {
            var server = app.Services.GetRequiredService<IServer>();
            var feature = server.Features.Get<IServerAddressesFeature>();
            bound = feature?.Addresses.FirstOrDefault(address => !string.IsNullOrWhiteSpace(address));
        }
        catch
        {
        }

        if (string.IsNullOrWhiteSpace(bound))
        {
            var scheme = useTls ? "https" : "http";
            var host = bindAddress.AddressFamily == AddressFamily.InterNetworkV6
                ? $"[{bindAddress}]"
                : bindAddress.ToString();
            bound = $"{scheme}://{host}:0";
        }

        if (!Uri.TryCreate(bound, UriKind.Absolute, out var uri) || uri.Port <= 0)
        {
            throw new InvalidOperationException($"The standalone listener did not report a valid bound address ('{bound}').");
        }

        return (bound, uri.Port);
    }

    private static (X509Certificate2 Certificate, bool Owned) LoadCertificate(SocketIoStandaloneHostOptions options)
    {
        if (options.Certificate is not null)
        {
            EnsurePrivateKey(options.Certificate, "Certificate");
            return (options.Certificate, false);
        }

        if (!string.IsNullOrWhiteSpace(options.PfxFile))
        {
            var pfxPath = options.PfxFile;
            if (!File.Exists(pfxPath))
            {
                throw new FileNotFoundException($"TLS certificate file '{pfxPath}' was not found.", pfxPath);
            }

            var pfxCertificate = X509CertificateLoader.LoadPkcs12FromFile(
                pfxPath,
                options.CertificatePassword,
                X509KeyStorageFlags.DefaultKeySet);
            if (!pfxCertificate.HasPrivateKey)
            {
                pfxCertificate.Dispose();
                throw MissingPrivateKey(pfxPath);
            }

            return (pfxCertificate, true);
        }

        if (!string.IsNullOrWhiteSpace(options.CertificateFile))
        {
            var certificatePath = options.CertificateFile;
            if (!File.Exists(certificatePath))
            {
                throw new FileNotFoundException(
                    $"TLS certificate file '{certificatePath}' was not found.",
                    certificatePath);
            }

            if (IsPemFile(certificatePath))
            {
                var keyPath = options.CertificateKeyFile;
                if (!string.IsNullOrWhiteSpace(keyPath) && !File.Exists(keyPath))
                {
                    throw new FileNotFoundException($"TLS private key file '{keyPath}' was not found.", keyPath);
                }

                var pemCertificate = string.IsNullOrWhiteSpace(keyPath)
                    ? X509CertificateLoader.LoadCertificateFromFile(certificatePath)
                    : X509Certificate2.CreateFromPemFile(certificatePath, keyPath);
                if (!pemCertificate.HasPrivateKey)
                {
                    pemCertificate.Dispose();
                    throw MissingPrivateKey(certificatePath);
                }

                return (pemCertificate, true);
            }

            var bundleCertificate = X509CertificateLoader.LoadPkcs12FromFile(
                certificatePath,
                options.CertificatePassword,
                X509KeyStorageFlags.DefaultKeySet);
            if (!bundleCertificate.HasPrivateKey)
            {
                bundleCertificate.Dispose();
                throw MissingPrivateKey(certificatePath);
            }

            return (bundleCertificate, true);
        }

        throw new InvalidOperationException(
            "TLS is enabled but no certificate was configured. Set Certificate, CertificateFile " +
            "(with CertificateKeyFile for PEM), or PfxFile.");
    }

    private static void EnsurePrivateKey(X509Certificate2 certificate, string source)
    {
        if (!certificate.HasPrivateKey)
        {
            throw MissingPrivateKey(source);
        }
    }

    private static InvalidOperationException MissingPrivateKey(string source) =>
        new($"TLS certificate '{source}' does not contain a private key. Provide a PEM private key file " +
            "or a PKCS#12 (.pfx/.p12) certificate bundle.");

    private static bool IsPemFile(string path)
    {
        using var stream = File.OpenRead(path);
        Span<byte> header = stackalloc byte[32];
        var read = stream.Read(header);
        if (read <= 0)
        {
            return false;
        }

        var text = Encoding.ASCII.GetString(header[..read]).TrimStart('\uFEFF', ' ', '\t', '\r', '\n');
        return text.StartsWith("-----BEGIN", StringComparison.Ordinal);
    }

    private void ThrowIfDisposed()
    {
        if (_disposed)
        {
            throw new ObjectDisposedException(nameof(SocketIoStandaloneHost));
        }
    }
}
