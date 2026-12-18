using System.Text.Json.Nodes;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Adapters;
using Queeny.Registry.Protocol.Diagnostics;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.Options;

[Trait("Category", "Options")]
public sealed class SocketIoServerOptionsTests
{
    [Fact]
    public void Defaults_MatchNodeUsedContract()
    {
        var options = new SocketIoServerOptions();

        Assert.Equal("/socket.io/", options.Path);
        Assert.True(options.AddTrailingSlash);
        Assert.Equal(new[] { "polling", "websocket" }, options.Transports);
        Assert.True(options.AllowUpgrades);
        Assert.Equal(1_000_000L, options.MaxHttpBufferSize);
        Assert.Equal(25_000, options.PingInterval);
        Assert.Equal(20_000, options.PingTimeout);
        Assert.Equal(10_000, options.UpgradeTimeout);
        Assert.Equal(45_000, options.ConnectTimeout);
        Assert.True(options.HttpCompression);
        Assert.False(options.PerMessageDeflate);
        Assert.False(options.Cookie);
        Assert.False(options.ServeClient);
        Assert.Null(options.Cors);
        Assert.Null(options.AdapterFactory);
        Assert.Equal(30_000, options.HttpRequestBodyTimeout);
        Assert.Equal(10_000, options.MaxBufferedChunks);
        Assert.Same(TimeProvider.System, options.TimeProvider);
        Assert.IsType<NoOpSocketIoDiagnostics>(options.Diagnostics);
        Assert.Same(NoOpSocketIoDiagnostics.Instance, options.Diagnostics);
        Assert.Equal("/socket.io/", options.NormalizedPath);
        Assert.Same(options, options.Validate());
    }

    [Theory]
    [InlineData("/socket.io/", true, "/socket.io/")]
    [InlineData("/socket.io", true, "/socket.io/")]
    [InlineData("/SDTU", true, "/SDTU/")]
    [InlineData("/SDTU/", true, "/SDTU/")]
    [InlineData("/socket.io/", false, "/socket.io")]
    [InlineData("/socket.io", false, "/socket.io")]
    [InlineData("/socket-tunnel", false, "/socket-tunnel")]
    [InlineData("/", true, "/")]
    [InlineData("/", false, "/")]
    public void NormalizedPath_MatchesNodeTrailingSlashComputation(string path, bool addTrailingSlash, string expected)
    {
        var options = new SocketIoServerOptions
        {
            Path = path,
            AddTrailingSlash = addTrailingSlash,
        };

        Assert.Equal(expected, options.NormalizedPath);
    }

    [Fact]
    public void Transports_AcceptSupportedOverridesAndPreserveOrder()
    {
        var options = new SocketIoServerOptions
        {
            Transports = new[] { "websocket", "polling" },
        };

        Assert.Equal(new[] { "websocket", "polling" }, options.Transports);

        var single = new SocketIoServerOptions
        {
            Transports = new[] { "websocket" },
        };
        Assert.Equal(new[] { "websocket" }, single.Transports);
        Assert.Single(single.Transports);
    }

    [Fact]
    public void Transports_DefensivelyCopiesCallerArray()
    {
        var source = new[] { "polling", "websocket" };
        var options = new SocketIoServerOptions { Transports = source };

        source[0] = "invalid";

        Assert.Equal(new[] { "polling", "websocket" }, options.Transports);
        Assert.IsAssignableFrom<IReadOnlyList<string>>(options.Transports);
        Assert.False(options.Transports is string[]);
    }

    [Theory]
    [InlineData(null)]
    [InlineData(262144L)]
    [InlineData(100000000L)]
    [InlineData(104857600L)]
    [InlineData(1000000L)]
    [InlineData(1L)]
    public void MaxHttpBufferSize_AcceptsFixtureBoundsAndUnboundedNull(long? value)
    {
        var options = new SocketIoServerOptions { MaxHttpBufferSize = value };

        Assert.Equal(value, options.MaxHttpBufferSize);
    }

    [Fact]
    public void TimerAndBufferOverrides_AcceptPositiveValues()
    {
        var options = new SocketIoServerOptions
        {
            PingInterval = 30_000,
            PingTimeout = 60_000,
            UpgradeTimeout = 1,
            ConnectTimeout = 30_000,
            HttpRequestBodyTimeout = 5_000,
            MaxBufferedChunks = 1,
        };

        Assert.Equal(30_000, options.PingInterval);
        Assert.Equal(60_000, options.PingTimeout);
        Assert.Equal(1, options.UpgradeTimeout);
        Assert.Equal(30_000, options.ConnectTimeout);
        Assert.Equal(5_000, options.HttpRequestBodyTimeout);
        Assert.Equal(1, options.MaxBufferedChunks);
    }

    [Fact]
    public void CompressionAndClientOptions_AcceptDocumentedNoOpValues()
    {
        var options = new SocketIoServerOptions
        {
            HttpCompression = false,
            PerMessageDeflate = true,
            Cookie = false,
            ServeClient = false,
            AllowUpgrades = false,
            AddTrailingSlash = false,
        };

        Assert.False(options.HttpCompression);
        Assert.True(options.PerMessageDeflate);
        Assert.False(options.Cookie);
        Assert.False(options.ServeClient);
        Assert.False(options.AllowUpgrades);
        Assert.False(options.AddTrailingSlash);
    }

    [Fact]
    public void TimeProviderDiagnosticsAndAdapterFactory_AcceptInjectedSeams()
    {
        var expectedNow = new DateTimeOffset(2026, 1, 2, 3, 4, 5, TimeSpan.Zero);
        var time = new FixedTimeProvider(expectedNow);
        var diagnostics = new RecordingDiagnostics();
        Func<SocketIoNamespace, IAdapter> factory = _ => throw new NotSupportedException("contract only");

        var options = new SocketIoServerOptions
        {
            TimeProvider = time,
            Diagnostics = diagnostics,
            AdapterFactory = factory,
        };

        Assert.Same(time, options.TimeProvider);
        Assert.Same(diagnostics, options.Diagnostics);
        Assert.Same(factory, options.AdapterFactory);
        Assert.Equal(expectedNow, options.TimeProvider.GetUtcNow());
    }

    [Fact]
    public void Cors_DefaultDisabledWhenNull()
    {
        var options = new SocketIoServerOptions();
        Assert.Null(options.Cors);
    }

    [Fact]
    public void Cors_AcceptsWildcardStringArrayFalseAndOptions()
    {
        var wildcard = new SocketIoCorsOptions
        {
            Origin = "*",
            Credentials = true,
            Methods = new[] { "GET", "POST" },
            AllowedHeaders = new[] { "x-custom" },
        };
        Assert.True(wildcard.IsEnabled);
        Assert.Equal("*", wildcard.Origin);
        Assert.True(wildcard.Credentials);
        Assert.Equal(new[] { "GET", "POST" }, wildcard.Methods);
        Assert.Equal(new[] { "x-custom" }, wildcard.AllowedHeaders);

        var arrayOrigin = new SocketIoCorsOptions
        {
            Origin = new[] { "https://a.example", "https://b.example" },
            Credentials = true,
        };
        Assert.True(arrayOrigin.IsEnabled);
        Assert.Equal(new[] { "https://a.example", "https://b.example" }, Assert.IsType<string[]>(arrayOrigin.Origin));

        var disabled = new SocketIoCorsOptions { Origin = false };
        Assert.False(disabled.IsEnabled);
        Assert.Equal(false, disabled.Origin);

        var options = new SocketIoServerOptions { Cors = arrayOrigin };
        Assert.Same(arrayOrigin, options.Cors);
    }

    [Fact]
    public void Cors_OriginArrayIsDefensivelyCopied()
    {
        var source = new[] { "https://a.example" };
        var cors = new SocketIoCorsOptions { Origin = source };

        source[0] = "https://evil.example";

        Assert.Equal(new[] { "https://a.example" }, Assert.IsType<string[]>(cors.Origin));
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("socket.io")]
    [InlineData("/socket.io?x=1")]
    [InlineData("/socket.io#fragment")]
    [InlineData("/socket.io/ ")]
    [InlineData("/socket\t.io")]
    public void Path_InvalidValuesThrowArgumentException(string? path)
    {
        var ex = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { Path = path! });
        Assert.Equal("Path", ex.ParamName);
    }

    [Fact]
    public void Transports_InvalidValuesThrowArgumentException()
    {
        AssertInvalidTransports(null!, "Transports");
        AssertInvalidTransports(Array.Empty<string>(), "Transports");
        AssertInvalidTransports(new[] { "polling", "http" }, "Transports");
        AssertInvalidTransports(new[] { "polling", "polling" }, "Transports");
        AssertInvalidTransports(new[] { "polling", "" }, "Transports");
        AssertInvalidTransports(new[] { "polling", null! }, "Transports");
    }

    [Theory]
    [InlineData(0L)]
    [InlineData(-1L)]
    [InlineData(long.MinValue)]
    public void MaxHttpBufferSize_NonPositiveThrowsArgumentException(long value)
    {
        var ex = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { MaxHttpBufferSize = value });
        Assert.Equal("MaxHttpBufferSize", ex.ParamName);
    }

    [Fact]
    public void TimeoutsAndChunkLimit_NonPositiveThrowArgumentException()
    {
        AssertInvalidPositive("PingInterval", v => new SocketIoServerOptions { PingInterval = v });
        AssertInvalidPositive("PingTimeout", v => new SocketIoServerOptions { PingTimeout = v });
        AssertInvalidPositive("UpgradeTimeout", v => new SocketIoServerOptions { UpgradeTimeout = v });
        AssertInvalidPositive("ConnectTimeout", v => new SocketIoServerOptions { ConnectTimeout = v });
        AssertInvalidPositive("HttpRequestBodyTimeout", v => new SocketIoServerOptions { HttpRequestBodyTimeout = v });
        AssertInvalidPositive("MaxBufferedChunks", v => new SocketIoServerOptions { MaxBufferedChunks = v });
    }

    [Fact]
    public void CookieAndServeClient_TrueValuesAreRejectedWithClearErrors()
    {
        var cookie = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { Cookie = true });
        Assert.Equal("Cookie", cookie.ParamName);
        Assert.Contains("not supported", cookie.Message, StringComparison.OrdinalIgnoreCase);

        var serveClient = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { ServeClient = true });
        Assert.Equal("ServeClient", serveClient.ParamName);
        Assert.Contains("not supported", serveClient.Message, StringComparison.OrdinalIgnoreCase);
    }

    [Fact]
    public void Cors_InvalidOriginValuesThrowArgumentException()
    {
        AssertInvalidOrigin(true, "Origin");
        AssertInvalidOrigin(123, "Origin");
        AssertInvalidOrigin(null, "Origin");
        AssertInvalidOrigin("", "Origin");
        AssertInvalidOrigin("  ", "Origin");
        AssertInvalidOrigin(Array.Empty<string>(), "Origin");
        AssertInvalidOrigin(new[] { "https://a.example", "" }, "Origin");
        AssertInvalidOrigin(new[] { "https://a.example", null! }, "Origin");
    }

    [Fact]
    public void Cors_InvalidMethodsAndAllowedHeadersThrowArgumentException()
    {
        var badMethodsNull = Assert.Throws<ArgumentException>(() => new SocketIoCorsOptions { Methods = null! });
        Assert.Equal("Methods", badMethodsNull.ParamName);

        var emptyMethods = Assert.Throws<ArgumentException>(() => new SocketIoCorsOptions { Methods = Array.Empty<string>() });
        Assert.Equal("Methods", emptyMethods.ParamName);

        var blankMethod = Assert.Throws<ArgumentException>(() => new SocketIoCorsOptions { Methods = new[] { "GET", " " } });
        Assert.Equal("Methods", blankMethod.ParamName);

        var blankHeader = Assert.Throws<ArgumentException>(() => new SocketIoCorsOptions { AllowedHeaders = new[] { "x-ok", "" } });
        Assert.Equal("AllowedHeaders", blankHeader.ParamName);
    }

    [Fact]
    public void NullRequiredSeamsThrowArgumentException()
    {
        var time = Assert.ThrowsAny<ArgumentException>(() => new SocketIoServerOptions { TimeProvider = null! });
        Assert.Equal("TimeProvider", time.ParamName);

        var diagnostics = Assert.ThrowsAny<ArgumentException>(() => new SocketIoServerOptions { Diagnostics = null! });
        Assert.Equal("Diagnostics", diagnostics.ParamName);
    }

    [Fact]
    public void InvalidOption_DoesNotMutatePreviouslyCreatedDefaults()
    {
        var original = new SocketIoServerOptions();

        Assert.Throws<ArgumentException>(() => new SocketIoServerOptions
        {
            Path = "bad",
        });

        Assert.Equal("/socket.io/", original.Path);
        Assert.Equal(1_000_000L, original.MaxHttpBufferSize);
        Assert.Equal(25_000, original.PingInterval);
    }

    private static void AssertInvalidTransports(IReadOnlyList<string> transports, string paramName)
    {
        var ex = Assert.Throws<ArgumentException>(() => new SocketIoServerOptions { Transports = transports });
        Assert.Equal(paramName, ex.ParamName);
    }

    private static void AssertInvalidPositive(string paramName, Action<int> configureForZero)
    {
        var zero = Assert.Throws<ArgumentException>(() => configureForZero(0));
        Assert.Equal(paramName, zero.ParamName);

        var negative = Assert.Throws<ArgumentException>(() => configureForZero(-1));
        Assert.Equal(paramName, negative.ParamName);
    }

    private static void AssertInvalidOrigin(object? origin, string paramName)
    {
        var ex = Assert.Throws<ArgumentException>(() => new SocketIoCorsOptions { Origin = origin });
        Assert.Equal(paramName, ex.ParamName);
    }

    private sealed class FixedTimeProvider(DateTimeOffset now) : TimeProvider
    {
        public override DateTimeOffset GetUtcNow() => now;
    }

    private sealed class RecordingDiagnostics : ISocketIoDiagnostics
    {
        public void ConnectionOpened(string sid, string transport) { }
        public void ConnectionClosed(string sid, string? reason) { }
        public void PacketReceived(string sid, string packetType) { }
        public void PacketSent(string sid, string packetType) { }
        public void ConnectionError(string remoteAddress, int code, string message) { }
        public void SocketConnected(string namespaceName, string socketId) { }
        public void SocketDisconnected(string namespaceName, string socketId, string? reason) { }
        public void AckTimeout(string scope) { }
    }
}
