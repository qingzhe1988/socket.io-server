using System.Text;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoHandshake")]
public sealed class EngineIoHandshakeRoutingTests
{
    [Theory]
    // Default path normalization ("/socket.io" -> "/socket.io/").
    [InlineData("/socket.io/", true, "/socket.io/", "", true)]
    [InlineData("/socket.io/", true, "/socket.io/", "EIO=4&transport=polling", true)]
    [InlineData("/socket.io/", true, "/socket.io", "", false)]
    [InlineData("/socket.io/", true, "/socket.io", "EIO=4&transport=polling", false)]
    [InlineData("/socket.io/", true, "/socket.io?EIO=4&transport=polling", "", false)]
    [InlineData("/socket.io/", true, "/socket.io/extra", "", true)]
    [InlineData("/socket.io/", true, "/socket.IO/", "", false)]
    [InlineData("/socket.io/", true, "/other", "", false)]
    [InlineData("/socket.io/", true, "/health", "", false)]
    // Path with trailing slash disabled: Node prefix check on "/socket.io".
    [InlineData("/socket.io", false, "/socket.io", "", true)]
    [InlineData("/socket.io", false, "/socket.io", "EIO=4&transport=polling", true)]
    [InlineData("/socket.io", false, "/socket.io/", "", true)]
    [InlineData("/socket.io", false, "/socket.io/", "EIO=4&transport=polling", true)]
    [InlineData("/socket.io", false, "/socket.io/extra", "", true)]
    [InlineData("/socket.io", false, "/socket.IO", "", false)]
    [InlineData("/socket.io", false, "/other", "", false)]
    // Consumer custom paths: "/", "/SDTU", "/socket-tunnel", "/socket".
    [InlineData("/", true, "/", "", true)]
    [InlineData("/", true, "/", "EIO=4&transport=polling", true)]
    [InlineData("/", true, "/other", "", true)]
    [InlineData("/SDTU", true, "/SDTU/", "", true)]
    [InlineData("/SDTU", true, "/SDTU/", "EIO=4&transport=polling", true)]
    [InlineData("/SDTU", true, "/SDTU", "", false)]
    [InlineData("/SDTU", true, "/SDTU/extra", "", true)]
    [InlineData("/SDTU", true, "/sdtu/", "", false)]
    [InlineData("/SDTU", true, "/SDTU2/", "", false)]
    [InlineData("/SDTU/", true, "/SDTU/", "", true)]
    [InlineData("/SDTU/", true, "/SDTU/?EIO=4&transport=polling", "", true)]
    [InlineData("/socket-tunnel", true, "/socket-tunnel/", "", true)]
    [InlineData("/socket-tunnel", true, "/socket-tunnel/", "EIO=4&transport=polling", true)]
    [InlineData("/socket-tunnel", true, "/socket-tunnel", "", false)]
    [InlineData("/socket-tunnel", true, "/socket/", "", false)]
    [InlineData("/socket", true, "/socket/", "", true)]
    [InlineData("/socket", true, "/socket/", "EIO=4&transport=polling", true)]
    [InlineData("/socket", true, "/socket", "", false)]
    [InlineData("/socket", true, "/socket-tunnel/", "", false)]
    [InlineData("/socket", true, "/SOCKET/", "", false)]
    public void PathMatcher_MatchesNodeAttachPathPrefixRules(
        string configuredPath,
        bool addTrailingSlash,
        string requestPath,
        string queryString,
        bool expected)
    {
        var options = new SocketIoServerOptions
        {
            Path = configuredPath,
            AddTrailingSlash = addTrailingSlash,
        };
        var request = HandshakeTestRequests.Create(path: requestPath, queryString: queryString);

        Assert.Equal(expected, EngineIoPathMatcher.Matches(request, options));
        Assert.Equal(expected, EngineIoPathMatcher.Matches(request.Url, options.NormalizedPath));
    }

    [Fact]
    public void Route_NonMatchingRequestsAndUpgrades_PassThroughWithoutCorsValidationOrEvents()
    {
        var diagnostics = new RecordingDiagnostics();
        var options = new SocketIoServerOptions
        {
            Path = "/socket.io/",
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
            Diagnostics = diagnostics,
        };
        var router = new EngineIoRequestRouter(options);
        var events = 0;
        router.Validator.ConnectionError += _ => events++;

        var preflight = HandshakeTestRequests.Create(
            method: "OPTIONS",
            path: "/other",
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(
                ("Origin", "https://client.example"),
                ("Access-Control-Request-Method", "GET"),
                ("Access-Control-Request-Headers", "x-custom")));
        var preflightRoute = router.Route(preflight);
        Assert.Equal(EngineIoRouteAction.PassThrough, preflightRoute.Action);
        Assert.False(preflightRoute.IsHandled);
        Assert.Null(preflightRoute.Response);
        Assert.Null(preflightRoute.Validation);

        var invalidRequest = HandshakeTestRequests.Create(
            path: "/other",
            queryString: "?EIO=3&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));
        var requestRoute = router.Route(invalidRequest);
        Assert.Equal(EngineIoRouteAction.PassThrough, requestRoute.Action);
        Assert.False(requestRoute.IsHandled);
        Assert.Null(requestRoute.Response);

        var upgradeRequest = HandshakeTestRequests.Create(
            path: "/other",
            queryString: "?EIO=4&transport=websocket",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));
        var upgradeRoute = router.Route(upgradeRequest, isUpgrade: true);
        Assert.Equal(EngineIoRouteAction.PassThrough, upgradeRoute.Action);
        Assert.False(upgradeRoute.IsHandled);
        Assert.Null(upgradeRoute.Response);

        Assert.False(router.MatchesPath(preflight));
        Assert.False(router.TryCreatePreflightResponse(preflight, out var response));
        Assert.Null(response);
        Assert.Equal(0, events);
        Assert.Empty(diagnostics.ConnectionErrors);
    }

    [Fact]
    public void Route_PreflightOnMatchingPath_IsHandledBeforeHandshakeValidation()
    {
        var diagnostics = new RecordingDiagnostics();
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
            Diagnostics = diagnostics,
        };
        var router = new EngineIoRequestRouter(options);
        var events = 0;
        router.Validator.ConnectionError += _ => events++;

        var request = HandshakeTestRequests.Create(
            method: "OPTIONS",
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(
                ("Origin", "https://client.example"),
                ("Access-Control-Request-Method", "GET"),
                ("Access-Control-Request-Headers", "x-custom")));
        var route = router.Route(request);

        Assert.Equal(EngineIoRouteAction.Preflight, route.Action);
        Assert.True(route.IsHandled);
        Assert.Null(route.Validation);
        var response = Assert.IsType<Queeny.Registry.Protocol.Abstractions.EngineIoHttpResponse>(route.Response);
        Assert.Equal(204, response.StatusCode);
        Assert.Empty(response.Body);
        Assert.Equal("*", response.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("true", response.Headers["Access-Control-Allow-Credentials"]);
        Assert.Equal("GET,HEAD,PUT,PATCH,POST,DELETE", response.Headers["Access-Control-Allow-Methods"]);
        Assert.Equal("x-custom", response.Headers["Access-Control-Allow-Headers"]);
        Assert.Equal("Access-Control-Request-Headers", response.Headers["Vary"]);
        Assert.Equal("0", response.Headers["Content-Length"]);
        Assert.Equal(0, events);
        Assert.Empty(diagnostics.ConnectionErrors);

        // Even a preflight with an otherwise invalid handshake query is terminated by the CORS middleware.
        var missingTransport = HandshakeTestRequests.Create(
            method: "OPTIONS",
            queryString: "?EIO=3",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));
        Assert.Equal(EngineIoRouteAction.Preflight, router.Route(missingTransport).Action);
        Assert.Equal(0, events);
    }

    [Fact]
    public void Route_ValidHandshakeAndExistingSession_ReturnsValidationForCallerToHandle()
    {
        var options = new SocketIoServerOptions();
        var router = new EngineIoRequestRouter(options);
        var existingSession = new EngineIoHandshakeSession("known", "polling", 4);

        var handshake = router.Route(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling"));
        Assert.Equal(EngineIoRouteAction.Valid, handshake.Action);
        Assert.True(handshake.IsHandled);
        Assert.Null(handshake.Response);
        Assert.True(handshake.Validation!.IsValid);
        Assert.True(handshake.Validation.IsHandshake);
        Assert.Equal("polling", handshake.Validation.Transport);

        var existing = router.Route(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling&sid=known"),
            sessionLookup: sid => sid == "known" ? existingSession : null);
        Assert.Equal(EngineIoRouteAction.Valid, existing.Action);
        Assert.Null(existing.Response);
        Assert.False(existing.Validation!.IsHandshake);
        Assert.Same(existingSession, existing.Validation.ExistingSession);

        var upgrade = router.Route(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=websocket&sid=known"),
            isUpgrade: true,
            sessionLookup: sid => sid == "known" ? existingSession : null);
        Assert.Equal(EngineIoRouteAction.Valid, upgrade.Action);
        Assert.True(upgrade.Validation!.IsUpgrade);
        Assert.Same(existingSession, upgrade.Validation.ExistingSession);
    }

    [Fact]
    public void Route_ErrorResponseOnActualRequest_IncludesCorsHeadersLikeNodeMiddleware()
    {
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
        };
        var router = new EngineIoRequestRouter(options);
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling&sid=missing",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));

        var route = router.Route(request);

        Assert.Equal(EngineIoRouteAction.Error, route.Action);
        Assert.Equal(EngineIoErrorCode.UnknownSid, route.Validation!.Error!.Code);
        var response = route.Response!;
        Assert.Equal(400, response.StatusCode);
        Assert.Equal("{\"code\":1,\"message\":\"Session ID unknown\"}", Encoding.UTF8.GetString(response.Body));
        Assert.Equal("application/json", response.Headers["Content-Type"]);
        Assert.Equal("*", response.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("true", response.Headers["Access-Control-Allow-Credentials"]);
    }

    [Fact]
    public void Route_UpgradeError_UsesNodeAbortUpgradeResponseWithoutCorsHeaders()
    {
        var diagnostics = new RecordingDiagnostics();
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
            Diagnostics = diagnostics,
        };
        var router = new EngineIoRequestRouter(options);
        var events = new List<EngineIoConnectionErrorEventArgs>();
        router.Validator.ConnectionError += args => events.Add(args);

        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=foo",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));
        var route = router.Route(request, isUpgrade: true);

        Assert.Equal(EngineIoRouteAction.Error, route.Action);
        Assert.Equal(EngineIoErrorCode.UnknownTransport, route.Validation!.Error!.Code);
        var response = route.Response!;
        Assert.Equal(400, response.StatusCode);
        Assert.Equal("text/html", response.ContentType);
        Assert.Equal("close", response.Headers["Connection"]);
        Assert.Equal("Transport unknown", Encoding.UTF8.GetString(response.Body));
        Assert.False(response.Headers.ContainsKey("Access-Control-Allow-Origin"));
        Assert.False(response.Headers.ContainsKey("Access-Control-Allow-Credentials"));

        var args = Assert.Single(events);
        Assert.True(args.IsUpgrade);
        Assert.Equal(EngineIoErrorCode.UnknownTransport, args.Code);
        Assert.Equal(("127.0.0.1", 0, "Transport unknown"), Assert.Single(diagnostics.ConnectionErrors));
    }

    [Fact]
    public void PathMatcher_ValidatesArguments()
    {
        var options = new SocketIoServerOptions();
        Assert.Throws<ArgumentNullException>(() => EngineIoPathMatcher.Matches((Queeny.Registry.Protocol.Abstractions.EngineIoHttpRequest)null!, options));
        Assert.Throws<ArgumentNullException>(() => EngineIoPathMatcher.Matches(HandshakeTestRequests.Create(), null!));
        Assert.Throws<ArgumentNullException>(() => EngineIoPathMatcher.Matches((string)null!, "/socket.io/"));
        Assert.Throws<ArgumentException>(() => EngineIoPathMatcher.Matches("/socket.io/", " "));
    }
}
