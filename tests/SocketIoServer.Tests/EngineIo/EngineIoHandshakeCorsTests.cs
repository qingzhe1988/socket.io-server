using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoHandshake")]
public sealed class EngineIoHandshakeCorsTests
{
    private static JsonElement CorsFixture => HandshakeTestFixture.SocketIo.GetProperty("cors");

    [Fact]
    public void Cors_IsEnabledAndPreflightDetectionMatchNodeMiddleware()
    {
        Assert.False(EngineIoCors.IsEnabled(null));
        Assert.False(EngineIoCors.IsEnabled(new SocketIoCorsOptions { Origin = false }));
        Assert.True(EngineIoCors.IsEnabled(new SocketIoCorsOptions()));
        Assert.True(EngineIoCors.IsEnabled(new SocketIoCorsOptions { Origin = "*" }));
        Assert.True(EngineIoCors.IsEnabled(new SocketIoCorsOptions { Origin = "https://a.example" }));
        Assert.True(EngineIoCors.IsEnabled(new SocketIoCorsOptions { Origin = new[] { "https://a.example" } }));

        Assert.True(EngineIoCors.IsPreflightRequest(HandshakeTestRequests.Create(method: "OPTIONS")));
        Assert.True(EngineIoCors.IsPreflightRequest(HandshakeTestRequests.Create(method: "options")));
        Assert.False(EngineIoCors.IsPreflightRequest(HandshakeTestRequests.Create(method: "GET")));
    }

    [Fact]
    public void DisabledCors_MatchesFixtureHandshakeAndPreflightError()
    {
        var fixture = CorsFixture.GetProperty("disabledDefault");
        var options = new SocketIoServerOptions();
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));

        var handshakeResponse = BuildHandshakeResponse();
        EngineIoCors.ApplyResponseHeaders(handshakeResponse, request, options.Cors);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("handshake").GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(handshakeResponse.Headers));

        var preflightRequest = BuildPreflightRequest("https://client.example");
        var router = new EngineIoRequestRouter(options);
        var route = router.Route(preflightRequest);
        Assert.Equal(EngineIoRouteAction.Error, route.Action);
        Assert.NotNull(route.Response);
        Assert.Equal(fixture.GetProperty("preflight").GetProperty("status").GetInt32(), route.Response!.StatusCode);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("preflight").GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(route.Response.Headers));

        using var body = JsonDocument.Parse(Encoding.UTF8.GetString(route.Response.Body));
        var expectedBody = fixture.GetProperty("preflight").GetProperty("body");
        Assert.Equal(expectedBody.GetProperty("code").GetInt32(), body.RootElement.GetProperty("code").GetInt32());
        Assert.Equal(expectedBody.GetProperty("message").GetString(), body.RootElement.GetProperty("message").GetString());
    }

    [Fact]
    public void OriginFalse_MatchesFixtureHandshakeAndPreflightError()
    {
        var fixture = CorsFixture.GetProperty("originFalse");
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = false },
        };
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));

        var handshakeResponse = BuildHandshakeResponse();
        EngineIoCors.ApplyResponseHeaders(handshakeResponse, request, options.Cors);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("handshake").GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(handshakeResponse.Headers));

        var router = new EngineIoRequestRouter(options);
        var route = router.Route(BuildPreflightRequest("https://client.example"));
        Assert.Equal(EngineIoRouteAction.Error, route.Action);
        Assert.Equal(400, route.Response!.StatusCode);
        Assert.Equal("{\"code\":2,\"message\":\"Bad handshake method\"}", Encoding.UTF8.GetString(route.Response.Body));
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("preflight").GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(route.Response.Headers));
    }

    [Fact]
    public void WildcardWithCredentials_MatchesFixtureHandshakeAndPreflight()
    {
        var fixture = CorsFixture.GetProperty("wildcardWithCredentials");
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
        };
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://client.example")));

        var handshakeResponse = BuildHandshakeResponse();
        EngineIoCors.ApplyResponseHeaders(handshakeResponse, request, options.Cors);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("handshake").GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(handshakeResponse.Headers));

        var preflightRequest = BuildPreflightRequest("https://client.example");
        Assert.True(EngineIoCors.TryHandlePreflight(preflightRequest, options.Cors, out var preflight));
        var expectedPreflight = fixture.GetProperty("preflight");
        Assert.Equal(expectedPreflight.GetProperty("status").GetInt32(), preflight!.StatusCode);
        Assert.Empty(preflight.Body);
        Assert.Equal("0", preflight.Headers["Content-Length"]);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(expectedPreflight.GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(preflight.Headers));
    }

    [Fact]
    public void OriginArrayWithCredentials_MatchesFixtureHandshakeAndPreflight()
    {
        var fixture = CorsFixture.GetProperty("originArrayWithCredentials");
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = new[] { "https://a.example", "https://b.example" },
                Credentials = true,
            },
        };

        AssertHandshake(fixture.GetProperty("allowedHandshake"), "https://a.example", options);
        AssertHandshake(fixture.GetProperty("disallowedHandshake"), "https://evil.example", options);
        AssertPreflight(fixture.GetProperty("allowedPreflight"), "https://a.example", options);
        AssertPreflight(fixture.GetProperty("disallowedPreflight"), "https://evil.example", options);
    }

    [Fact]
    public void StringOrigin_UsesFixedAllowOriginVaryAndConfiguredMethodsHeaders()
    {
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = "https://fixed.example",
                Methods = new[] { "GET", "POST" },
                AllowedHeaders = new[] { "x-one", "x-two" },
            },
        };
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://other.example")));

        var handshakeResponse = BuildHandshakeResponse();
        EngineIoCors.ApplyResponseHeaders(handshakeResponse, request, options.Cors);
        Assert.Equal("https://fixed.example", handshakeResponse.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("Origin", handshakeResponse.Headers["Vary"]);
        Assert.False(handshakeResponse.Headers.ContainsKey("Access-Control-Allow-Credentials"));

        Assert.True(EngineIoCors.TryHandlePreflight(BuildPreflightRequest("https://other.example"), options.Cors, out var preflight));
        Assert.Equal(204, preflight!.StatusCode);
        Assert.Equal("https://fixed.example", preflight.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("GET,POST", preflight.Headers["Access-Control-Allow-Methods"]);
        Assert.Equal("x-one,x-two", preflight.Headers["Access-Control-Allow-Headers"]);
        Assert.Equal("Origin", preflight.Headers["Vary"]);
        Assert.False(preflight.Headers.ContainsKey("Access-Control-Allow-Credentials"));
        Assert.Equal("0", preflight.Headers["Content-Length"]);
    }

    [Fact]
    public void Wildcard_CustomMethodsHeadersWithoutCredentials_OmitsVaryAndCredentials()
    {
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = "*",
                Methods = new[] { "GET", "POST" },
                AllowedHeaders = new[] { "x-a", "x-b" },
            },
        };

        Assert.True(EngineIoCors.TryHandlePreflight(
            BuildPreflightRequest("https://client.example"),
            options.Cors,
            out var preflight));
        Assert.Equal(204, preflight!.StatusCode);
        Assert.Equal("*", preflight.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("GET,POST", preflight.Headers["Access-Control-Allow-Methods"]);
        Assert.Equal("x-a,x-b", preflight.Headers["Access-Control-Allow-Headers"]);
        Assert.False(preflight.Headers.ContainsKey("Vary"));
        Assert.False(preflight.Headers.ContainsKey("Access-Control-Allow-Credentials"));
        Assert.Equal("0", preflight.Headers["Content-Length"]);
    }

    [Fact]
    public void ReflectedAllowedHeaders_AddsVaryEvenWhenRequestHeaderMissing()
    {
        var options = new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions
            {
                Origin = new[] { "https://a.example" },
            },
        };
        var request = HandshakeTestRequests.Create(
            method: "OPTIONS",
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(
                ("Origin", "https://a.example"),
                ("Access-Control-Request-Method", "GET")));

        Assert.True(EngineIoCors.TryHandlePreflight(request, options.Cors, out var preflight));
        Assert.Equal(204, preflight!.StatusCode);
        Assert.Equal("https://a.example", preflight.Headers["Access-Control-Allow-Origin"]);
        Assert.Equal("GET,HEAD,PUT,PATCH,POST,DELETE", preflight.Headers["Access-Control-Allow-Methods"]);
        Assert.Equal("Origin, Access-Control-Request-Headers", preflight.Headers["Vary"]);
        Assert.False(preflight.Headers.ContainsKey("Access-Control-Allow-Headers"));

        var wildcardRequest = HandshakeTestRequests.Create(
            method: "OPTIONS",
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(
                ("Origin", "https://a.example"),
                ("Access-Control-Request-Method", "GET")));
        Assert.True(EngineIoCors.TryHandlePreflight(
            wildcardRequest,
            new SocketIoCorsOptions { Origin = "*" },
            out var wildcardPreflight));
        Assert.Equal("Access-Control-Request-Headers", wildcardPreflight!.Headers["Vary"]);
        Assert.False(wildcardPreflight.Headers.ContainsKey("Access-Control-Allow-Headers"));
    }

    [Fact]
    public void ResponseVaryHeader_IsPreservedAndAppendedWithoutDuplicates()
    {
        var options = new SocketIoCorsOptions
        {
            Origin = new[] { "https://a.example" },
        };
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://a.example")));

        var response = BuildHandshakeResponse();
        response.Headers["Vary"] = "Accept-Encoding";
        EngineIoCors.ApplyResponseHeaders(response, request, options);
        Assert.Equal("Accept-Encoding, Origin", response.Headers["Vary"]);

        var duplicate = BuildHandshakeResponse();
        duplicate.Headers["Vary"] = "Origin";
        EngineIoCors.ApplyResponseHeaders(duplicate, request, options);
        Assert.Equal("Origin", duplicate.Headers["Vary"]);
    }

    [Fact]
    public void Preflight_IsOnlyHandledForOptionsRequestsWithEnabledCors()
    {
        var disabled = new EngineIoRequestRouter(new SocketIoServerOptions());
        Assert.False(disabled.TryCreatePreflightResponse(BuildPreflightRequest("https://a.example"), out var response));
        Assert.Null(response);

        var enabled = new EngineIoRequestRouter(new SocketIoServerOptions
        {
            Cors = new SocketIoCorsOptions { Origin = "*", Credentials = true },
        });
        Assert.False(enabled.TryCreatePreflightResponse(
            HandshakeTestRequests.Create(
                queryString: "?EIO=4&transport=polling",
                headers: HandshakeTestRequests.Headers(("Origin", "https://a.example"))),
            out response));
        Assert.Null(response);

        Assert.True(enabled.TryCreatePreflightResponse(
            HandshakeTestRequests.Create(method: "options", queryString: "?EIO=4&transport=polling"),
            out var lowerCase));
        Assert.Equal(204, lowerCase!.StatusCode);
    }

    private static EngineIoHttpResponse BuildHandshakeResponse()
    {
        var response = new EngineIoHttpResponse
        {
            StatusCode = 200,
            ContentType = "text/plain; charset=UTF-8",
        };
        response.Headers["Content-Type"] = "text/plain; charset=UTF-8";
        return response;
    }

    private static EngineIoHttpRequest BuildPreflightRequest(string origin)
    {
        return HandshakeTestRequests.Create(
            method: "OPTIONS",
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(
                ("Origin", origin),
                ("Access-Control-Request-Method", "GET"),
                ("Access-Control-Request-Headers", "x-custom")));
    }

    private static void AssertHandshake(JsonElement fixture, string origin, SocketIoServerOptions options)
    {
        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", origin)));
        var response = BuildHandshakeResponse();
        EngineIoCors.ApplyResponseHeaders(response, request, options.Cors);
        Assert.Equal(fixture.GetProperty("status").GetInt32(), response.StatusCode);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(response.Headers));
    }

    private static void AssertPreflight(JsonElement fixture, string origin, SocketIoServerOptions options)
    {
        Assert.True(EngineIoCors.TryHandlePreflight(
            BuildPreflightRequest(origin),
            options.Cors,
            out var response));
        Assert.Equal(fixture.GetProperty("status").GetInt32(), response!.StatusCode);
        Assert.Null(fixture.GetProperty("body").GetString());
        Assert.Empty(response.Body);
        Assert.Equal("0", response.Headers["Content-Length"]);
        HandshakeTestHeaders.AssertEqual(
            HandshakeTestHeaders.FromFixture(fixture.GetProperty("headers")),
            HandshakeTestHeaders.CorsSubset(response.Headers));
    }
}
