using System.Text;
using System.Text.Json;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.EngineIo;
using Queeny.Registry.Protocol.Options;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.EngineIo;

[Trait("Category", "EngineIoHandshake")]
public sealed class EngineIoHandshakeTests
{
    private static JsonElement EngineIoFixture => HandshakeTestFixture.EngineIo;

    [Fact]
    public void ErrorTable_AndHttpErrorResponses_MatchNodeFixture()
    {
        var defaults = EngineIoFixture.GetProperty("defaults");
        var errorCodes = defaults.GetProperty("errorCodes");
        var errorMessages = defaults.GetProperty("errorMessages");

        var expectedCodes = new Dictionary<string, EngineIoErrorCode>(StringComparer.Ordinal)
        {
            ["UNKNOWN_TRANSPORT"] = EngineIoErrorCode.UnknownTransport,
            ["UNKNOWN_SID"] = EngineIoErrorCode.UnknownSid,
            ["BAD_HANDSHAKE_METHOD"] = EngineIoErrorCode.BadHandshakeMethod,
            ["BAD_REQUEST"] = EngineIoErrorCode.BadRequest,
            ["FORBIDDEN"] = EngineIoErrorCode.Forbidden,
            ["UNSUPPORTED_PROTOCOL_VERSION"] = EngineIoErrorCode.UnsupportedProtocolVersion,
        };

        Assert.Equal(6, Enum.GetValues<EngineIoErrorCode>().Length);
        foreach (var pair in expectedCodes)
        {
            Assert.Equal(errorCodes.GetProperty(pair.Key).GetInt32(), (int)pair.Value);
            var message = errorMessages.GetProperty(((int)pair.Value).ToString()).GetString()!;
            Assert.Equal(message, EngineIoErrors.GetMessage(pair.Value));
            Assert.Equal(pair.Value == EngineIoErrorCode.Forbidden ? 403 : 400, EngineIoErrors.GetHttpStatusCode(pair.Value));

            var error = EngineIoHandshakeError.Create(pair.Value);
            Assert.Equal(pair.Value, error.Code);
            Assert.Equal((int)pair.Value, error.CodeValue);
            Assert.Equal(message, error.Message);
            Assert.Equal(message, error.ResponseMessage);
            Assert.Equal(pair.Value == EngineIoErrorCode.Forbidden ? 403 : 400, error.HttpStatusCode);

            var response = EngineIoErrorResponses.CreateHttpResponse(error);
            Assert.Equal(pair.Value == EngineIoErrorCode.Forbidden ? 403 : 400, response.StatusCode);
            Assert.Equal("application/json", response.ContentType);
            Assert.Equal("application/json", response.Headers["Content-Type"]);
            Assert.Single(response.Headers);
            Assert.Equal(
                $"{{\"code\":{(int)pair.Value},\"message\":\"{message}\"}}",
                Encoding.UTF8.GetString(response.Body));
        }
    }

    [Fact]
    public void UpgradeErrorResponses_MatchNodeAbortUpgradeFormat()
    {
        // Node engine.io server.js abortUpgrade(): HTTP/1.1 400, Connection: close,
        // Content-type: text/html, Content-Length: byteLength(message), body is the message text.
        foreach (var code in Enum.GetValues<EngineIoErrorCode>())
        {
            var error = EngineIoHandshakeError.Create(code);
            var message = EngineIoErrors.GetMessage(code);
            var response = EngineIoErrorResponses.CreateResponse(error, isUpgrade: true);

            Assert.Equal(400, response.StatusCode);
            Assert.Equal("text/html", response.ContentType);
            Assert.Equal("text/html", response.Headers["Content-Type"]);
            Assert.Equal("close", response.Headers["Connection"]);
            Assert.Equal(Encoding.UTF8.GetByteCount(message).ToString(), response.Headers["Content-Length"]);
            Assert.Equal(message, Encoding.UTF8.GetString(response.Body));
        }

        var forbidden = EngineIoHandshakeError.Forbidden("denied");
        var denied = EngineIoErrorResponses.CreateUpgradeRejectionResponse(forbidden);
        Assert.Equal("denied", Encoding.UTF8.GetString(denied.Body));
        Assert.Equal("6", denied.Headers["Content-Length"]);
    }

    [Fact]
    public void ForbiddenCustomContextMessage_UsesCustomMessageForResponsesButStandardEventMessage()
    {
        var error = EngineIoHandshakeError.Forbidden("denied by policy");

        Assert.Equal(EngineIoErrorCode.Forbidden, error.Code);
        Assert.Equal("Forbidden", error.Message);
        Assert.Equal("denied by policy", error.ContextMessage);
        Assert.Equal("denied by policy", error.ResponseMessage);
        Assert.Equal(403, error.HttpStatusCode);

        var response = EngineIoErrorResponses.CreateHttpResponse(error);
        Assert.Equal(403, response.StatusCode);
        Assert.Equal("{\"code\":4,\"message\":\"denied by policy\"}", Encoding.UTF8.GetString(response.Body));

        var defaultForbidden = EngineIoHandshakeError.Forbidden();
        Assert.Equal("Forbidden", defaultForbidden.ResponseMessage);
        Assert.Equal(
            "{\"code\":4,\"message\":\"Forbidden\"}",
            Encoding.UTF8.GetString(EngineIoErrorResponses.CreateHttpResponse(defaultForbidden).Body));
    }

    [Theory]
    [InlineData("GET", "EIO=4&transport=polling", false, null)]
    [InlineData("GET", "", false, EngineIoErrorCode.UnknownTransport)]
    [InlineData("GET", "EIO=4", false, EngineIoErrorCode.UnknownTransport)]
    [InlineData("GET", "EIO=4&transport=foo", false, EngineIoErrorCode.UnknownTransport)]
    [InlineData("GET", "EIO=4&transport=webtransport", false, EngineIoErrorCode.UnknownTransport)]
    [InlineData("GET", "EIO=4&transport=Polling", false, EngineIoErrorCode.UnknownTransport)]
    [InlineData("GET", "EIO=3&transport=polling", false, EngineIoErrorCode.UnsupportedProtocolVersion)]
    [InlineData("GET", "transport=polling", false, EngineIoErrorCode.UnsupportedProtocolVersion)]
    [InlineData("GET", "EIO=4.1&transport=polling", false, EngineIoErrorCode.UnsupportedProtocolVersion)]
    [InlineData("POST", "EIO=4&transport=polling", false, EngineIoErrorCode.BadHandshakeMethod)]
    [InlineData("PUT", "EIO=4&transport=polling", false, EngineIoErrorCode.BadHandshakeMethod)]
    [InlineData("get", "EIO=4&transport=polling", false, EngineIoErrorCode.BadHandshakeMethod)]
    [InlineData("OPTIONS", "EIO=4&transport=polling", false, EngineIoErrorCode.BadHandshakeMethod)]
    [InlineData("GET", "EIO=4&transport=websocket", false, EngineIoErrorCode.BadRequest)]
    [InlineData("GET", "EIO=4&transport=websocket", true, null)]
    [InlineData("GET", "EIO=3&transport=websocket", true, EngineIoErrorCode.UnsupportedProtocolVersion)]
    [InlineData("GET", "EIO=4&transport=polling&sid=missing", false, EngineIoErrorCode.UnknownSid)]
    [InlineData("GET", "EIO=4&transport=polling&sid=", false, null)]
    [InlineData("GET", "EIO=3&transport=polling&sid=missing", false, EngineIoErrorCode.UnknownSid)]
    [InlineData("GET", "sid=missing", false, EngineIoErrorCode.UnknownTransport)]
    [InlineData("GET", "EIO=4&transport=polling&sid=known", false, null)]
    [InlineData("GET", "EIO=4&transport=websocket&sid=known", false, EngineIoErrorCode.BadRequest)]
    [InlineData("GET", "EIO=3&transport=polling&sid=known", false, EngineIoErrorCode.BadRequest)]
    [InlineData("POST", "EIO=4&transport=polling&sid=known", false, null)]
    [InlineData("GET", "EIO=4&transport=websocket&sid=known", true, null)]
    [InlineData("GET", "EIO=4&transport=websocket&sid=missing", true, EngineIoErrorCode.UnknownSid)]
    public void ValidationTable_MatchesNodeVerifyAndHandshakeRules(
        string method,
        string queryString,
        bool isUpgrade,
        EngineIoErrorCode? expectedError)
    {
        var options = new SocketIoServerOptions();
        var validator = new EngineIoHandshakeValidator(options);
        var request = HandshakeTestRequests.Create(method: method, queryString: "?" + queryString);
        EngineIoHandshakeSession? Lookup(string sid) =>
            sid == "known" ? new EngineIoHandshakeSession("known", "polling", 4) : null;

        var result = validator.Validate(request, isUpgrade, Lookup);

        if (expectedError is null)
        {
            Assert.True(result.IsValid, $"{method} {queryString} upgrade={isUpgrade} should be valid: {result.Error?.Message}");
            Assert.Null(result.Error);
            var expectedTransport = queryString
                .Split('&')
                .Where(part => part.StartsWith("transport=", StringComparison.Ordinal))
                .Select(part => part["transport=".Length..])
                .Single();
            Assert.Equal(expectedTransport, result.Transport);
            Assert.Equal(4, result.Protocol);
            Assert.Equal(isUpgrade, result.IsUpgrade);
            return;
        }

        Assert.False(result.IsValid);
        var error = Assert.IsType<EngineIoHandshakeError>(result.Error);
        Assert.Equal(expectedError.Value, error.Code);
        Assert.Equal(EngineIoErrors.GetMessage(expectedError.Value), error.Message);
        Assert.Equal(error.HttpStatusCode, EngineIoErrorResponses.CreateHttpResponse(error).StatusCode);

        var response = EngineIoErrorResponses.CreateHttpResponse(error);
        Assert.Equal(expectedError.Value == EngineIoErrorCode.Forbidden ? 403 : 400, response.StatusCode);
        Assert.Equal("application/json", response.ContentType);
        Assert.Equal("application/json", response.Headers["Content-Type"]);
        Assert.Equal(
            $"{{\"code\":{(int)expectedError.Value},\"message\":\"{EngineIoErrors.GetMessage(expectedError.Value)}\"}}",
            Encoding.UTF8.GetString(response.Body));
    }

    [Fact]
    public void Validation_QueryStringAndQueryDictionaryAreEquivalent()
    {
        var options = new SocketIoServerOptions();
        var validator = new EngineIoHandshakeValidator(options);

        var fromQueryString = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling&q=1"));
        var fromDictionary = validator.Validate(
            HandshakeTestRequests.Create(query: HandshakeTestRequests.Query(("EIO", "4"), ("transport", "polling"), ("q", "1"))));

        Assert.True(fromQueryString.IsValid);
        Assert.True(fromDictionary.IsValid);
        Assert.Equal(fromQueryString.Query["EIO"], fromDictionary.Query["EIO"]);
        Assert.Equal(fromQueryString.Query["transport"], fromDictionary.Query["transport"]);
        Assert.Equal("1", fromQueryString.Query["q"]);
        Assert.Equal("1", fromDictionary.Query["q"]);
    }

    [Fact]
    public void Validation_InvalidOriginHeader_ReturnsBadRequestInvalidOrigin()
    {
        var validator = new EngineIoHandshakeValidator(new SocketIoServerOptions());
        var invalid = validator.Validate(HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "bad\norigin"))));

        Assert.False(invalid.IsValid);
        Assert.Equal(EngineIoErrorCode.BadRequest, invalid.Error!.Code);
        Assert.Equal("INVALID_ORIGIN", invalid.Error.ContextName);
        Assert.Equal("bad\norigin", invalid.Error.Context["origin"]);

        // Node validHdrChars allows HTAB (9), visible ASCII 32-126 and obs-text 128-255.
        var valid = validator.Validate(HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=polling",
            headers: HandshakeTestRequests.Headers(("Origin", "https://ok\t.example/\u00e9"))));
        Assert.True(valid.IsValid);
    }

    [Fact]
    public void Validation_AllowRequestDenial_ReturnsForbiddenWithCustomMessageAnd403()
    {
        var options = new SocketIoServerOptions();
        var validator = new EngineIoHandshakeValidator(options);
        var allowCalls = 0;
        var request = HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling");

        var denied = validator.Validate(
            request,
            isUpgrade: false,
            sessionLookup: null,
            allowRequest: _ =>
            {
                allowCalls++;
                return EngineIoHandshakeError.Forbidden("denied by policy");
            });

        Assert.Equal(1, allowCalls);
        Assert.False(denied.IsValid);
        Assert.Equal(EngineIoErrorCode.Forbidden, denied.Error!.Code);
        Assert.Equal("Forbidden", denied.Error.Message);
        Assert.Equal("denied by policy", denied.Error.ResponseMessage);
        Assert.Equal("denied by policy", denied.Error.ContextMessage);
        var response = EngineIoErrorResponses.CreateHttpResponse(denied.Error);
        Assert.Equal(403, response.StatusCode);
        Assert.Equal("{\"code\":4,\"message\":\"denied by policy\"}", Encoding.UTF8.GetString(response.Body));

        // allowRequest is only consulted for new handshakes that already passed verify checks.
        allowCalls = 0;
        var existing = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling&sid=known"),
            isUpgrade: false,
            sessionLookup: sid => sid == "known" ? new EngineIoHandshakeSession(sid, "polling", 4) : null,
            allowRequest: _ =>
            {
                allowCalls++;
                return EngineIoHandshakeError.Forbidden("should not be called");
            });
        Assert.True(existing.IsValid);
        Assert.Equal(0, allowCalls);

        var badMethod = validator.Validate(
            HandshakeTestRequests.Create(method: "POST", queryString: "?EIO=4&transport=polling"),
            isUpgrade: false,
            sessionLookup: null,
            allowRequest: _ =>
            {
                allowCalls++;
                return EngineIoHandshakeError.Forbidden("should not be called");
            });
        Assert.Equal(EngineIoErrorCode.BadHandshakeMethod, badMethod.Error!.Code);
        Assert.Equal(0, allowCalls);
    }

    [Fact]
    public void Validation_ErrorContextsMatchNodeVerifyOrderAndFields()
    {
        var validator = new EngineIoHandshakeValidator(new SocketIoServerOptions());

        var unknownTransport = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=foo"));
        Assert.Equal("foo", unknownTransport.Error!.Context["transport"]);

        var badMethod = validator.Validate(
            HandshakeTestRequests.Create(method: "POST", queryString: "?EIO=4&transport=polling"));
        Assert.Equal("POST", badMethod.Error!.Context["method"]);

        var websocketHandshake = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=websocket"));
        Assert.Equal("TRANSPORT_HANDSHAKE_ERROR", websocketHandshake.Error!.ContextName);

        var unknownSid = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling&sid=missing"));
        Assert.Equal("missing", unknownSid.Error!.Context["sid"]);

        var unsupported = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=3&transport=polling"));
        Assert.Equal(3, unsupported.Error!.Context["protocol"]);

        var transportMismatch = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=websocket&sid=known"),
            isUpgrade: false,
            sessionLookup: sid => new EngineIoHandshakeSession(sid, "polling", 4));
        Assert.Equal(EngineIoErrorCode.BadRequest, transportMismatch.Error!.Code);
        Assert.Equal("TRANSPORT_MISMATCH", transportMismatch.Error.ContextName);
        Assert.Equal("websocket", transportMismatch.Error.Context["transport"]);
        Assert.Equal("polling", transportMismatch.Error.Context["previousTransport"]);

        var protocolMismatch = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=3&transport=polling&sid=known"),
            isUpgrade: false,
            sessionLookup: sid => new EngineIoHandshakeSession(sid, "polling", 4));
        Assert.Equal(EngineIoErrorCode.BadRequest, protocolMismatch.Error!.Code);
        Assert.Equal("PROTOCOL_MISMATCH", protocolMismatch.Error.ContextName);
        Assert.Equal(3, protocolMismatch.Error.Context["protocol"]);
        Assert.Equal(4, protocolMismatch.Error.Context["previousProtocol"]);
    }

    [Fact]
    public void Validation_ValidHandshakeAndExistingSession_ExposesResolvedFields()
    {
        var validator = new EngineIoHandshakeValidator(new SocketIoServerOptions());

        var handshake = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling&q=1"));
        Assert.True(handshake.IsValid);
        Assert.True(handshake.IsHandshake);
        Assert.False(handshake.HasSid);
        Assert.Null(handshake.Sid);
        Assert.Null(handshake.ExistingSession);
        Assert.Equal("polling", handshake.Transport);
        Assert.Equal(4, handshake.Protocol);
        Assert.Equal("1", handshake.Query["q"]);

        var session = new EngineIoHandshakeSession("known", "polling", 4);
        var existing = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling&sid=known"),
            isUpgrade: false,
            sessionLookup: sid => sid == "known" ? session : null);
        Assert.True(existing.IsValid);
        Assert.False(existing.IsHandshake);
        Assert.True(existing.HasSid);
        Assert.Equal("known", existing.Sid);
        Assert.Same(session, existing.ExistingSession);
        Assert.Equal("polling", existing.Transport);
    }

    [Fact]
    public void Validation_OptionsTransportsFilterAllowedTransports()
    {
        var options = new SocketIoServerOptions { Transports = new[] { "polling" } };
        var validator = new EngineIoHandshakeValidator(options);

        var websocket = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=websocket"),
            isUpgrade: true);
        Assert.False(websocket.IsValid);
        Assert.Equal(EngineIoErrorCode.UnknownTransport, websocket.Error!.Code);
        Assert.Equal("websocket", websocket.Error.Context["transport"]);

        var polling = validator.Validate(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling"));
        Assert.True(polling.IsValid);
    }

    [Fact]
    public void Validation_InvalidRequest_EmitsConnectionErrorEventAndDiagnostics()
    {
        var diagnostics = new RecordingDiagnostics();
        var options = new SocketIoServerOptions { Diagnostics = diagnostics };
        var validator = new EngineIoHandshakeValidator(options);
        var events = new List<EngineIoConnectionErrorEventArgs>();
        validator.ConnectionError += args => events.Add(args);

        var request = HandshakeTestRequests.Create(
            queryString: "?EIO=3&transport=polling",
            remoteAddress: "10.1.2.3");
        var result = validator.Validate(request);

        Assert.False(result.IsValid);
        var args = Assert.Single(events);
        Assert.Same(request, args.Request);
        Assert.Same(result.Error, args.Error);
        Assert.False(args.IsUpgrade);
        Assert.Equal(EngineIoErrorCode.UnsupportedProtocolVersion, args.Code);
        Assert.Equal(5, args.CodeValue);
        Assert.Equal("Unsupported protocol version", args.Message);
        Assert.Equal(400, args.HttpStatusCode);

        var diagnostic = Assert.Single(diagnostics.ConnectionErrors);
        Assert.Equal(("10.1.2.3", 5, "Unsupported protocol version"), diagnostic);

        events.Clear();
        diagnostics.ConnectionErrors.Clear();
        var valid = validator.Validate(HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling"));
        Assert.True(valid.IsValid);
        Assert.Empty(events);
        Assert.Empty(diagnostics.ConnectionErrors);

        var upgradeRequest = HandshakeTestRequests.Create(
            queryString: "?EIO=4&transport=websocket&sid=missing",
            remoteAddress: "10.1.2.4");
        var upgrade = validator.Validate(upgradeRequest, isUpgrade: true);
        Assert.False(upgrade.IsValid);
        var upgradeArgs = Assert.Single(events);
        Assert.True(upgradeArgs.IsUpgrade);
        Assert.Equal(EngineIoErrorCode.UnknownSid, upgradeArgs.Code);
        Assert.Equal(("10.1.2.4", 1, "Session ID unknown"), Assert.Single(diagnostics.ConnectionErrors));
    }

    [Fact]
    public void QueryParser_ImplementsNodeUrlSearchParamsSemantics()
    {
        var parsed = EngineIoRequestQuery.ParseQueryString(
            "?EIO=4&transport=polling&sid=a%2Fb%2Bc&flag&dup=1&dup=2&empty=&plus=a+b&eio=lower&&");

        Assert.Equal(8, parsed.Count);
        Assert.Equal("4", parsed["EIO"]);
        Assert.Equal("polling", parsed["transport"]);
        Assert.Equal("a/b+c", parsed["sid"]);
        Assert.Equal(string.Empty, parsed["flag"]);
        Assert.Equal("2", parsed["dup"]);
        Assert.Equal(string.Empty, parsed["empty"]);
        Assert.Equal("a b", parsed["plus"]);
        Assert.Equal("lower", parsed["eio"]);

        Assert.Equal("4", EngineIoRequestQuery.ParseQueryString("EIO=4&transport=polling")["EIO"]);
        Assert.Equal("b=c", EngineIoRequestQuery.ParseQueryString("a=b=c")["a"]);
        Assert.Equal("1;b=2", EngineIoRequestQuery.ParseQueryString("a=1;b=2")["a"]);
        Assert.Equal("x", EngineIoRequestQuery.ParseQueryString("=x&k=")[""]);
        Assert.Equal(string.Empty, EngineIoRequestQuery.ParseQueryString("=x&k=")["k"]);
        Assert.Empty(EngineIoRequestQuery.ParseQueryString(null));
        Assert.Empty(EngineIoRequestQuery.ParseQueryString(string.Empty));
        Assert.Empty(EngineIoRequestQuery.ParseQueryString("?"));
    }

    [Fact]
    public void QueryParser_GetQueryMergesQueryStringAndQueryDictionary()
    {
        var fromString = EngineIoRequestQuery.GetQuery(
            HandshakeTestRequests.Create(queryString: "?EIO=4&transport=polling"));
        Assert.Equal("4", fromString["EIO"]);
        Assert.Equal("polling", fromString["transport"]);

        var fromDictionary = EngineIoRequestQuery.GetQuery(
            HandshakeTestRequests.Create(query: HandshakeTestRequests.Query(("EIO", "4"), ("transport", "polling"))));
        Assert.Equal("4", fromDictionary["EIO"]);
        Assert.Equal("polling", fromDictionary["transport"]);

        var merged = EngineIoRequestQuery.GetQuery(
            HandshakeTestRequests.Create(
                queryString: "?EIO=4",
                query: HandshakeTestRequests.Query(("transport", "polling"), ("EIO", "3"))));
        Assert.Equal("4", merged["EIO"]);
        Assert.Equal("polling", merged["transport"]);
    }

    [Fact]
    public void SidGenerator_ProducesNodeShapeAndIsUniqueUnderParallelGeneration()
    {
        Assert.Equal(20, EngineIoSidGenerator.EncodedLength);
        Assert.Equal(15, EngineIoSidGenerator.ByteCount);

        var ids = new System.Collections.Concurrent.ConcurrentDictionary<string, byte>(StringComparer.Ordinal);
        Parallel.For(0, 5000, new ParallelOptions { MaxDegreeOfParallelism = 8 }, _ =>
        {
            var id = EngineIoSidGenerator.GenerateId();
            Assert.Equal(EngineIoSidGenerator.EncodedLength, id.Length);
            Assert.Matches("^[A-Za-z0-9_-]{20}$", id);
            Assert.True(ids.TryAdd(id, 0), "Generated duplicate sid: " + id);
        });

        Assert.Equal(5000, ids.Count);
    }

    [Fact]
    public void SidGenerator_GenerateUniqueIdRetriesCollisionsAndFailsBounded()
    {
        var attempts = 0;
        var id = EngineIoSidGenerator.GenerateUniqueId(_ => Interlocked.Increment(ref attempts) <= 2);
        Assert.Equal(3, attempts);
        Assert.Equal(20, id.Length);

        var alwaysCollisionAttempts = 0;
        var ex = Assert.Throws<InvalidOperationException>(() =>
            EngineIoSidGenerator.GenerateUniqueId(_ =>
            {
                alwaysCollisionAttempts++;
                return true;
            }));
        Assert.Contains("unique", ex.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal(100, alwaysCollisionAttempts);

        var freeAttempts = 0;
        var free = EngineIoSidGenerator.GenerateUniqueId(_ =>
        {
            freeAttempts++;
            return false;
        });
        Assert.Equal(1, freeAttempts);
        Assert.Equal(20, free.Length);
    }
}
