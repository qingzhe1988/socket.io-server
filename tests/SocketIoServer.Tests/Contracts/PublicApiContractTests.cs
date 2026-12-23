using System.Reflection;
using System.Text.Json.Nodes;
using SocketIo.Protocol.Abstractions;
using SocketIo.Protocol.Adapters;
using SocketIo.Protocol.Diagnostics;
using SocketIo.Protocol.EngineIo;
using SocketIo.Protocol.Options;
using SocketIo.Protocol.SocketIo;
using Xunit;

namespace SocketIo.Protocol.Tests.Contracts;

[Trait("Category", "Options")]
[Trait("Category", "Contracts")]
public sealed class PublicApiContractTests
{
    [Fact]
    public void PublicApiSnapshot_OptionsDeclareExactTypesAndDefaultValues()
    {
        AssertProperty(typeof(SocketIoServerOptions), "Path", typeof(string));
        AssertProperty(typeof(SocketIoServerOptions), "AddTrailingSlash", typeof(bool));
        AssertProperty(typeof(SocketIoServerOptions), "Transports", typeof(IReadOnlyList<string>));
        AssertProperty(typeof(SocketIoServerOptions), "AllowUpgrades", typeof(bool));
        AssertProperty(typeof(SocketIoServerOptions), "MaxHttpBufferSize", typeof(long?));
        AssertProperty(typeof(SocketIoServerOptions), "PingInterval", typeof(int));
        AssertProperty(typeof(SocketIoServerOptions), "PingTimeout", typeof(int));
        AssertProperty(typeof(SocketIoServerOptions), "UpgradeTimeout", typeof(int));
        AssertProperty(typeof(SocketIoServerOptions), "ConnectTimeout", typeof(int));
        AssertProperty(typeof(SocketIoServerOptions), "HttpCompression", typeof(bool));
        AssertProperty(typeof(SocketIoServerOptions), "PerMessageDeflate", typeof(bool));
        AssertProperty(typeof(SocketIoServerOptions), "AllowRequest", typeof(Func<EngineIoHttpRequest, EngineIoHandshakeError?>));
        AssertProperty(typeof(SocketIoServerOptions), "AllowRequestAsync", typeof(Func<EngineIoHttpRequest, CancellationToken, ValueTask<EngineIoHandshakeError?>>));
        AssertProperty(typeof(SocketIoServerOptions), "InitialPacket", typeof(string));
        AssertProperty(typeof(SocketIoServerOptions), "ConnectionStateRecovery", typeof(ConnectionStateRecoveryOptions));
        AssertProperty(typeof(SocketIoServerOptions), "Cookie", typeof(bool));
        AssertProperty(typeof(SocketIoServerOptions), "ServeClient", typeof(bool));
        AssertProperty(typeof(SocketIoServerOptions), "Cors", typeof(SocketIoCorsOptions));
        AssertProperty(typeof(SocketIoServerOptions), "AdapterFactory", typeof(Func<SocketIoNamespace, IAdapter>));
        AssertProperty(typeof(SocketIoServerOptions), "HttpRequestBodyTimeout", typeof(int));
        AssertProperty(typeof(SocketIoServerOptions), "MaxBufferedChunks", typeof(int));
        AssertProperty(typeof(SocketIoServerOptions), "TimeProvider", typeof(TimeProvider));
        AssertProperty(typeof(SocketIoServerOptions), "Diagnostics", typeof(ISocketIoDiagnostics));
        AssertProperty(typeof(SocketIoServerOptions), "NormalizedPath", typeof(string));
        AssertMethod(typeof(SocketIoServerOptions), "Validate", typeof(SocketIoServerOptions), Type.EmptyTypes);

        AssertProperty(typeof(ConnectionStateRecoveryOptions), "MaxDisconnectionDuration", typeof(int));
        AssertProperty(typeof(ConnectionStateRecoveryOptions), "SkipMiddlewares", typeof(bool));
        AssertProperty(typeof(ConnectionStateRecoveryOptions), "MaxRetainedPackets", typeof(int));
        AssertProperty(typeof(ConnectionStateRecoveryOptions), "MaxRetainedBytes", typeof(long));
        AssertProperty(typeof(ConnectionStateRecoveryOptions), "MaxRetainedSessions", typeof(int));

        AssertProperty(typeof(SocketIoCorsOptions), "Origin", typeof(object));
        AssertProperty(typeof(SocketIoCorsOptions), "Methods", typeof(IReadOnlyList<string>));
        AssertProperty(typeof(SocketIoCorsOptions), "AllowedHeaders", typeof(IReadOnlyList<string>));
        AssertProperty(typeof(SocketIoCorsOptions), "Credentials", typeof(bool));
        AssertProperty(typeof(SocketIoCorsOptions), "IsEnabled", typeof(bool));
        AssertMethod(typeof(SocketIoCorsOptions), "Validate", typeof(SocketIoCorsOptions), Type.EmptyTypes);
    }

    [Fact]
    public void PublicApiSnapshot_EventContextsMiddlewareAndDelegatesMatchContract()
    {
        Assert.True(typeof(Exception).IsAssignableFrom(typeof(SocketIoMiddlewareException)));
        AssertProperty(typeof(SocketIoMiddlewareException), "Data", typeof(JsonNode));
        AssertConstructor(typeof(SocketIoMiddlewareException), typeof(string));
        AssertConstructor(typeof(SocketIoMiddlewareException), typeof(string), typeof(JsonNode));
        AssertConstructor(typeof(SocketIoMiddlewareException), typeof(string), typeof(JsonNode), typeof(Exception));

        AssertProperty(typeof(SocketIoEventContext), "EventName", typeof(string));
        AssertProperty(typeof(SocketIoEventContext), "Args", typeof(object?[]));
        AssertProperty(typeof(SocketIoEventContext), "Ack", typeof(Func<object?[], Task>));
        AssertConstructor(typeof(SocketIoEventContext), typeof(string), typeof(object?[]), typeof(Func<object?[], Task>));

        AssertProperty(typeof(ServerSideEventContext), "EventName", typeof(string));
        AssertProperty(typeof(ServerSideEventContext), "Args", typeof(object?[]));
        AssertProperty(typeof(ServerSideEventContext), "Ack", typeof(Func<object?[], Task>));
        AssertConstructor(typeof(ServerSideEventContext), typeof(string), typeof(object?[]), typeof(Func<object?[], Task>));

        AssertDelegate(typeof(SocketIoEventHandler), typeof(Task), typeof(SocketIoEventContext));
        AssertDelegate(typeof(ServerSideEventHandler), typeof(Task), typeof(ServerSideEventContext));
        AssertDelegate(typeof(SocketIoMiddlewareNext), typeof(Task), typeof(SocketIoMiddlewareException));
        AssertDelegate(typeof(SocketIoMiddleware), typeof(Task), typeof(SocketIoSocket), typeof(SocketIoMiddlewareNext));
        AssertDelegate(typeof(SocketIoConnectionEventHandler), typeof(Task), typeof(SocketIoSocket));
        AssertDelegate(typeof(EngineIoMiddlewareNext), typeof(Task), typeof(EngineIoHandshakeError));
        AssertDelegate(typeof(EngineIoMiddleware), typeof(Task), typeof(EngineIoHttpRequest), typeof(EngineIoMiddlewareNext));
    }

    [Fact]
    public void PublicApiSnapshot_HandshakeAckAndRemoteSocketTypesMatchContract()
    {
        AssertProperty(typeof(SocketIoHandshake), "Auth", typeof(JsonObject));
        AssertProperty(typeof(SocketIoHandshake), "Headers", typeof(IReadOnlyDictionary<string, string>));
        AssertProperty(typeof(SocketIoHandshake), "Query", typeof(IReadOnlyDictionary<string, string>));
        AssertProperty(typeof(SocketIoHandshake), "Address", typeof(string));
        AssertProperty(typeof(SocketIoHandshake), "Issued", typeof(long));
        AssertProperty(typeof(SocketIoHandshake), "Url", typeof(string));
        AssertProperty(typeof(SocketIoHandshake), "Secure", typeof(bool));
        AssertProperty(typeof(SocketIoHandshake), "Xdomain", typeof(bool));

        AssertProperty(typeof(SocketIoAckResult), "Args", typeof(IReadOnlyList<object?>));
        AssertProperty(typeof(SocketIoAckResult), "TimedOut", typeof(bool));
        AssertProperty(typeof(SocketIoAckResult), "Error", typeof(string));
        AssertProperty(typeof(SocketIoAckResult), "IsSuccess", typeof(bool));
        AssertMethod(typeof(SocketIoAckResult), "FromArgs", typeof(SocketIoAckResult), typeof(IEnumerable<object?>));
        AssertMethod(typeof(SocketIoAckResult), "Timeout", typeof(SocketIoAckResult), typeof(string));
        AssertMethod(typeof(SocketIoAckResult), "Failure", typeof(SocketIoAckResult), typeof(string));

        AssertProperty(typeof(SocketIoBroadcastAckResult), "Responses", typeof(IReadOnlyList<object?[]>));
        AssertProperty(typeof(SocketIoBroadcastAckResult), "ResponseCount", typeof(int));
        AssertProperty(typeof(SocketIoBroadcastAckResult), "TimedOut", typeof(bool));
        AssertProperty(typeof(SocketIoBroadcastAckResult), "Error", typeof(string));
        AssertProperty(typeof(SocketIoBroadcastAckResult), "IsSuccess", typeof(bool));
        AssertMethod(typeof(SocketIoBroadcastAckResult), "FromResponses", typeof(SocketIoBroadcastAckResult), typeof(IEnumerable<object?[]>));
        AssertMethod(typeof(SocketIoBroadcastAckResult), "Timeout", typeof(SocketIoBroadcastAckResult), typeof(IEnumerable<object?[]>), typeof(string));

        AssertProperty(typeof(ISocketIoRemoteSocket), "Id", typeof(string));
        AssertProperty(typeof(ISocketIoRemoteSocket), "Handshake", typeof(SocketIoHandshake));
        AssertProperty(typeof(ISocketIoRemoteSocket), "Rooms", typeof(IReadOnlySet<string>));
        AssertProperty(typeof(ISocketIoRemoteSocket), "Data", typeof(JsonObject));
        AssertProperty(typeof(ISocketIoRemoteSocket), "IsLocal", typeof(bool));
        AssertMethod(typeof(ISocketIoRemoteSocket), "DisconnectAsync", typeof(Task), typeof(bool), typeof(CancellationToken));

        AssertProperty(typeof(ISocketIoConnection), "RemoteAddress", typeof(string));
        AssertEvent(typeof(ISocketIoConnection), "Packet", typeof(Action<EngineIoPacket>));
    }

    [Fact]
    public void PublicApiSnapshot_EngineTransportAbstractionsMatchContract()
    {
        AssertProperty(typeof(EngineIoHttpRequest), "Method", typeof(string));
        AssertProperty(typeof(EngineIoHttpRequest), "Path", typeof(string));
        AssertProperty(typeof(EngineIoHttpRequest), "QueryString", typeof(string));
        AssertProperty(typeof(EngineIoHttpRequest), "Url", typeof(string));
        AssertProperty(typeof(EngineIoHttpRequest), "Query", typeof(IReadOnlyDictionary<string, string>));
        AssertProperty(typeof(EngineIoHttpRequest), "Headers", typeof(IReadOnlyDictionary<string, string>));
        AssertProperty(typeof(EngineIoHttpRequest), "Body", typeof(Stream));
        AssertProperty(typeof(EngineIoHttpRequest), "ContentLength", typeof(long?));
        AssertProperty(typeof(EngineIoHttpRequest), "RemoteAddress", typeof(string));
        AssertProperty(typeof(EngineIoHttpRequest), "Secure", typeof(bool));
        AssertProperty(typeof(EngineIoHttpRequest), "RequestAborted", typeof(CancellationToken));

        AssertProperty(typeof(EngineIoHttpResponse), "StatusCode", typeof(int));
        AssertProperty(typeof(EngineIoHttpResponse), "Headers", typeof(Dictionary<string, string>));
        AssertProperty(typeof(EngineIoHttpResponse), "Body", typeof(byte[]));
        AssertProperty(typeof(EngineIoHttpResponse), "ContentType", typeof(string));

        AssertProperty(typeof(EngineIoWebSocketMessage), "Type", typeof(EngineIoWebSocketMessageType));
        AssertProperty(typeof(EngineIoWebSocketMessage), "Text", typeof(string));
        AssertProperty(typeof(EngineIoWebSocketMessage), "Data", typeof(byte[]));
        AssertProperty(typeof(EngineIoWebSocketMessage), "CloseStatus", typeof(int?));
        AssertProperty(typeof(EngineIoWebSocketMessage), "CloseReason", typeof(string));
        Assert.True(Enum.TryParse<EngineIoWebSocketMessageType>("Text", out _));
        Assert.True(Enum.TryParse<EngineIoWebSocketMessageType>("Binary", out _));
        Assert.True(Enum.TryParse<EngineIoWebSocketMessageType>("Close", out _));

        AssertProperty(typeof(IEngineIoWebSocket), "IsOpen", typeof(bool));
        AssertMethod(typeof(IEngineIoWebSocket), "ReceiveAsync", typeof(Task<EngineIoWebSocketMessage?>), typeof(CancellationToken));
        AssertMethod(typeof(IEngineIoWebSocket), "SendTextAsync", typeof(Task), typeof(string), typeof(CancellationToken));
        AssertMethod(typeof(IEngineIoWebSocket), "SendBinaryAsync", typeof(Task), typeof(ReadOnlyMemory<byte>), typeof(CancellationToken));
        AssertMethod(typeof(IEngineIoWebSocket), "CloseAsync", typeof(Task), typeof(int), typeof(string), typeof(CancellationToken));
    }

    [Fact]
    public void PublicApiSnapshot_SocketNamespaceBroadcastContractsMatchContract()
    {
        AssertProperty(typeof(ISocketIoSocket), "Id", typeof(string));
        AssertProperty(typeof(ISocketIoSocket), "Handshake", typeof(SocketIoHandshake));
        AssertProperty(typeof(ISocketIoSocket), "Data", typeof(JsonObject), writable: true);
        AssertProperty(typeof(ISocketIoSocket), "Rooms", typeof(IReadOnlySet<string>));
        AssertProperty(typeof(ISocketIoSocket), "Connected", typeof(bool));
        AssertProperty(typeof(ISocketIoSocket), "Conn", typeof(ISocketIoConnection));

        AssertMethod(typeof(ISocketIoSocket), "Listeners", typeof(IReadOnlyList<SocketIoEventHandler>), typeof(string));
        AssertMethod(typeof(ISocketIoSocket), "ListenerCount", typeof(int), typeof(string));
        AssertMethod(typeof(ISocketIoSocket), "On", typeof(void), typeof(string), typeof(SocketIoEventHandler));
        AssertMethod(typeof(ISocketIoSocket), "Once", typeof(void), typeof(string), typeof(SocketIoEventHandler));
        AssertMethod(typeof(ISocketIoSocket), "Off", typeof(void), typeof(string), typeof(SocketIoEventHandler));
        AssertMethod(typeof(ISocketIoSocket), "RemoveAllListeners", typeof(void), typeof(string));
        AssertMethod(typeof(ISocketIoSocket), "OnAny", typeof(void), typeof(SocketIoEventHandler));
        AssertMethod(typeof(ISocketIoSocket), "EmitAsync", typeof(Task), typeof(string), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "SendAsync", typeof(Task), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "WriteAsync", typeof(Task), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "emitWithAck", typeof(Task<SocketIoAckResult>), typeof(string), typeof(object?[]), typeof(int), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "EmitWithAckAsync", typeof(Task<SocketIoAckResult>), typeof(string), typeof(object?[]), typeof(int), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "JoinAsync", typeof(Task), typeof(string), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "JoinAsync", typeof(Task), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "LeaveAsync", typeof(Task), typeof(string), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "LeaveAsync", typeof(Task), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoSocket), "DisconnectAsync", typeof(Task), typeof(bool), typeof(CancellationToken));

        AssertProperty(typeof(ISocketIoNamespace), "Name", typeof(string));
        AssertProperty(typeof(ISocketIoNamespace), "Adapter", typeof(IAdapter));
        AssertProperty(typeof(ISocketIoNamespace), "Sockets", typeof(IReadOnlyDictionary<string, SocketIoSocket>));
        AssertMethod(typeof(ISocketIoNamespace), "Use", typeof(void), typeof(SocketIoMiddleware));
        AssertMethod(typeof(ISocketIoNamespace), "OnConnection", typeof(void), typeof(SocketIoConnectionEventHandler));
        AssertMethod(typeof(ISocketIoNamespace), "To", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(ISocketIoNamespace), "In", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(ISocketIoNamespace), "Except", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(ISocketIoNamespace), "Local", typeof(IBroadcastOperator));
        AssertMethod(typeof(ISocketIoNamespace), "Timeout", typeof(IBroadcastOperator), typeof(int));
        AssertMethod(typeof(ISocketIoNamespace), "FetchSocketsAsync", typeof(Task<IReadOnlyList<ISocketIoRemoteSocket>>), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoNamespace), "FetchSocketsAsync", typeof(Task<IReadOnlyList<ISocketIoRemoteSocket>>), typeof(int), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoNamespace), "DisconnectSocketsAsync", typeof(Task), typeof(bool), typeof(CancellationToken));

        AssertMethod(typeof(IBroadcastOperator), "To", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(IBroadcastOperator), "In", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(IBroadcastOperator), "Except", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(IBroadcastOperator), "Local", typeof(IBroadcastOperator));
        AssertMethod(typeof(IBroadcastOperator), "Timeout", typeof(IBroadcastOperator), typeof(int));
        AssertMethod(typeof(IBroadcastOperator), "EmitAsync", typeof(Task<bool>), typeof(string), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(IBroadcastOperator), "EmitWithAckAsync", typeof(Task<SocketIoBroadcastAckResult>), typeof(string), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(IBroadcastOperator), "FetchSocketsAsync", typeof(Task<IReadOnlyList<ISocketIoRemoteSocket>>), typeof(CancellationToken));
        AssertMethod(typeof(IBroadcastOperator), "DisconnectSocketsAsync", typeof(Task), typeof(bool), typeof(CancellationToken));

        Assert.True(typeof(SocketIoSocket).IsClass);
        Assert.True(typeof(SocketIoNamespace).IsClass);
        Assert.True(typeof(BroadcastOperator).IsClass);
    }

    [Fact]
    public void PublicApiSnapshot_ServerContractExposesOnAliasAndTimeProviderSeams()
    {
        AssertProperty(typeof(ISocketIoServer), "Sockets", typeof(SocketIoNamespace));
        AssertProperty(typeof(ISocketIoServer), "Engine", typeof(IEngineIoServer));
        AssertProperty(typeof(ISocketIoServer), "TimeProvider", typeof(TimeProvider));
        AssertProperty(typeof(ISocketIoServer), "Diagnostics", typeof(ISocketIoDiagnostics));
        AssertMethod(typeof(ISocketIoServer), "Of", typeof(SocketIoNamespace), typeof(string));
        AssertMethod(typeof(ISocketIoServer), "Use", typeof(void), typeof(SocketIoMiddleware));
        AssertMethod(typeof(ISocketIoServer), "On", typeof(void), typeof(string), typeof(ServerSideEventHandler));
        AssertMethod(typeof(ISocketIoServer), "OnServerSideEvent", typeof(void), typeof(string), typeof(ServerSideEventHandler));
        AssertMethod(typeof(ISocketIoServer), "ServerSideEmitAsync", typeof(Task), typeof(string), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoServer), "ServerSideEmitWithAckAsync", typeof(Task<SocketIoServerSideEmitResult>), typeof(string), typeof(object?[]), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoServer), "ServerSideEmitWithAckAsync", typeof(Task<SocketIoServerSideEmitResult>), typeof(string), typeof(object?[]), typeof(int), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoServer), "To", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(ISocketIoServer), "In", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(ISocketIoServer), "Except", typeof(IBroadcastOperator), typeof(string));
        AssertMethod(typeof(ISocketIoServer), "Local", typeof(IBroadcastOperator));
        AssertMethod(typeof(ISocketIoServer), "Timeout", typeof(IBroadcastOperator), typeof(int));
        AssertMethod(typeof(ISocketIoServer), "FetchSocketsAsync", typeof(Task<IReadOnlyList<ISocketIoRemoteSocket>>), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoServer), "FetchSocketsAsync", typeof(Task<IReadOnlyList<ISocketIoRemoteSocket>>), typeof(int), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoServer), "DisconnectSocketsAsync", typeof(Task), typeof(bool), typeof(CancellationToken));
        AssertMethod(typeof(ISocketIoServer), "SetAdapter", typeof(void), typeof(Func<SocketIoNamespace, IAdapter>));
        AssertMethod(typeof(ISocketIoServer), "CloseAsync", typeof(Task), typeof(CancellationToken));

        AssertProperty(typeof(IEngineIoServer), "ClientsCount", typeof(int));
        AssertProperty(typeof(IEngineIoServer), "TimeProvider", typeof(TimeProvider));
        AssertMethod(typeof(IEngineIoServer), "ProcessHttpRequestAsync", typeof(Task<EngineIoHttpResponse>), typeof(EngineIoHttpRequest), typeof(CancellationToken));
        AssertMethod(typeof(IEngineIoServer), "ProcessWebSocketAsync", typeof(Task), typeof(EngineIoHttpRequest), typeof(IEngineIoWebSocket), typeof(CancellationToken));
        AssertMethod(typeof(IEngineIoServer), "CloseAsync", typeof(Task), typeof(CancellationToken));
    }

    [Fact]
    public void PublicApiSnapshot_AdapterContractMatchesScope()
    {
        AssertProperty(typeof(IAdapter), "Rooms", typeof(IReadOnlyDictionary<string, IReadOnlySet<string>>));
        AssertProperty(typeof(IAdapter), "Sids", typeof(IReadOnlyDictionary<string, IReadOnlySet<string>>));
        AssertProperty(typeof(IAdapter), "TimeProvider", typeof(TimeProvider));

        AssertMethod(typeof(IAdapter), "InitAsync", typeof(Task), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "CloseAsync", typeof(Task), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "AddAll", typeof(Task), typeof(string), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "Del", typeof(Task), typeof(string), typeof(string), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "DelAll", typeof(Task), typeof(string), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "Broadcast", typeof(Task), typeof(AdapterBroadcastPacket), typeof(BroadcastOptions), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "BroadcastWithAck", typeof(Task), typeof(AdapterBroadcastPacket), typeof(BroadcastOptions), typeof(Action<int>), typeof(Func<object?[], Task>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "Sockets", typeof(Task<IReadOnlySet<string>>), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "SocketRooms", typeof(Task<IReadOnlySet<string>?>), typeof(string), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "FetchSockets", typeof(Task<IReadOnlyList<SocketIoAdapterSocket>>), typeof(BroadcastOptions), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "AddSockets", typeof(Task), typeof(BroadcastOptions), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "DelSockets", typeof(Task), typeof(BroadcastOptions), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "DisconnectSockets", typeof(Task), typeof(BroadcastOptions), typeof(bool), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "ServerSideEmit", typeof(Task), typeof(ServerSideEmitPacket), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "ServerCountAsync", typeof(Task<int>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapter), "AllRooms", typeof(Task<IReadOnlySet<string>>), typeof(CancellationToken));

        AssertProperty(typeof(AdapterBroadcastPacket), "Type", typeof(SocketIoPacketType));
        AssertProperty(typeof(AdapterBroadcastPacket), "Namespace", typeof(string));
        AssertProperty(typeof(AdapterBroadcastPacket), "Data", typeof(object?[]));
        AssertProperty(typeof(AdapterBroadcastPacket), "Id", typeof(int?));

        AssertProperty(typeof(BroadcastOptions), "Rooms", typeof(IReadOnlySet<string>));
        AssertProperty(typeof(BroadcastOptions), "Except", typeof(IReadOnlySet<string>));
        AssertProperty(typeof(BroadcastOptions), "Flags", typeof(BroadcastFlags));
        AssertProperty(typeof(BroadcastOptions), "IsLocal", typeof(bool));
        AssertProperty(typeof(BroadcastOptions), "IsVolatile", typeof(bool));
        AssertProperty(typeof(BroadcastOptions), "TimeoutMs", typeof(int?));

        AssertProperty(typeof(BroadcastFlags), "Volatile", typeof(bool));
        AssertProperty(typeof(BroadcastFlags), "Compress", typeof(bool));
        AssertProperty(typeof(BroadcastFlags), "Local", typeof(bool));
        AssertProperty(typeof(BroadcastFlags), "Broadcast", typeof(bool));
        AssertProperty(typeof(BroadcastFlags), "Binary", typeof(bool));
        AssertProperty(typeof(BroadcastFlags), "Timeout", typeof(int?));

        AssertProperty(typeof(SocketIoAdapterSocket), "Id", typeof(string));
        AssertProperty(typeof(SocketIoAdapterSocket), "Handshake", typeof(SocketIoHandshake));
        AssertProperty(typeof(SocketIoAdapterSocket), "Rooms", typeof(IReadOnlySet<string>));
        AssertProperty(typeof(SocketIoAdapterSocket), "Data", typeof(JsonObject));
        AssertProperty(typeof(SocketIoAdapterSocket), "IsLocal", typeof(bool));

        AssertProperty(typeof(ServerSideEmitPacket), "EventName", typeof(string));
        AssertProperty(typeof(ServerSideEmitPacket), "Args", typeof(object?[]));
        AssertProperty(typeof(ServerSideEmitPacket), "Ack", typeof(Func<SocketIoServerSideEmitResult, Task>));
        AssertProperty(typeof(ServerSideEmitPacket), "ExpectsAck", typeof(bool));

        AssertProperty(typeof(SocketIoServerSideEmitResult), "Responses", typeof(IReadOnlyList<object?>));
        AssertProperty(typeof(SocketIoServerSideEmitResult), "Error", typeof(string));
        AssertProperty(typeof(SocketIoServerSideEmitResult), "IsSuccess", typeof(bool));
        AssertMethod(typeof(SocketIoServerSideEmitResult), "Succeeded", typeof(SocketIoServerSideEmitResult), typeof(IEnumerable<object?>));
        AssertMethod(typeof(SocketIoServerSideEmitResult), "TimedOut", typeof(SocketIoServerSideEmitResult), typeof(int), typeof(int));

        AssertMethod(typeof(IAdapterLocalSocket), "DeliverAsync", typeof(Task), typeof(AdapterBroadcastPacket), typeof(CancellationToken));
        AssertMethod(typeof(IAdapterLocalSocket), "DeliverWithAckAsync", typeof(Task), typeof(AdapterBroadcastPacket), typeof(Func<object?[], Task>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapterLocalSocket), "DisconnectAsync", typeof(Task), typeof(bool), typeof(CancellationToken));
        AssertMethod(typeof(IAdapterLocalSocket), "JoinAsync", typeof(Task), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertMethod(typeof(IAdapterLocalSocket), "LeaveAsync", typeof(Task), typeof(IReadOnlyCollection<string>), typeof(CancellationToken));
        AssertProperty(typeof(IAdapterNamespace), "Name", typeof(string));
        AssertProperty(typeof(IAdapterNamespace), "Sockets", typeof(IReadOnlyDictionary<string, IAdapterLocalSocket>));
    }

    [Fact]
    public void PublicApiSnapshot_DiagnosticsNoOpHookMatchesContract()
    {
        AssertMethod(typeof(ISocketIoDiagnostics), "ConnectionOpened", typeof(void), typeof(string), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "ConnectionClosed", typeof(void), typeof(string), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "PacketReceived", typeof(void), typeof(string), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "PacketSent", typeof(void), typeof(string), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "ConnectionError", typeof(void), typeof(string), typeof(int), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "SocketConnected", typeof(void), typeof(string), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "SocketDisconnected", typeof(void), typeof(string), typeof(string), typeof(string));
        AssertMethod(typeof(ISocketIoDiagnostics), "AckTimeout", typeof(void), typeof(string));

        Assert.True(typeof(ISocketIoDiagnostics).IsAssignableFrom(typeof(NoOpSocketIoDiagnostics)));
        AssertProperty(typeof(NoOpSocketIoDiagnostics), "Instance", typeof(NoOpSocketIoDiagnostics), isStatic: true);
        Assert.Same(NoOpSocketIoDiagnostics.Instance, NoOpSocketIoDiagnostics.Instance);

        var defaultDiagnostics = new SocketIoServerOptions().Diagnostics;
        Assert.Same(NoOpSocketIoDiagnostics.Instance, defaultDiagnostics);
        defaultDiagnostics.ConnectionOpened("sid", "polling");
        defaultDiagnostics.ConnectionClosed("sid", "ping timeout");
        defaultDiagnostics.PacketReceived("sid", "message");
        defaultDiagnostics.PacketSent("sid", "pong");
        defaultDiagnostics.ConnectionError("127.0.0.1", 3, "Bad request");
        defaultDiagnostics.SocketConnected("/", "sid");
        defaultDiagnostics.SocketDisconnected("/", "sid", "transport close");
        defaultDiagnostics.AckTimeout("socket");
    }

    [Fact]
    public void PublicApiSnapshot_OptionalParametersAndContractDefaultsAreStable()
    {
        var emit = FindMethod(typeof(ISocketIoSocket), "DisconnectAsync", typeof(bool), typeof(CancellationToken));
        Assert.True(emit.GetParameters()[0].HasDefaultValue);
        Assert.Equal(false, emit.GetParameters()[0].DefaultValue);
        Assert.True(emit.GetParameters()[1].HasDefaultValue);

        var join = FindMethod(typeof(ISocketIoSocket), "JoinAsync", typeof(string), typeof(CancellationToken));
        Assert.True(join.GetParameters()[1].HasDefaultValue);

        var ackFromArgs = FindMethod(typeof(SocketIoAckResult), "FromArgs", typeof(IEnumerable<object?>));
        Assert.True(ackFromArgs.GetParameters()[0].HasDefaultValue);

        var ackTimeout = FindMethod(typeof(SocketIoAckResult), "Timeout", typeof(string));
        Assert.Equal("operation has timed out", ackTimeout.GetParameters()[0].DefaultValue);
    }

    [Fact]
    public void CoreAssembly_HasNoForbiddenDependenciesAndKeepsNamespaceConvention()
    {
        var assembly = typeof(SocketIoServerOptions).Assembly;
        var referenced = assembly.GetReferencedAssemblies().Select(a => a.Name ?? string.Empty).ToArray();

        Assert.DoesNotContain(referenced, name => name.StartsWith("Microsoft.AspNetCore", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(referenced, name => name.StartsWith("StackExchange.Redis", StringComparison.OrdinalIgnoreCase));
        Assert.DoesNotContain(referenced, name => name.Contains("scoket.io-client", StringComparison.OrdinalIgnoreCase));

        Type[] contractTypes =
        [
            typeof(SocketIoServerOptions),
            typeof(SocketIoCorsOptions),
            typeof(SocketIoMiddlewareException),
            typeof(SocketIoEventContext),
            typeof(ServerSideEventContext),
            typeof(SocketIoHandshake),
            typeof(EngineIoHttpRequest),
            typeof(EngineIoHttpResponse),
            typeof(IEngineIoWebSocket),
            typeof(ISocketIoDiagnostics),
            typeof(IAdapter),
            typeof(ISocketIoSocket),
            typeof(ISocketIoNamespace),
            typeof(ISocketIoServer),
            typeof(IEngineIoServer),
            typeof(IBroadcastOperator),
        ];

        foreach (var type in contractTypes)
        {
            Assert.StartsWith("SocketIo.Protocol.", type.Namespace, StringComparison.Ordinal);
        }
    }

    private static void AssertProperty(Type type, string name, Type expectedType, bool writable = false, bool isStatic = false)
    {
        var flags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        var property = type.GetProperty(name, flags);
        Assert.True(property is not null, $"{type.FullName} is missing property {name}");
        Assert.Equal(expectedType, property.PropertyType);
        if (writable)
        {
            Assert.True(property.SetMethod is { IsPublic: true }, $"{type.FullName}.{name} must have a public setter");
        }

        if (isStatic)
        {
            Assert.True(property.GetMethod?.IsStatic);
        }
    }

    private static void AssertMethod(Type type, string name, Type returnType, params Type[] parameterTypes)
    {
        var method = FindMethod(type, name, parameterTypes);
        Assert.Equal(returnType, method.ReturnType);
    }

    private static MethodInfo FindMethod(Type type, string name, params Type[] parameterTypes)
    {
        var flags = BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly;
        var matches = type.GetMethods(flags)
            .Where(m => m.Name == name)
            .Where(m => m.GetParameters().Select(p => p.ParameterType).SequenceEqual(parameterTypes))
            .ToArray();
        Assert.True(matches.Length == 1, $"{type.FullName}.{name}({string.Join(", ", parameterTypes.Select(t => t.Name))}) expected exactly one match, found {matches.Length}");
        return matches[0];
    }

    private static void AssertConstructor(Type type, params Type[] parameterTypes)
    {
        var ctor = type.GetConstructor(BindingFlags.Public | BindingFlags.Instance, null, parameterTypes, null);
        Assert.True(ctor is not null, $"{type.FullName} is missing constructor ({string.Join(", ", parameterTypes.Select(t => t.Name))})");
    }

    private static void AssertDelegate(Type type, Type returnType, params Type[] parameterTypes)
    {
        var invoke = type.GetMethod("Invoke");
        Assert.True(invoke is not null, $"{type.FullName} is not a delegate");
        Assert.Equal(returnType, invoke.ReturnType);
        Assert.Equal(parameterTypes, invoke.GetParameters().Select(p => p.ParameterType).ToArray());
    }

    private static void AssertEvent(Type type, string name, Type handlerType)
    {
        var evt = type.GetEvent(name, BindingFlags.Public | BindingFlags.Instance | BindingFlags.Static | BindingFlags.DeclaredOnly);
        Assert.True(evt is not null, $"{type.FullName} is missing event {name}");
        Assert.Equal(handlerType, evt.EventHandlerType);
    }
}
