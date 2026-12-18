using System.Globalization;
using Queeny.Registry.Protocol.Abstractions;
using Queeny.Registry.Protocol.Options;
using Queeny.Registry.Protocol.SocketIo;

namespace Queeny.Registry.Protocol.TestHostApp;

internal sealed class RpcScenario
{
    private readonly object _gate = new();
    private readonly List<Dictionary<string, object?>> _invocations = new();

    public RpcScenario()
    {
        var options = new SocketIoServerOptions
        {
            Path = "/rpc",
            Transports = ["websocket", "polling"],
        };
        Server = new SocketIoServer(options);
        Server.Sockets.OnConnection(HandleConnection);
    }

    public SocketIoServer Server { get; }

    public IReadOnlyList<SocketIoServer> Servers => [Server];

    public int ClientsCount => Server.Engine.ClientsCount;

    public Dictionary<string, object?> GetState()
    {
        lock (_gate)
        {
            return new Dictionary<string, object?>(StringComparer.Ordinal)
            {
                ["clientsCount"] = ClientsCount,
                ["invocations"] = _invocations.TakeLast(100).ToArray(),
            };
        }
    }

    private Task HandleConnection(SocketIoSocket socket)
    {
        socket.On("invoke", async context =>
        {
            var payload = context.Args.Length > 0 ? ScenarioJson.TryDictionary(context.Args[0]) : null;
            var runCodeId = ScenarioJson.GetString(payload, "$rci");
            var name = ScenarioJson.GetString(payload, "name");
            var args = payload is not null && payload.TryGetValue("args", out var argsValue)
                ? ScenarioJson.ToArgs(argsValue)
                : Array.Empty<object?>();

            string? error = null;
            object? result = null;
            if (payload is null || string.IsNullOrWhiteSpace(name))
            {
                error = "Invalid invoke payload";
            }
            else
            {
                (error, result) = Execute(name, args);
            }

            lock (_gate)
            {
                _invocations.Add(new Dictionary<string, object?>(StringComparer.Ordinal)
                {
                    ["socketId"] = socket.Id,
                    ["rci"] = runCodeId,
                    ["name"] = name,
                    ["args"] = args,
                    ["error"] = error,
                    ["result"] = result,
                });
                if (_invocations.Count > 200)
                {
                    _invocations.RemoveRange(0, _invocations.Count - 200);
                }
            }

            if (context.Ack is not null)
            {
                await context.Ack(new object?[]
                {
                    new Dictionary<string, object?>(StringComparer.Ordinal)
                    {
                        ["error"] = error,
                        ["result"] = result,
                    },
                }).ConfigureAwait(false);
            }
        });
        return Task.CompletedTask;
    }

    private static (string? Error, object? Result) Execute(string name, object?[] args)
    {
        switch (name)
        {
            case "echo":
                return (null, args.Length > 0 ? args[0] : null);
            case "echoArgs":
                return (null, args);
            case "ping":
                return (null, "pong");
            case "sum":
            {
                double total = 0;
                var allIntegral = true;
                foreach (var arg in args)
                {
                    if (!TryNumber(arg, out var number, out var integral))
                    {
                        return ($"Invalid number argument for sum", null);
                    }

                    total += number;
                    allIntegral &= integral;
                }

                return (null, allIntegral ? (object)(long)total : total);
            }
            case "getDataSources":
                return (null, Array.Empty<object?>());
            case "queryRawData":
            case "queryLevelData":
            case "queryActivities":
            case "getDeviceFromProprietyTree":
            case "getUserInfo":
            case "getMultiUserStatus":
            case "queryMultipleDeviceData":
            case "queryMultipleDeviceSingleData":
            case "getProprietorCategoryExport":
                return (null, args.Length > 0 ? args[0] : new Dictionary<string, object?>(StringComparer.Ordinal) { ["ok"] = true, ["name"] = name });
            default:
                return ($"{name} is not a function", null);
        }
    }

    private static bool TryNumber(object? value, out double number, out bool integral)
    {
        number = 0;
        integral = false;
        switch (value)
        {
            case int intValue:
                number = intValue;
                integral = true;
                return true;
            case long longValue:
                number = longValue;
                integral = true;
                return true;
            case double doubleValue:
                number = doubleValue;
                integral = Math.Abs(doubleValue - Math.Truncate(doubleValue)) < double.Epsilon;
                return true;
            case float floatValue:
                number = floatValue;
                integral = Math.Abs(floatValue - MathF.Truncate(floatValue)) < float.Epsilon;
                return true;
            case string text when double.TryParse(text, NumberStyles.Float, CultureInfo.InvariantCulture, out var parsed):
                number = parsed;
                integral = Math.Abs(parsed - Math.Truncate(parsed)) < double.Epsilon;
                return true;
            default:
                return false;
        }
    }
}
