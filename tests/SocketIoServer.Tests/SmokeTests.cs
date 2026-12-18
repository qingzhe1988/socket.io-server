using Queeny.Registry.Protocol.SocketIo;
using Xunit;

using CoreSocketIoServer = Queeny.Registry.Protocol.SocketIo.SocketIoServer;

namespace Queeny.Registry.Protocol.Tests;

public sealed class SmokeTests
{
    private static readonly string[] ExpectedScaffoldFiles =
    [
        "src/SocketIoServer.AspNetCore/SocketIoServer.AspNetCore.csproj",
        "src/SocketIoServer.Redis/SocketIoServer.Redis.csproj",
        "tests/SocketIoServer.Tests/SocketIoServer.Tests.csproj",
        "tests/SocketIoServer.TestHost/SocketIoServer.TestHost.csproj",
        "scripts/verify-project-boundaries.sh",
    ];

    [Fact]
    public void CoreAssembly_ExposesDefaultNamespace()
    {
        Assert.Equal("/", CoreSocketIoServer.DefaultNamespace);
    }

    [Fact]
    public void CorePacketCodec_DecodesConnectPacket()
    {
        var packet = SocketIoPacket.Decode("0");

        Assert.Equal(SocketIoPacketType.Connect, packet.Type);
        Assert.Equal("/", packet.Namespace);
    }

    [Fact]
    public void SolutionScaffold_ContainsExpectedProjectsAndBoundaryScript()
    {
        var root = FindRepoRoot();
        var solution = File.ReadAllText(Path.Combine(root, "SocketIoServer.slnx"));

        foreach (var relativePath in ExpectedScaffoldFiles)
        {
            var fullPath = Path.Combine(root, relativePath);
            Assert.True(File.Exists(fullPath), $"Missing scaffold file: {relativePath}");

            if (relativePath.EndsWith(".csproj", StringComparison.Ordinal))
            {
                Assert.True(
                    solution.Contains(relativePath, StringComparison.Ordinal),
                    $"Solution does not include project: {relativePath}");
            }
        }
    }

    private static string FindRepoRoot()
    {
        var directory = new DirectoryInfo(AppContext.BaseDirectory);
        while (directory is not null)
        {
            if (File.Exists(Path.Combine(directory.FullName, "SocketIoServer.slnx")))
            {
                return directory.FullName;
            }

            directory = directory.Parent;
        }

        throw new InvalidOperationException($"Could not locate SocketIoServer.slnx above {AppContext.BaseDirectory}");
    }
}
