using Queeny.Registry.Protocol.Redis;
using Queeny.Registry.Protocol.Tests.MsgPack;
using Xunit;

namespace Queeny.Registry.Protocol.Tests.Redis;

[Trait("Category", "RedisCore")]
public sealed class RedisClassicAdapterOptionsTests
{
    [Fact]
    public void Defaults_MatchNodeFixtureDefaults()
    {
        var options = new RedisClassicAdapterOptions();

        Assert.Equal("socket.io", options.Key);
        Assert.Equal(5_000, options.RequestsTimeout);
        Assert.False(options.PublishOnSpecificResponseChannel);
        Assert.Same(TimeProvider.System, options.TimeProvider);
        Assert.Same(options, options.Validate());

        var fixture = MsgPackFixture.Root.GetProperty("options").GetProperty("defaults");
        Assert.Equal(fixture.GetProperty("key").GetString(), options.Key);
        Assert.Equal(fixture.GetProperty("requestsTimeout").GetInt32(), options.RequestsTimeout);
        Assert.False(fixture.GetProperty("publishOnSpecificResponseChannel").GetBoolean());
        Assert.Equal("notepack.io", fixture.GetProperty("parser").GetString());
    }

    [Fact]
    public void CustomValues_ArePreservedAndValidated()
    {
        var time = new ManualTimeProvider();
        var options = new RedisClassicAdapterOptions
        {
            Key = "custom",
            RequestsTimeout = 432,
            PublishOnSpecificResponseChannel = true,
            TimeProvider = time,
        };

        Assert.Equal("custom", options.Key);
        Assert.Equal(432, options.RequestsTimeout);
        Assert.True(options.PublishOnSpecificResponseChannel);
        Assert.Same(time, options.TimeProvider);
        Assert.Same(options, options.Validate());

        Assert.Equal("TUNNEL-app-123", new RedisClassicAdapterOptions { Key = "TUNNEL-app-123" }.Key);
    }

    [Theory]
    [InlineData(null)]
    [InlineData("")]
    [InlineData(" ")]
    [InlineData("\t\n")]
    public void Key_RejectsNullEmptyAndWhitespace(string? key)
    {
        var exception = Assert.Throws<ArgumentException>(() => new RedisClassicAdapterOptions
        {
            Key = key!,
        });
        Assert.Contains("Key", exception.Message, StringComparison.OrdinalIgnoreCase);
        Assert.Equal("key", exception.ParamName, ignoreCase: true);
    }

    [Theory]
    [InlineData(0)]
    [InlineData(-1)]
    [InlineData(int.MinValue)]
    public void RequestsTimeout_RejectsNonPositiveValues(int timeout)
    {
        var exception = Assert.Throws<ArgumentException>(() => new RedisClassicAdapterOptions
        {
            RequestsTimeout = timeout,
        });
        Assert.Contains("RequestsTimeout", exception.Message, StringComparison.Ordinal);
        Assert.Equal("RequestsTimeout", exception.ParamName);
    }

    [Fact]
    public void TimeProvider_RejectsNull()
    {
        var exception = Assert.Throws<ArgumentNullException>(() => new RedisClassicAdapterOptions
        {
            TimeProvider = null!,
        });
        Assert.Equal("TimeProvider", exception.ParamName);
    }
}
