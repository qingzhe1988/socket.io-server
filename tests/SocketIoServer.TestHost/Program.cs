using Microsoft.AspNetCore.Builder;
using Microsoft.AspNetCore.Hosting;
using Microsoft.Extensions.Logging;
using Queeny.Registry.Protocol.TestHostApp;

namespace Queeny.Registry.Protocol.TestHostApp;

internal static class Program
{
    public static async Task<int> Main(string[] args)
    {
        TestHostOptions options;
        try
        {
            options = TestHostOptions.Parse(args);
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine($"ERROR: {exception.Message}");
            return 1;
        }

        if (!string.IsNullOrWhiteSpace(options.ReadyFile))
        {
            try
            {
                var fullPath = Path.GetFullPath(options.ReadyFile);
                if (File.Exists(fullPath))
                {
                    File.Delete(fullPath);
                }
            }
            catch (Exception exception)
            {
                Console.Error.WriteLine($"ERROR: Cannot prepare ready file '{options.ReadyFile}': {exception.Message}");
                return 1;
            }
        }

        WebApplication? app = null;
        TestHostRuntime? runtime = null;
        var started = false;
        try
        {
            var builder = WebApplication.CreateBuilder(new WebApplicationOptions
            {
                Args = Array.Empty<string>(),
                ApplicationName = typeof(Program).Assembly.GetName().Name,
                EnvironmentName = Environments.Production,
                ContentRootPath = AppContext.BaseDirectory,
            });
            builder.Logging.ClearProviders();
            builder.WebHost.UseUrls(options.Urls);
            builder.WebHost.ConfigureKestrel(kestrel =>
            {
                kestrel.AddServerHeader = false;
                kestrel.Limits.MaxRequestBodySize = null;
            });

            app = builder.Build();
            runtime = new TestHostRuntime(options);
            runtime.ConfigurePipeline(app);
            runtime.ConfigureShutdown(app);

            if (options.Redis.Enabled)
            {
                await runtime.InitializeRedisAsync().ConfigureAwait(false);
            }

            await app.StartAsync().ConfigureAwait(false);
            started = true;
            runtime.BindAddresses(app);
            await runtime.StartManagedIfRequestedAsync(options.ManagedPort).ConfigureAwait(false);
            runtime.WriteReady();

            await app.WaitForShutdownAsync().ConfigureAwait(false);
            await runtime.ShutdownResourcesAsync().ConfigureAwait(false);
            runtime.RemoveReadyFile();
            await app.DisposeAsync().ConfigureAwait(false);
            app = null;
            return 0;
        }
        catch (Exception exception)
        {
            Console.Error.WriteLine($"ERROR: {exception.Message}");
            try
            {
                if (runtime is not null)
                {
                    await runtime.ShutdownResourcesAsync().ConfigureAwait(false);
                    runtime.RemoveReadyFile();
                }
            }
            catch
            {
            }

            try
            {
                if (app is not null)
                {
                    if (started)
                    {
                        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(3));
                        try
                        {
                            await app.StopAsync(cts.Token).ConfigureAwait(false);
                        }
                        catch
                        {
                        }
                    }

                    await app.DisposeAsync().ConfigureAwait(false);
                }
            }
            catch
            {
            }

            return 1;
        }
    }
}
