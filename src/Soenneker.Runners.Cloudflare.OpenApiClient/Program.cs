using System;
using System.Threading;
using System.Threading.Tasks;
using Microsoft.Extensions.Configuration.EnvironmentVariables;
using Microsoft.Extensions.Hosting;
using Serilog;
using Soenneker.Enums.DeployEnvironment;
using Soenneker.Extensions.LoggerConfiguration;

namespace Soenneker.Runners.Cloudflare.OpenApiClient;

/// <summary>
/// Represents the program.
/// </summary>
public class Program
{
    private static string? _environment;

    private static CancellationTokenSource? _cts;

    /// <summary>
    /// Executes the main operation.
    /// </summary>
    /// <param name="args">The args.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public static async Task Main(string[] args)
    {
        _environment = Environment.GetEnvironmentVariable("ASPNETCORE_ENVIRONMENT");

        if (string.IsNullOrWhiteSpace(_environment))
            throw new Exception("ASPNETCORE_ENVIRONMENT is not set");

        // Declare CancellationTokenSource in a broader scope
        _cts = new CancellationTokenSource(); // Use 'using' to ensure proper disposal
        Console.CancelKeyPress += OnCancelKeyPress;

        try
        {
            await CreateHostBuilder(args).RunConsoleAsync(_cts.Token);
        }
        catch (Exception e)
        {
            Log.Error(e, "Stopped program because of exception");
            throw;
        }
        finally
        {
            Console.CancelKeyPress -= OnCancelKeyPress; // Detach the handler

            _cts.Dispose();
            await Log.CloseAndFlushAsync();
        }
    }

    /// <summary>
    /// Used for WebApplicationFactory, cannot delete, cannot change access, cannot change number of parameters.
    /// </summary>
    public static IHostBuilder CreateHostBuilder(string[] args)
    {
        DeployEnvironment envEnum = DeployEnvironment.FromName(_environment ?? throw new InvalidOperationException("ASPNETCORE_ENVIRONMENT is not set"));

        LoggerConfigurationExtension.BuildBootstrapLoggerAndSetGloballySync(envEnum);

        IHostBuilder? host = Host.CreateDefaultBuilder(args)
            .ConfigureAppConfiguration(static (_, builder) =>
            {
                // Keep environment overrides last without loading the process environment twice.
                var sources = builder.Sources;
                for (int i = sources.Count - 1; i >= 0; i--)
                {
                    if (sources[i] is not EnvironmentVariablesConfigurationSource { Prefix: null or "" } environment)
                        continue;

                    if (i != sources.Count - 1)
                    {
                        sources.RemoveAt(i);
                        sources.Add(environment);
                    }

                    break;
                }
            })
            .UseSerilog()
            .ConfigureServices((_, services) => { Startup.ConfigureServices(services); });

        return host;
    }

    private static void OnCancelKeyPress(object? sender, ConsoleCancelEventArgs eventArgs)
    {
        eventArgs.Cancel = true; // Prevents immediate termination
        _cts?.Cancel();
    }
}
