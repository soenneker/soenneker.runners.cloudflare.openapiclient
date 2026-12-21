using Microsoft.Extensions.Hosting;
using Microsoft.Extensions.Logging;
using Soenneker.Runners.Cloudflare.OpenApiClient.Utils.Abstract;
using System;
using System.Diagnostics;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.Utils.Delay;

namespace Soenneker.Runners.Cloudflare.OpenApiClient;

/// <summary>
/// Represents the console hosted service.
/// </summary>
public class ConsoleHostedService : IHostedService
{
    private readonly ILogger<ConsoleHostedService> _logger;

    private readonly IHostApplicationLifetime _appLifetime;
    private readonly IFileOperationsUtil _fileOperationsUtil;

    private int? _exitCode;

    public ConsoleHostedService(ILogger<ConsoleHostedService> logger, IHostApplicationLifetime appLifetime, IFileOperationsUtil fileOperationsUtil)
    {
        _logger = logger;
        _appLifetime = appLifetime;
        _fileOperationsUtil = fileOperationsUtil;
    }

    /// <summary>
    /// Executes the start async operation.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public Task StartAsync(CancellationToken cancellationToken = default)
    {
        _appLifetime.ApplicationStarted.Register(static state =>
        {
            var (service, token) = ((ConsoleHostedService, CancellationToken))state!;
            _ = service.RunAsync(token);
        }, (this, cancellationToken));

        return Task.CompletedTask;
    }

    private async Task RunAsync(CancellationToken cancellationToken)
    {
        // Yield off the host's startup callback without wrapping the asynchronous work in Task.Run.
        await Task.CompletedTask.ConfigureAwait(ConfigureAwaitOptions.ForceYielding);

        _logger.LogInformation("Running console hosted service ...");

        try
        {
            cancellationToken.ThrowIfCancellationRequested();
            await _fileOperationsUtil.Process(cancellationToken);

            _logger.LogInformation("Complete!");

            _exitCode = 0;
        }
        catch (OperationCanceledException) when (cancellationToken.IsCancellationRequested)
        {
            _exitCode = 130;
        }
        catch (Exception e)
        {
            if (Debugger.IsAttached)
                Debugger.Break();

            _logger.LogError(e, "Unhandled exception");

            await DelayUtil.Delay(2000, _logger, cancellationToken);
            _exitCode = 1;
        }
        finally
        {
            // Stop the application once the work is done
            _appLifetime.StopApplication();
        }
    }

    /// <summary>
    /// Executes the stop async operation.
    /// </summary>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public Task StopAsync(CancellationToken cancellationToken)
    {
        if (_logger.IsEnabled(LogLevel.Debug))
            _logger.LogDebug("Exiting with return code: {exitCode}", _exitCode);

        // Exit code may be null if the user cancelled via Ctrl+C/SIGTERM
        Environment.ExitCode = _exitCode.GetValueOrDefault(-1);
        return Task.CompletedTask;
    }
}
