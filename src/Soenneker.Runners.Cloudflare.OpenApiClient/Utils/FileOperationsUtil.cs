using Microsoft.Extensions.Logging;
using Soenneker.Extensions.String;
using Soenneker.Extensions.ValueTask;
using Soenneker.Kiota.Util.Abstract;
using Soenneker.Git.Util.Abstract;
using Soenneker.Runners.Cloudflare.OpenApiClient.Utils.Abstract;
using Soenneker.Utils.Dotnet.Abstract;
using Soenneker.Utils.Environment;
using Soenneker.Utils.File.Download.Abstract;
using System;
using System.IO;
using System.Linq;
using System.Text.RegularExpressions;
using System.Threading;
using System.Threading.Tasks;
using Soenneker.Utils.Directory.Abstract;
using Soenneker.Utils.File.Abstract;
using Soenneker.OpenApi.Fixer.Abstract;
using System.Collections.Generic;

namespace Soenneker.Runners.Cloudflare.OpenApiClient.Utils;

///<inheritdoc cref="IFileOperationsUtil"/>
public sealed class FileOperationsUtil : IFileOperationsUtil
{
    private readonly ILogger<FileOperationsUtil> _logger;
    private readonly IGitUtil _gitUtil;
    private readonly IDotnetUtil _dotnetUtil;
    private readonly IKiotaUtil _kiotaUtil;
    private readonly IOpenApiFixer _openApiFixer;
    private readonly IFileDownloadUtil _fileDownloadUtil;
    private readonly IFileUtil _fileUtil;
    private readonly IDirectoryUtil _directoryUtil;

    public FileOperationsUtil(ILogger<FileOperationsUtil> logger, IGitUtil gitUtil, IDotnetUtil dotnetUtil,
        IFileDownloadUtil fileDownloadUtil, IFileUtil fileUtil, IDirectoryUtil directoryUtil, IKiotaUtil kiotaUtil, IOpenApiFixer openApiFixer)
    {
        _logger = logger;
        _gitUtil = gitUtil;
        _dotnetUtil = dotnetUtil;
        _kiotaUtil = kiotaUtil;
        _openApiFixer = openApiFixer;
        _fileDownloadUtil = fileDownloadUtil;
        _fileUtil = fileUtil;
        _directoryUtil = directoryUtil;
    }

    public async ValueTask Process(CancellationToken cancellationToken = default)
    {
        string gitDirectory = await _gitUtil.CloneToTempDirectory($"https://github.com/soenneker/{Constants.Library.ToLowerInvariantFast()}",
            cancellationToken: cancellationToken);

        string targetFilePath = Path.Combine(gitDirectory, "openapi.json");

        await _fileUtil.DeleteIfExists(targetFilePath, cancellationToken: cancellationToken);

        string? filePath = await _fileDownloadUtil.Download("https://raw.githubusercontent.com/cloudflare/api-schemas/refs/heads/main/openapi.json",
            targetFilePath, fileExtension: ".json", cancellationToken: cancellationToken);

        await _kiotaUtil.EnsureInstalled(cancellationToken);

        string fixedFilePath = Path.Combine(gitDirectory, "fixed.json");

        await _openApiFixer.Fix(filePath, fixedFilePath, cancellationToken);

        string srcDirectory = Path.Combine(gitDirectory, "src", Constants.Library);

        await DeleteAllExceptCsproj(srcDirectory, cancellationToken);

        await _kiotaUtil.Generate(fixedFilePath, "CloudflareOpenApiClient", Constants.Library, gitDirectory, cancellationToken).NoSync();
        await _openApiFixer.SanitizeGeneratedEnumMembers(Path.Combine(gitDirectory, "src", Constants.Library), cancellationToken).NoSync();

        await PostProcessKiotaClient(srcDirectory, cancellationToken);
        await FixEnumIdToString(srcDirectory, cancellationToken);

        await FixPrimitiveCollectionNullability(srcDirectory, cancellationToken);

        await FixExpiryDefault(srcDirectory, cancellationToken);
        await FixStringListDefaults(srcDirectory, cancellationToken);

        string projFilePath = Path.Combine(gitDirectory, "src", Constants.Library, $"{Constants.Library}.csproj");

        await _dotnetUtil.Restore(projFilePath, cancellationToken: cancellationToken);

        await BuildAndPush(gitDirectory, cancellationToken);
    }

    private async ValueTask FixStringListDefaults(string srcDirectory, CancellationToken cancellationToken = default)
    {
        // Matches: PropertyName = "someValue";
        // where PropertyName is Headers or ExpectedCodes (add more as needed)
        var rx = new Regex(@"\b(?<prop>Headers|ExpectedCodes)\s*=\s*""(?<val>[^""]+)""\s*;", RegexOptions.Multiline);

        List<string> csFiles = await _directoryUtil.GetFilesByExtension(srcDirectory, "cs", true, cancellationToken);
        foreach (string file in csFiles)
        {
            string text = await _fileUtil.Read(file, cancellationToken: cancellationToken);
            string newText = rx.Replace(text, m =>
            {
                string prop = m.Groups["prop"].Value;
                string val = m.Groups["val"].Value;
                return $"{prop} = new List<string> {{ \"{val}\" }};";
            });

            if (newText != text)
                await _fileUtil.Write(file, newText, cancellationToken: cancellationToken);
        }
    }

    /// <summary>
    /// Deletes all except csproj.
    /// </summary>
    /// <param name="directoryPath">The directory path.</param>
    /// <param name="cancellationToken">The cancellation token.</param>
    /// <returns>A task that represents the asynchronous operation.</returns>
    public async ValueTask DeleteAllExceptCsproj(string directoryPath, CancellationToken cancellationToken = default)
    {
        if (!(await _directoryUtil.Exists(directoryPath, cancellationToken)))
        {
            _logger.LogWarning("Directory does not exist: {DirectoryPath}", directoryPath);
            return;
        }

        try
        {
            // Delete all files except .csproj
            List<string> files = await _directoryUtil.GetFilesByExtension(directoryPath, "", true, cancellationToken);
            foreach (string file in files)
            {
                if (!file.EndsWith(".csproj", StringComparison.OrdinalIgnoreCase))
                {
                    try
                    {
                        await _fileUtil.Delete(file, ignoreMissing: true, log: false, cancellationToken);
                        if (_logger.IsEnabled(LogLevel.Information))
                            _logger.LogInformation("Deleted file: {FilePath}", file);
                    }
                    catch (Exception ex)
                    {
                        _logger.LogError(ex, "Failed to delete file: {FilePath}", file);
                    }
                }
            }

            // Delete all empty subdirectories
            List<string> dirs = await _directoryUtil.GetAllDirectoriesRecursively(directoryPath, cancellationToken);
            // Process children before parents without allocating LINQ sorting buffers.
            dirs.Sort(static (left, right) => right.Length.CompareTo(left.Length));
            foreach (string dir in dirs)
            {
                try
                {
                    List<string> dirFiles = await _directoryUtil.GetFilesByExtension(dir, "", false, cancellationToken);
                    List<string> subDirs = await _directoryUtil.GetAllDirectories(dir, cancellationToken);
                    if (dirFiles.Count == 0 && subDirs.Count == 0)
                    {
                        await _directoryUtil.Delete(dir, cancellationToken);
                        if (_logger.IsEnabled(LogLevel.Information))
                            _logger.LogInformation("Deleted empty directory: {DirectoryPath}", dir);
                    }
                }
                catch (Exception ex)
                {
                    _logger.LogError(ex, "Failed to delete directory: {DirectoryPath}", dir);
                }
            }
        }
        catch (Exception ex)
        {
            _logger.LogError(ex, "An error occurred while cleaning the directory: {DirectoryPath}", directoryPath);
        }
    }

    // call this right after kiota generate
    private async ValueTask PostProcessKiotaClient(string srcDirectory, CancellationToken cancellationToken = default)
    {
        List<string> csFiles = await _directoryUtil.GetFilesByExtension(srcDirectory, "cs", true, cancellationToken);

        // Regex to find properties whose name starts with a digit
        var propDeclRx = new Regex(@"public\s+([\w<>,\?\[\]]+)\s+([0-9]\w*)");
        // Regex to fix GetFieldDeserializers entries
        var deserRx = new Regex(@"\{\s*""(?<json>_[A-Za-z0-9_]+)""\s*,\s*n\s*=>\s*\{\s*(?<name>[0-9]\w*)");
        // Regex to fix all Write*Value calls in Serialize
        var writeRx = new Regex(
            @"\bWrite(?:StringValue|BoolValue|NumberValue|CollectionOfPrimitiveValues<[^>]+>|CollectionOfObjectValues<[^>]+>|ObjectValue<[^>]+>)" +
            @"\(\s*""(?<json>_[A-Za-z0-9_]+)""\s*,\s*(?<name>[0-9]\w*)\s*\)");

        foreach (string file in csFiles)
        {
            string text = await _fileUtil.Read(file, cancellationToken: cancellationToken);
            string original = text;

            // Kiota cannot substitute raw bytes into the base64 finding ID path segment.
            if (Path.GetFileName(file) == "FindingsRequestBuilder.cs" && text.Contains("this[byte[] position]"))
                text = text.Replace("urlTplParams.Add(\"findingId\", position);",
                                    "urlTplParams.Add(\"findingId\", global::System.Convert.ToBase64String(position));");

            // 1) Prefix any public property starting with a digit
            text = propDeclRx.Replace(text, m => $"public {m.Groups[1].Value} N{m.Groups[2].Value}");

            // 2) In deserializer, assign into the new name but keep JSON key
            text = deserRx.Replace(text, m => $"{{ \"{m.Groups["json"].Value}\", n => {{ N{m.Groups["name"].Value}");

            // 3) In Serialize, use new name but still write original JSON key
            text = writeRx.Replace(text, m => $"{m.Value.Substring(0, m.Value.IndexOf('(') + 1)}\"{m.Groups["json"].Value}\", N{m.Groups["name"].Value})");

            if (text != original)
                await _fileUtil.Write(file, text, cancellationToken: cancellationToken);
        }
    }

    private async ValueTask FixEnumIdToString(string srcDirectory, CancellationToken cancellationToken = default)
    {
        var rx = new Regex(@"Id\s*=\s*global::[A-Za-z0-9_.]+?\.(?<idMember>\w+);", RegexOptions.Multiline);
        List<string> csFiles = await _directoryUtil.GetFilesByExtension(srcDirectory, "cs", true, cancellationToken);
        foreach (string file in csFiles)
        {
            string text = await _fileUtil.Read(file, cancellationToken: cancellationToken);
            string replaced = rx.Replace(text, m => $"Id = \"{m.Groups["idMember"].Value.ToLowerInvariant()}\";");
            if (replaced != text)
                await _fileUtil.Write(file, replaced, cancellationToken: cancellationToken);
        }
    }

    /// <summary>
    /// Replace Expiry = "Now + 30 minutes"; with a real DateTimeOffset.Now.AddMinutes(30)
    /// </summary>
    private async ValueTask FixExpiryDefault(string srcDirectory, CancellationToken cancellationToken = default)
    {
        // Matches any Expiry assignment in the parameterless ctor
        var rx = new Regex(@"Expiry\s*=\s*""[^""]*""\s*;", RegexOptions.Multiline);

        List<string> csFiles = await _directoryUtil.GetFilesByExtension(srcDirectory, "cs", true, cancellationToken);
        foreach (string file in csFiles)
        {
            string text = await _fileUtil.Read(file, cancellationToken: cancellationToken);
            string newText = rx.Replace(text, "Expiry = DateTimeOffset.Now.AddMinutes(30);");
            if (newText != text)
                await _fileUtil.Write(file, newText, cancellationToken: cancellationToken);
        }
    }

    private async ValueTask FixPrimitiveCollectionNullability(string srcDirectory, CancellationToken cancellationToken = default)
    {
        var rx = new Regex(@"GetCollectionOfPrimitiveValues<double\?>\(\)\?\.AsList\(\)\s*is\s*List<double>\s*(?<var>\w+)\)", RegexOptions.Singleline);

        List<string> csFiles = await _directoryUtil.GetFilesByExtension(srcDirectory, "cs", true, cancellationToken);
        foreach (string file in csFiles)
        {
            string text = await _fileUtil.Read(file, cancellationToken: cancellationToken);
            string newText = rx.Replace(text, m => $"GetCollectionOfPrimitiveValues<double?>()?.AsList() is List<double?> {m.Groups["var"].Value})");

            if (newText != text)
                await _fileUtil.Write(file, newText, cancellationToken: cancellationToken);
        }
    }


    private async ValueTask BuildAndPush(string gitDirectory, CancellationToken cancellationToken)
    {
        string projFilePath = Path.Combine(gitDirectory, "src", Constants.Library, $"{Constants.Library}.csproj");

        await _dotnetUtil.Restore(projFilePath, cancellationToken: cancellationToken);

        bool successful = await _dotnetUtil.Build(projFilePath, true, "Release", false, cancellationToken: cancellationToken);

        if (!successful)
        {
            _logger.LogError("Build was not successful, exiting...");
            return;
        }

        string gitHubToken = EnvironmentUtil.GetVariableStrict("GH__TOKEN");
        string name = EnvironmentUtil.GetVariableStrict("GIT__NAME");
        string email = EnvironmentUtil.GetVariableStrict("GIT__EMAIL");

        await _gitUtil.CommitAndPush(gitDirectory, $"Update {Constants.Library}", gitHubToken, name, email, cancellationToken);
    }
}
