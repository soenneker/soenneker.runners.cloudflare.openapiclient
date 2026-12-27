using System;
using System.IO;
using System.Text.RegularExpressions;

namespace Soenneker.Runners.Cloudflare.OpenApiClient.Utils;

internal static partial class ClientSourceRewriter
{
    [GeneratedRegex(@"\b(?<prop>Headers|ExpectedCodes)\s*=\s*""(?<val>[^""]+)""\s*;", RegexOptions.Multiline)]
    private static partial Regex StringList();

    [GeneratedRegex(@"Id\s*=\s*global::[A-Za-z0-9_.]+?\.(?<idMember>\w+);", RegexOptions.Multiline)]
    private static partial Regex EnumId();

    [GeneratedRegex(@"Expiry\s*=\s*""[^""]*""\s*;", RegexOptions.Multiline)]
    private static partial Regex Expiry();

    internal static string Rewrite(string file, string text)
    {
        if (Path.GetFileName(file.AsSpan()).SequenceEqual("FindingsRequestBuilder.cs") && text.Contains("this[byte[] position]"))
            text = text.Replace("urlTplParams.Add(\"findingId\", position);",
                                "urlTplParams.Add(\"findingId\", global::System.Convert.ToBase64String(position));");

        if (text.Contains("global::", StringComparison.Ordinal))
            text = EnumId().Replace(text, static m => $"Id = \"{m.Groups["idMember"].Value.ToLowerInvariant()}\";");
        if (text.Contains("Expiry", StringComparison.Ordinal))
            text = Expiry().Replace(text, "Expiry = DateTimeOffset.Now.AddMinutes(30);");
        if (text.Contains("Headers", StringComparison.Ordinal) || text.Contains("ExpectedCodes", StringComparison.Ordinal))
            text = StringList().Replace(text, "${prop} = new List<string> { \"${val}\" };");

        return text;
    }
}
