using System;
using System.IO;
using System.Text.RegularExpressions;

namespace Soenneker.Runners.Cloudflare.OpenApiClient.Utils;

internal static partial class ClientSourceRewriter
{
    [GeneratedRegex(@"public\s+([\w<>,\?\[\]]+)\s+([0-9]\w*)")]
    private static partial Regex NumericProperty();

    [GeneratedRegex(@"\{\s*""(?<json>_[A-Za-z0-9_]+)""\s*,\s*n\s*=>\s*\{\s*(?<name>[0-9]\w*)")]
    private static partial Regex NumericDeserializer();

    [GeneratedRegex(@"\bWrite(?:StringValue|BoolValue|NumberValue|CollectionOfPrimitiveValues<[^>]+>|CollectionOfObjectValues<[^>]+>|ObjectValue<[^>]+>)" +
            @"\(\s*""(?<json>_[A-Za-z0-9_]+)""\s*,\s*(?<name>[0-9]\w*)\s*\)")]
    private static partial Regex NumericWriter();

    [GeneratedRegex(@"\b(?<prop>Headers|ExpectedCodes)\s*=\s*""(?<val>[^""]+)""\s*;", RegexOptions.Multiline)]
    private static partial Regex StringList();

    [GeneratedRegex(@"Id\s*=\s*global::[A-Za-z0-9_.]+?\.(?<idMember>\w+);", RegexOptions.Multiline)]
    private static partial Regex EnumId();

    [GeneratedRegex(@"Expiry\s*=\s*""[^""]*""\s*;", RegexOptions.Multiline)]
    private static partial Regex Expiry();

    [GeneratedRegex(@"GetCollectionOfPrimitiveValues<double\?>\(\)\?\.AsList\(\)\s*is\s*List<double>\s*(?<var>\w+)\)", RegexOptions.Singleline)]
    private static partial Regex Primitives();

    [GeneratedRegex(@"\.Item_EscapedRequestBuilder Item\b")]
    private static partial Regex ItemProperty();

    internal static string Rewrite(string file, string text)
    {
        if (Path.GetFileName(file.AsSpan()).SequenceEqual("FindingsRequestBuilder.cs") && text.Contains("this[byte[] position]"))
            text = text.Replace("urlTplParams.Add(\"findingId\", position);",
                                "urlTplParams.Add(\"findingId\", global::System.Convert.ToBase64String(position));");

        // C# reserves the metadata name Item for the indexed operation lookup.
        if (text.Contains("this[string position]", StringComparison.Ordinal))
            text = ItemProperty().Replace(text, ".Item_EscapedRequestBuilder ItemEscaped");

        text = NumericProperty().Replace(text, "public $1 N$2");

        // Preserve the wire name when renaming numeric properties.
        if (text.Contains("\"_", StringComparison.Ordinal))
        {
            text = NumericDeserializer().Replace(text, "{ \"${json}\", n => { N${name}");
            text = NumericWriter().Replace(text, static m =>
                $"{m.ValueSpan[..(m.ValueSpan.IndexOf('(') + 1)]}\"{m.Groups["json"].ValueSpan}\", N{m.Groups["name"].ValueSpan})");
        }

        if (text.Contains("global::", StringComparison.Ordinal))
            text = EnumId().Replace(text, static m => $"Id = \"{m.Groups["idMember"].Value.ToLowerInvariant()}\";");
        if (text.Contains("GetCollectionOfPrimitiveValues<double?>", StringComparison.Ordinal))
            text = Primitives().Replace(text, "GetCollectionOfPrimitiveValues<double?>()?.AsList() is List<double?> ${var})");
        if (text.Contains("Expiry", StringComparison.Ordinal))
            text = Expiry().Replace(text, "Expiry = DateTimeOffset.Now.AddMinutes(30);");
        if (text.Contains("Headers", StringComparison.Ordinal) || text.Contains("ExpectedCodes", StringComparison.Ordinal))
            text = StringList().Replace(text, "${prop} = new List<string> { \"${val}\" };");

        return text;
    }
}
