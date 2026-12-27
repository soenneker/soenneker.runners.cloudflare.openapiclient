using System.Threading.Tasks;
using Soenneker.Runners.Cloudflare.OpenApiClient.Utils;

namespace Soenneker.Runners.Cloudflare.OpenApiClient.Tests;

public sealed class ClientSourceRewriterTests
{
    [Test]
    public async Task Escapes_item_property_only_when_an_indexer_exists()
    {
        const string property = "public Operations.Item_EscapedRequestBuilder Item";
        const string indexer = "public Operations.WithOperationItemRequestBuilder this[string position]";
        string result = ClientSourceRewriter.Rewrite("OperationsRequestBuilder.cs", property + "\n" + indexer);
        await Assert.That(result).IsEqualTo(property + "Escaped\n" + indexer);
        await Assert.That(ClientSourceRewriter.Rewrite("OperationsRequestBuilder.cs", result)).IsEqualTo(result);
        await Assert.That(ClientSourceRewriter.Rewrite("Other.cs", property)).IsEqualTo(property);
    }

    [Test]
    public async Task Numeric_members_keep_their_wire_names()
    {
        const string source = """
            public string 2fa { get; set; }
            { "_2fa", n => { 2fa = n.GetStringValue(); } }
            writer.WriteStringValue("_2fa", 2fa);
            """;
        const string expected = """
            public string N2fa { get; set; }
            { "_2fa", n => { N2fa = n.GetStringValue(); } }
            writer.WriteStringValue("_2fa", N2fa);
            """;
        await Assert.That(ClientSourceRewriter.Rewrite("Model.cs", source)).IsEqualTo(expected);
        await Assert.That(ClientSourceRewriter.Rewrite("Model.cs", expected)).IsEqualTo(expected);
    }

    [Test]
    public async Task Keeps_unrelated_files_and_rewrites_special_values()
    {
        const string source = """Id = global::Example.Mode.Strict; Headers = "Accept";""";
        const string expected = """Id = "strict"; Headers = new List<string> { "Accept" };""";
        await Assert.That(ClientSourceRewriter.Rewrite("Model.cs", source)).IsEqualTo(expected);

        const string indexer = """this[byte[] position] => urlTplParams.Add("findingId", position);""";
        await Assert.That(ClientSourceRewriter.Rewrite("Other.cs", indexer)).IsEqualTo(indexer);
        await Assert.That(ClientSourceRewriter.Rewrite("FindingsRequestBuilder.cs", indexer)).Contains("Convert.ToBase64String(position)");
    }
}
