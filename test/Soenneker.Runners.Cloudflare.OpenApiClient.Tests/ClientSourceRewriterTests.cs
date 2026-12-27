using System.Threading.Tasks;
using Soenneker.Runners.Cloudflare.OpenApiClient.Utils;

namespace Soenneker.Runners.Cloudflare.OpenApiClient.Tests;

public sealed class ClientSourceRewriterTests
{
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
