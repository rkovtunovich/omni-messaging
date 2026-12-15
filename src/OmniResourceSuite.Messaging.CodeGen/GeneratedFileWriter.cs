using System.Text;

namespace OmniResourceSuite.Messaging.CodeGen;

internal static class GeneratedFileWriter
{
    private static readonly Encoding Utf8WithoutBom = new UTF8Encoding(false, true);

    internal static Task WriteAsync(string path, string content, CancellationToken cancellationToken) =>
        File.WriteAllTextAsync(path, content.Replace("\r\n", "\n", StringComparison.Ordinal), Utf8WithoutBom, cancellationToken);
}
