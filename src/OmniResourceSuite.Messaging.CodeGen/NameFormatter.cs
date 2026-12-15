using System.Globalization;
using System.Text;

namespace OmniResourceSuite.Messaging.CodeGen;

internal static class NameFormatter
{
    private static readonly CultureInfo Culture = CultureInfo.InvariantCulture;

    public static string NormalizeContextName(string? value, string defaultValue)
    {
        var candidate = string.IsNullOrWhiteSpace(value) ? defaultValue : value!;
        return ToPascalCase(candidate);
    }

    public static string ToPascalCase(string value)
    {
        var builder = new StringBuilder();
        var current = new StringBuilder();

        foreach (var character in value)
        {
            if (char.IsLetterOrDigit(character))
            {
                current.Append(character);
                continue;
            }

            AppendSegment(builder, current);
        }

        AppendSegment(builder, current);

        return builder.Length == 0 ? "Unnamed" : builder.ToString();
    }

    public static string ToMemberName(string value)
    {
        var candidate = ToPascalCase(value);
        if (candidate.Length == 0) return "Topic";
        return char.IsDigit(candidate[0]) ? $"Topic{candidate}" : candidate;
    }

    private static void AppendSegment(StringBuilder builder, StringBuilder segment)
    {
        if (segment.Length == 0) return;

        var text = segment.ToString();
        var normalized = text.Length == 0
            ? string.Empty
            : string.Create(text.Length, text, static (span, state) =>
            {
                span[0] = char.ToUpper(state[0], Culture);
                state.AsSpan(1).CopyTo(span[1..]);
            });

        builder.Append(normalized);
        segment.Clear();
    }
}
