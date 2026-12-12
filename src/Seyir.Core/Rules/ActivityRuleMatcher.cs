using System.Globalization;
using Seyir.Core.Visibility;

namespace Seyir.Core.Rules;

/// <summary>Bir activity kuralının (Temporal workflow rule, activity_start tetikleyicisi) koşuluna bakılan activity.</summary>
/// <param name="State">Temporal'ın adlarıyla: <c>Scheduled</c>, <c>Started</c>, <c>Paused</c>, <c>CancelRequested</c>.</param>
/// <param name="Attempt">Değerlendirilen denemenin sayısı.</param>
/// <param name="Backoff">Sonraki denemeye kadar beklenecek süre; bilinmiyorsa null (koşul yanlış).</param>
public readonly record struct ActivitySubject(string ActivityId, string ActivityType, string TaskQueue, string State, int Attempt,
    TimeSpan? Backoff = null);

/// <summary>
/// Temporal'ın activity koşulu (<c>ActivityStartingTrigger.predicate</c>) için çevirici. Temporal sunucusunun
/// (<c>matcher/activity_evaluator.go</c>) alanları: <c>ActivityId</c>, <c>ActivityType</c>, <c>TaskQueue</c> (=, !=,
/// starts_with, not starts_with), <c>ActivityState</c> (=, !=; Scheduled, Started, Paused, CancelRequested), <c>Attempts</c>
/// ve <c>BackoffInterval</c> (saniye; karşılaştırmalar ve BETWEEN). Proto açıklamasındaki adlar (<c>ActivityStatus</c>,
/// <c>ActivityAttempt</c>) eş anlamlı kabul edilir. <c>LastFailure</c> ve <c>StartedTime</c> desteklenmez. Boş koşul,
/// Temporal'daki gibi hiçbir activity'ye uymaz.
/// </summary>
public static class ActivityRuleMatcher
{
    private const string Allowed = "ActivityId, ActivityType, TaskQueue, ActivityState, Attempts and BackoffInterval";

    private static readonly string[] States = ["Scheduled", "Started", "Paused", "CancelRequested"];

    /// <exception cref="VisibilityQueryException">Koşul geçersiz ya da desteklenmeyen bir alan içeriyor.</exception>
    public static Func<ActivitySubject, bool> Compile(string predicate)
    {
        ArgumentNullException.ThrowIfNull(predicate);
        if (string.IsNullOrWhiteSpace(predicate))
        {
            return static _ => false; // Temporal: boş koşul eşleşmez
        }
        var parsed = QueryParser.Parse(predicate);
        if (parsed.GroupBy.Count > 0 || parsed.OrderBy.Count > 0 || parsed.HasLimit || parsed.Where is null)
        {
            throw Unsupported("GROUP BY, ORDER BY and LIMIT");
        }
        return Compile(parsed.Where);
    }

    private static VisibilityQueryException Unsupported(string detail) =>
        new($"{VisibilityQueryException.NotSupported}: activity predicates do not support {detail}; allowed fields are {Allowed}");

    private static Func<ActivitySubject, bool> Compile(QExpr expr)
    {
        switch (expr)
        {
            case QAnd a:
                var (al, ar) = (Compile(a.Left), Compile(a.Right));
                return s => al(s) && ar(s);
            case QOr o:
                var (ol, or) = (Compile(o.Left), Compile(o.Right));
                return s => ol(s) || or(s);
            case QNot n:
                var inner = Compile(n.Inner);
                return s => !inner(s);
            case QCompare { Left: QColumn column } c:
                return CompileCompare(column.Name, c.Operator, c.Right);
            case QRange { Left: QColumn column } r:
                var (from, to) = (Number(column.Name, r.From), Number(column.Name, r.To));
                var value = NumberOf(column.Name);
                bool negated = r.Negated;
                return s => value(s) is { } v && (v >= from && v <= to) != negated;
            default:
                throw Unsupported("this condition");
        }
    }

    private static Func<ActivitySubject, bool> CompileCompare(string column, string op, QValue right)
    {
        switch (column)
        {
            case "ActivityId" or "ActivityType" or "TaskQueue":
                var text = TextOf(column);
                string expected = Text(column, right);
                return op switch
                {
                    "=" => s => string.Equals(text(s), expected, StringComparison.Ordinal),
                    "!=" or "<>" => s => !string.Equals(text(s), expected, StringComparison.Ordinal),
                    "starts_with" => s => text(s).StartsWith(expected, StringComparison.Ordinal),
                    "not starts_with" => s => !text(s).StartsWith(expected, StringComparison.Ordinal),
                    _ => throw Unsupported($"operator '{op}' on {column}"),
                };
            case "ActivityState" or "ActivityStatus":
                string state = Text(column, right);
                if (!States.Contains(state, StringComparer.Ordinal))
                {
                    throw new VisibilityQueryException(
                        $"{VisibilityQueryException.InvalidExpression}: {column} must be one of {string.Join(", ", States)}");
                }
                return op switch
                {
                    "=" => s => s.State == state,
                    "!=" or "<>" => s => s.State != state,
                    _ => throw Unsupported($"operator '{op}' on {column}"),
                };
            case "Attempts" or "ActivityAttempt" or "BackoffInterval":
                var value = NumberOf(column);
                double number = Number(column, right);
                Func<double, bool> test = op switch
                {
                    "=" => v => v == number,
                    "!=" or "<>" => v => v != number,
                    ">" => v => v > number,
                    ">=" => v => v >= number,
                    "<" => v => v < number,
                    "<=" => v => v <= number,
                    _ => throw Unsupported($"operator '{op}' on {column}"),
                };
                return s => value(s) is { } v && test(v);
            default:
                throw Unsupported($"'{column}'");
        }
    }

    private static Func<ActivitySubject, string> TextOf(string column) => column switch
    {
        "ActivityId" => static s => s.ActivityId,
        "ActivityType" => static s => s.ActivityType,
        _ => static s => s.TaskQueue,
    };

    private static Func<ActivitySubject, double?> NumberOf(string column) => column switch
    {
        "Attempts" or "ActivityAttempt" => static s => s.Attempt,
        // Temporal: ilk denemede (geri çekilme yok) koşul yanlıştır.
        "BackoffInterval" => static s => s.Attempt >= 2 && s.Backoff is { } b ? Math.Floor(b.TotalSeconds) : null,
        _ => throw Unsupported($"'{column}' in a range"),
    };

    private static string Text(string column, QValue value) => value is QString s
        ? s.Value
        : throw new VisibilityQueryException($"{VisibilityQueryException.InvalidExpression}: {column} must be compared with a string");

    private static double Number(string column, QValue value)
    {
        _ = NumberOf(column);
        return value switch
        {
            QNumber n => double.Parse(n.Text, NumberStyles.Float, CultureInfo.InvariantCulture),
            QUnary { Operator: '-', Inner: QNumber n } => -double.Parse(n.Text, NumberStyles.Float, CultureInfo.InvariantCulture),
            QString s when double.TryParse(s.Value, NumberStyles.Float, CultureInfo.InvariantCulture, out double d) => d,
            _ => throw new VisibilityQueryException($"{VisibilityQueryException.InvalidExpression}: {column} must be compared with a number"),
        };
    }
}
