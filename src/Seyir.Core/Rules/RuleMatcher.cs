using Seyir.Core.Ports;
using Seyir.Core.Visibility;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Rules;

/// <summary>Bir kuralın koşuluna bakılan çalışan workflow. Yalnızca görev ve alarm kaydında taşınabilen bilgiler.</summary>
/// <param name="StartTime">Zincirin ilk run'ının başlangıcı: continue-as-new, retry ve cron run'ları da ilk run gibi eşleşir.</param>
/// <param name="RunStart">
/// Bu run'ın başlangıcı; bilinmiyorsa (eski kayıt) en küçük değer. Başlatmayı engelleyen kural, ondan sonra doğan run'ları durdurur.
/// </param>
public readonly record struct RuleSubject(RealmId Realm, string WorkflowType, string WorkflowId, string TaskQueue, DateTimeOffset StartTime,
    DateTimeOffset RunStart = default);

/// <summary>
/// Kısıtlı görünürlük sorgusunu bellekteki bir koşula çevirir. Dil görünürlüğünki (<see cref="VisibilityQueries"/>), alanlar
/// yalnızca <c>WorkflowType</c>, <c>WorkflowId</c>, <c>StartTime</c>, <c>TaskQueue</c> ve <c>ExecutionStatus</c>: böylece koşula
/// workflow'un durumunu okumadan karar verilir ve aynı sorgu görünürlükte (sayma, toplu işlem) aynı workflow'ları bulur.
/// Kural yalnızca çalışan workflow'a sorulur: <c>ExecutionStatus</c> her zaman <c>Running</c>'dir.
/// </summary>
public static class RuleMatcher
{
    private const string Allowed = "WorkflowType, WorkflowId, StartTime, TaskQueue and ExecutionStatus";

    /// <param name="now">NOW() değeri (kuralın oluşturulduğu an; her düğümde aynı olmalı).</param>
    /// <exception cref="VisibilityQueryException">Sorgu geçersiz ya da kuralda kullanılamayan bir alan içeriyor.</exception>
    public static Func<RuleSubject, bool> Compile(string query, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(query);
        var parsed = VisibilityQueries.Parse(query, null, now);
        if (parsed.GroupBy is not null)
        {
            throw Unsupported("'GROUP BY' clause");
        }
        return parsed.Where is null
            ? throw Unsupported("an empty query (it would match every workflow in the namespace)")
            : Compile(parsed.Where);
    }

    /// <summary>
    /// Activity kuralının workflow koşulu: boş sorgu namespace'in bütün workflow'larına uyar (Temporal workflow rule'unun
    /// <c>visibility_query</c>'si boş olabilir).
    /// </summary>
    public static Func<RuleSubject, bool> CompileOptional(string query, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(query);
        return string.IsNullOrWhiteSpace(query) ? static _ => true : Compile(query, now);
    }

    private static VisibilityQueryException Unsupported(string detail) =>
        new($"{VisibilityQueryException.NotSupported}: workflow rules do not support {detail}");

    private static Func<RuleSubject, bool> Compile(CatalogFilter filter)
    {
        switch (filter)
        {
            case CatalogAnd a:
                var (al, ar) = (Compile(a.Left), Compile(a.Right));
                return s => al(s) && ar(s);
            case CatalogOr o:
                var (ol, or) = (Compile(o.Left), Compile(o.Right));
                return s => ol(s) || or(s);
            case CatalogNot n:
                var inner = Compile(n.Inner);
                return s => !inner(s);
            case CatalogCompare c:
                var value = ValueOf(c.Column);
                var (op, right) = (c.Operator, c.Value);
                return s => Compare(value(s), right) is var order && op switch
                {
                    CatalogOperator.Equal => order == 0,
                    CatalogOperator.NotEqual => order != 0,
                    CatalogOperator.Less => order < 0,
                    CatalogOperator.LessOrEqual => order <= 0,
                    CatalogOperator.Greater => order > 0,
                    _ => order >= 0,
                };
            case CatalogIn i:
                var item = ValueOf(i.Column);
                var (values, notIn) = (i.Values, i.Negated);
                return s =>
                {
                    object v = item(s);
                    return values.Any(x => Compare(v, x) == 0) != notIn;
                };
            case CatalogBetween b:
                var ranged = ValueOf(b.Column);
                var (from, to, outside) = (b.From, b.To, b.Negated);
                return s =>
                {
                    object v = ranged(s);
                    return (Compare(v, from) >= 0 && Compare(v, to) <= 0) != outside;
                };
            case CatalogStartsWith p:
                var text = ValueOf(p.Column);
                var (prefix, notPrefix) = (p.Prefix, p.Negated);
                return s => ((string)text(s)).StartsWith(prefix, StringComparison.Ordinal) != notPrefix;
            case CatalogIsNull nil:
                _ = ValueOf(nil.Column); // yalnızca izin verilen alan; hepsi her zaman doludur
                bool known = nil.Negated;
                return _ => known;
            default:
                throw Unsupported($"this condition; allowed fields are {Allowed}");
        }
    }

    private static readonly object Running = (long)WorkflowExecutionStatus.Running;

    private static Func<RuleSubject, object> ValueOf(CatalogColumn column) => column.System
        ? column.Name switch
        {
            "workflow_type_name" => static s => s.WorkflowType,
            "workflow_id" => static s => s.WorkflowId,
            "task_queue" => static s => s.TaskQueue,
            "start_time" => static s => s.StartTime,
            "status" => static _ => Running,
            _ => throw Unsupported($"'{column.Name}'; allowed fields are {Allowed}"),
        }
        : throw Unsupported($"'{column.Name}'; allowed fields are {Allowed}");

    /// <summary>Sütun değeri ile sorgudaki değer (çözümleyici tipi denetledi).</summary>
    private static int Compare(object left, object right) => (left, right) switch
    {
        (string l, string r) => string.CompareOrdinal(l, r),
        (DateTimeOffset l, DateTimeOffset r) => l.CompareTo(r),
        (long l, long r) => l.CompareTo(r),
        (long l, double r) => ((double)l).CompareTo(r),
        _ => throw new InvalidOperationException($"Cannot compare {left.GetType().Name} with {right.GetType().Name}."),
    };
}
