using System.Globalization;
using System.Text.RegularExpressions;
using Seyir.Core.Ports;

namespace Seyir.Core.Visibility;

/// <summary>
/// Çevrilmiş görünürlük sorgusu: sorgunun kendi koşulu (<see cref="Where"/>, yoksa hepsi) ve sayım gruplaması.
/// <see cref="Filter"/> store'a giden koşuldur: sorgu TemporalNamespaceDivision'a hiç değinmiyorsa Temporal gibi
/// <c>TemporalNamespaceDivision IS NULL</c> eklenir (zamanlayıcı/batch gibi bölümlenmiş iş akışları düz listede çıkmaz).
/// </summary>
public sealed record VisibilityQuery(CatalogFilter? Where, CatalogColumn? GroupBy, bool MentionsNamespaceDivision)
{
    public CatalogFilter? Filter => MentionsNamespaceDivision
        ? Where
        : Where is null ? VisibilityQueries.DefaultNamespaceDivision : new CatalogAnd(Where, VisibilityQueries.DefaultNamespaceDivision);
}

/// <summary>
/// Görünürlük sorgusunu (Temporal: List/Count query) tipleri denetlenmiş bir <see cref="CatalogFilter"/>'a çevirir.
/// Kurallar ve hata mesajları Temporal'ın query converter'ınınkiler (common/persistence/visibility/store/query): önce
/// sütun çözülür, sonra değer tipi, sonra operatör denetlenir. ORDER BY ve LIMIT SQL visibility'de olduğu gibi
/// desteklenmez; GROUP BY yalnızca ExecutionStatus ve TemporalNamespaceDivision için.
/// </summary>
public static partial class VisibilityQueries
{
    private const string Keyword = "Keyword";

    /// <summary>Run alanları (Temporal: sadefs.system).</summary>
    private static readonly Dictionary<string, CatalogColumn> SystemColumns = new(StringComparer.Ordinal)
    {
        ["WorkflowId"] = new("workflow_id", CatalogValueType.Keyword, true),
        ["RunId"] = new("run_id", CatalogValueType.RunId, true),
        ["WorkflowType"] = new("workflow_type_name", CatalogValueType.Keyword, true),
        ["StartTime"] = new("start_time", CatalogValueType.Datetime, true),
        ["ExecutionTime"] = new("execution_time", CatalogValueType.Datetime, true),
        ["CloseTime"] = new("close_time", CatalogValueType.Datetime, true),
        [ExecutionStatus] = new("status", CatalogValueType.Int, true),
        ["TaskQueue"] = new("task_queue", CatalogValueType.Keyword, true),
        ["HistoryLength"] = new("history_length", CatalogValueType.Int, true),
        [ExecutionDuration] = new("execution_duration", CatalogValueType.Int, true),
        // Temporal sorgularıyla uyum için kabul edilir; Seyir durum geçişlerini saymaz, değer her zaman boştur (README).
        [StateTransitionCount] = new("state_transition_count", CatalogValueType.Int, true),
        ["HistorySizeBytes"] = new("history_size_bytes", CatalogValueType.Int, true),
        ["ParentWorkflowId"] = new("parent_workflow_id", CatalogValueType.Keyword, true),
        ["ParentRunId"] = new("parent_run_id", CatalogValueType.Keyword, true),
        ["RootWorkflowId"] = new("root_workflow_id", CatalogValueType.Keyword, true),
        ["RootRunId"] = new("root_run_id", CatalogValueType.Keyword, true),
    };

    /// <summary>Önceden tanımlı search attribute'lar (Temporal: sadefs.predefinedWhiteList; tabloda sütunu olanlar).</summary>
    private static readonly Dictionary<string, CatalogColumn> PredefinedColumns = new(StringComparer.Ordinal)
    {
        ["TemporalChangeVersion"] = new("TemporalChangeVersion", CatalogValueType.KeywordList, false),
        ["BinaryChecksums"] = new("BinaryChecksums", CatalogValueType.KeywordList, false),
        ["BuildIds"] = new("BuildIds", CatalogValueType.KeywordList, false),
        ["BatcherUser"] = new("BatcherUser", CatalogValueType.Keyword, false),
        ["TemporalScheduledStartTime"] = new("TemporalScheduledStartTime", CatalogValueType.Datetime, false),
        ["TemporalScheduledById"] = new("TemporalScheduledById", CatalogValueType.Keyword, false),
        ["TemporalSchedulePaused"] = new("TemporalSchedulePaused", CatalogValueType.Bool, false),
        ["TemporalPauseInfo"] = new("TemporalPauseInfo", CatalogValueType.KeywordList, false),
        [NamespaceDivision] = new("TemporalNamespaceDivision", CatalogValueType.Keyword, false),
    };

    /// <summary>Run alanı adı mı (Temporal: sadefs.system; search attribute olarak yazılamaz).</summary>
    internal static bool IsSystemName(string name) => SystemColumns.ContainsKey(name);

    /// <summary>Önceden tanımlı, yazılabilir search attribute'ların sütunları.</summary>
    internal static IReadOnlyDictionary<string, CatalogColumn> PredefinedAttributes => PredefinedColumns;

    /// <summary>Sorgu bölüme değinmediğinde eklenen koşul (Temporal: converter'ın varsayılan namespace division filtresi).</summary>
    public static readonly CatalogFilter DefaultNamespaceDivision = new CatalogIsNull(PredefinedColumns[NamespaceDivision], false);

    /// <summary>Özel search attribute'lar için önceden ayrılmış sütunlar (Temporal SQL: tip başına sayı).</summary>
    public static readonly IReadOnlyDictionary<string, CatalogColumn> PreallocatedColumns = BuildPreallocated();

    private const string ExecutionStatus = "ExecutionStatus";
    private const string ExecutionDuration = "ExecutionDuration";
    private const string StateTransitionCount = "StateTransitionCount";
    private const string NamespaceDivision = "TemporalNamespaceDivision";

    /// <summary>Bölüm search attribute'unun adı.</summary>
    public const string NamespaceDivisionName = NamespaceDivision;

    /// <summary>Standalone activity'lerin görünürlük bölümü (workflow listesine düşmez).</summary>
    public const string ActivityDivision = "__temporal_activity";

    /// <summary>Schedule'ların görünürlük bölümü (Temporal: TemporalScheduler).</summary>
    public const string ScheduleDivision = "TemporalScheduler";

    /// <summary>Batch işlerinin görünürlük bölümü (Temporal: batcher.NamespaceDivision).</summary>
    public const string BatchDivision = "TemporalBatcher";

    /// <summary>Batch işlerinin kayıtları (ListBatchOperations); <paramref name="runningOnly"/> ise yalnızca çalışanlar.</summary>
    public static CatalogFilter BatchFilter(bool runningOnly)
    {
        CatalogFilter division = new CatalogCompare(PredefinedColumns[NamespaceDivision], CatalogOperator.Equal, BatchDivision);
        return runningOnly
            ? new CatalogAnd(division, Parse("ExecutionStatus = 'Running'", null, DateTimeOffset.UnixEpoch).Where!)
            : division;
    }

    /// <summary>ListSchedules/CountSchedules sorgusu: workflow sorgu dili, ek olarak <c>ScheduleId</c>; yalnızca schedule bölümü.</summary>
    public static VisibilityQuery ParseScheduleQuery(string query, IReadOnlyDictionary<string, CatalogColumn>? customAttributes, DateTimeOffset now)
    {
        var aliases = new Dictionary<string, CatalogColumn>(StringComparer.Ordinal) { ["ScheduleId"] = SystemColumns["WorkflowId"] };
        if (customAttributes is not null)
        {
            foreach (var (name, column) in customAttributes)
            {
                aliases.TryAdd(name, column);
            }
        }
        var parsed = Parse(query, aliases, now);
        // Temporal: yalnızca çalışan schedule'lar (silinmiş ya da kapanmış olanın kaydı listelenmez).
        CatalogFilter division = new CatalogAnd(
            new CatalogCompare(PredefinedColumns[NamespaceDivision], CatalogOperator.Equal, ScheduleDivision),
            Parse("ExecutionStatus = 'Running'", aliases, now).Where!);
        return new VisibilityQuery(parsed.Where is null ? division : new CatalogAnd(parsed.Where, division), parsed.GroupBy, true);
    }

    /// <summary>
    /// ListActivityExecutions/CountActivityExecutions sorgusu: workflow sorgusuyla aynı dil, ek olarak <c>ActivityId</c> ve
    /// <c>ActivityType</c> (kaydın kimlik ve tür sütunları); yalnızca standalone activity bölümü.
    /// </summary>
    public static VisibilityQuery ParseActivityQuery(string query, IReadOnlyDictionary<string, CatalogColumn>? customAttributes, DateTimeOffset now)
    {
        var aliases = new Dictionary<string, CatalogColumn>(StringComparer.Ordinal)
        {
            ["ActivityId"] = SystemColumns["WorkflowId"],
            ["ActivityType"] = SystemColumns["WorkflowType"],
        };
        if (customAttributes is not null)
        {
            foreach (var (name, column) in customAttributes)
            {
                aliases.TryAdd(name, column);
            }
        }
        var parsed = Parse(query, aliases, now);
        CatalogFilter division = new CatalogCompare(PredefinedColumns[NamespaceDivision], CatalogOperator.Equal, ActivityDivision);
        return new VisibilityQuery(parsed.Where is null ? division : new CatalogAnd(parsed.Where, division), parsed.GroupBy, true);
    }

    private static Dictionary<string, CatalogColumn> BuildPreallocated()
    {
        var columns = new Dictionary<string, CatalogColumn>(StringComparer.Ordinal);
        void Add(string prefix, int count, CatalogValueType type)
        {
            for (int i = 1; i <= count; i++)
            {
                string name = prefix + i.ToString("00", CultureInfo.InvariantCulture);
                columns[name] = new CatalogColumn(name, type, false);
            }
        }
        Add("Bool", 3, CatalogValueType.Bool);
        Add("Datetime", 3, CatalogValueType.Datetime);
        Add("Double", 3, CatalogValueType.Double);
        Add("Int", 3, CatalogValueType.Int);
        Add("Keyword", 10, CatalogValueType.Keyword);
        Add("Text", 3, CatalogValueType.Text);
        Add("KeywordList", 3, CatalogValueType.KeywordList);
        return columns;
    }

    /// <summary>Sorguyu çevirir; <paramref name="customAttributes"/>: namespace'in kayıtlı özel attribute'ları (ad → sütun).</summary>
    /// <param name="now">NOW() değeri.</param>
    public static VisibilityQuery Parse(string query, IReadOnlyDictionary<string, CatalogColumn>? customAttributes, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(query);
        var resolver = new Resolver(customAttributes, now);
        var parsed = QueryParser.Parse(query.Trim());
        if (parsed.HasLimit)
        {
            throw NotSupported("'LIMIT' clause");
        }
        var filter = parsed.Where is null ? null : resolver.Convert(parsed.Where);
        if (parsed.GroupBy.Count > 1)
        {
            throw NotSupported("'GROUP BY' clause supports only a single field");
        }
        CatalogColumn? groupBy = null;
        foreach (string name in parsed.GroupBy)
        {
            var (column, _) = resolver.Column(name);
            if (name is not (ExecutionStatus or NamespaceDivision or "TemporalSchedulePaused"))
            {
                throw NotSupported($"'GROUP BY' clause is not supported for search attribute {name}");
            }
            groupBy = column;
        }
        foreach (var order in parsed.OrderBy)
        {
            var (column, _) = resolver.Column(order.Column);
            if (column.Type == CatalogValueType.Text)
            {
                throw NotSupported("unable to sort by search attribute type Text");
            }
        }
        if (parsed.OrderBy.Count > 0)
        {
            throw NotSupported("'ORDER BY' clause"); // Temporal: SQL visibility store
        }
        return new VisibilityQuery(filter, groupBy, resolver.SeenNamespaceDivision);
    }

    private static VisibilityQueryException NotSupported(string detail) => new($"{VisibilityQueryException.NotSupported}: {detail}");

    private static VisibilityQueryException Invalid(string detail) => new($"{VisibilityQueryException.InvalidExpression}: {detail}");

    private sealed class Resolver(IReadOnlyDictionary<string, CatalogColumn>? custom, DateTimeOffset now)
    {
        private int _textTokens;

        /// <summary>Sorgu (koşulda ya da GROUP BY'da) TemporalNamespaceDivision'ı kullandı.</summary>
        public bool SeenNamespaceDivision { get; private set; }

        public (CatalogColumn Column, string Alias) Column(string alias)
        {
            if (alias == NamespaceDivision)
            {
                SeenNamespaceDivision = true;
            }
            if (SystemColumns.TryGetValue(alias, out var system))
            {
                return (system, alias);
            }
            if (PredefinedColumns.TryGetValue(alias, out var predefined))
            {
                return (predefined, alias);
            }
            if (custom is not null && custom.TryGetValue(alias, out var registered))
            {
                return (registered, alias);
            }
            // Temporal: ayrılmış sütun adı doğrudan da kabul edilir (uyarıyla).
            if (PreallocatedColumns.TryGetValue(alias, out var preallocated))
            {
                return (preallocated, alias);
            }
            throw new VisibilityQueryException($"{VisibilityQueryException.InvalidSearchAttribute}: {alias}");
        }

        public CatalogFilter Convert(QExpr expr) => expr switch
        {
            QAnd a => new CatalogAnd(Convert(a.Left), Convert(a.Right)),
            QOr o => new CatalogOr(Convert(o.Left), Convert(o.Right)),
            QNot n => new CatalogNot(Convert(n.Inner)),
            QCompare c => Compare(c),
            QRange r => Range(r),
            QIs i => new CatalogIsNull(ColumnOf(i.Left).Column, i.NotNull),
            QBare { Operand: QNotColumn { Value: QFunction } } => throw NotSupported("function expression"),
            QBare => throw Invalid("incomplete expression"),
            _ => throw Invalid($"expression of type {expr.GetType().Name}"),
        };

        private (CatalogColumn Column, string Alias) ColumnOf(QOperand operand) => operand switch
        {
            QColumn c => Column(c.Name),
            QNotColumn { Value: QFunction } => throw Invalid("must be a column name but was *sqlparser.FuncExpr"),
            _ => throw Invalid("must be a column name but was *sqlparser.SQLVal"),
        };

        private CatalogFilter Compare(QCompare c)
        {
            var (column, alias) = ColumnOf(c.Left);
            var values = Value(c.Right, column, alias);
            string op = c.Operator;
            string type = TypeName(column, alias);
            bool supported = column.Type switch
            {
                CatalogValueType.KeywordList => op is "=" or "!=" or "in" or "not in",
                CatalogValueType.Text => op is "=" or "!=",
                CatalogValueType.Keyword when alias != ExecutionStatus => op is not ("like" or "not like"),
                _ => op is "=" or "!=" or "<" or "<=" or ">" or ">=" or "in" or "not in",
            };
            if (!supported)
            {
                throw NotSupported($"operator '{op.ToUpperInvariant()}' not supported for {type} type search attribute '{alias}'");
            }
            bool isList = op is "in" or "not in";
            if (isList != values is IReadOnlyList<object>)
            {
                throw Invalid(isList ? $"unexpected value type (expected tuple, got {Display(values)})" : "unexpected value type tuple");
            }
            switch (column.Type)
            {
                case CatalogValueType.KeywordList:
                    return new CatalogListContains(column, isList ? [.. ((IReadOnlyList<object>)values).Cast<string>()] : [(string)values],
                        op is "!=" or "not in");
                case CatalogValueType.Text:
                    var tokens = Tokens((string)values);
                    _textTokens += tokens.Count;
                    if (_textTokens > QueryParser.MaxValues)
                    {
                        throw Invalid($"query is too complex (more than {QueryParser.MaxValues} text tokens)");
                    }
                    return new CatalogTextMatch(column, tokens, op == "!=");
                case CatalogValueType.RunId:
                    return RunIdFilter(column, op, values);
            }
            if (op is "starts_with" or "not starts_with")
            {
                return new CatalogStartsWith(column, (string)values, op == "not starts_with");
            }
            if (isList)
            {
                return new CatalogIn(column, (IReadOnlyList<object>)values, op == "not in");
            }
            return new CatalogCompare(column, op switch
            {
                "=" => CatalogOperator.Equal,
                "!=" => CatalogOperator.NotEqual,
                "<" => CatalogOperator.Less,
                "<=" => CatalogOperator.LessOrEqual,
                ">" => CatalogOperator.Greater,
                _ => CatalogOperator.GreaterOrEqual,
            }, values);
        }

        /// <summary>
        /// Run kimliği store'da uuid; Temporal'da metin eşitliği. Yalnızca Temporal'ın yazdığı biçim (küçük harf, tireli)
        /// eşleşir; başka metin hiçbir run'a eşit değildir (hata değil).
        /// </summary>
        private static CatalogFilter RunIdFilter(CatalogColumn column, string op, object values)
        {
            static Guid? Parse(object v)
            {
                string text = (string)v;
                return Guid.TryParseExact(text, "D", out var g) && string.Equals(text, g.ToString("D"), StringComparison.Ordinal) ? g : null;
            }
            switch (op)
            {
                case "=" or "!=":
                    CatalogFilter eq = Parse(values) is { } g ? new CatalogCompare(column, CatalogOperator.Equal, g) : CatalogNone.Instance;
                    return op == "=" ? eq : new CatalogNot(eq);
                case "in" or "not in":
                    var ids = ((IReadOnlyList<object>)values).Select(Parse).Where(id => id is not null).Select(id => (object)id!.Value).ToList();
                    CatalogFilter any = ids.Count > 0 ? new CatalogIn(column, ids, false) : CatalogNone.Instance;
                    return op == "in" ? any : new CatalogNot(any);
                default:
                    throw NotSupported($"operator '{op.ToUpperInvariant()}' not supported for search attribute 'RunId'");
            }
        }

        private CatalogBetween Range(QRange r)
        {
            var (column, alias) = ColumnOf(r.Left);
            if (column.Type is not (CatalogValueType.Datetime or CatalogValueType.Double or CatalogValueType.Int or CatalogValueType.Keyword)
                || alias == ExecutionStatus)
            {
                throw Invalid($"cannot do range condition on search attribute '{alias}' of type {TypeName(column, alias)}");
            }
            var from = Value(r.From, column, alias);
            var to = Value(r.To, column, alias);
            if (from is IReadOnlyList<object> || to is IReadOnlyList<object>)
            {
                throw Invalid("unexpected value type tuple");
            }
            return new CatalogBetween(column, from, to, r.Negated);
        }

        private static List<string> Tokens(string text) => [.. text.Split(' ', StringSplitOptions.RemoveEmptyEntries)];

        /// <summary>Değeri çözer ve sütun tipine göre denetler; demet için liste döner.</summary>
        private object Value(QValue value, CatalogColumn column, string alias)
        {
            switch (value)
            {
                case QTuple t:
                    return t.Items.Select(i => i is QTuple ? throw Invalid("unexpected value type ValTuple") : Value(i, column, alias)).ToList();
                case QUnary u:
                    if (u.Operator == '~')
                    {
                        throw NotSupported("unary operator \"~\"");
                    }
                    if (u.Inner is not QNumber operand)
                    {
                        throw Invalid($"unary operator not supported in \"{Show(u)}\"");
                    }
                    object number = Literal(operand);
                    if (u.Operator == '-')
                    {
                        number = number is long l ? -l : (object)(-(double)number);
                    }
                    return Check(number, column, alias);
                case QFunction or QBinary:
                    if (column.Type != CatalogValueType.Datetime)
                    {
                        throw NotSupported(value is QFunction
                            ? "function calls are only supported with Datetime search attributes"
                            : "binary operators are only supported with Datetime search attributes");
                    }
                    return DatetimeExpression(value);
                case QColumnValue c:
                    throw NotSupported($"column name on the right side of comparison expression (did you forget to quote \"{c.Name}\"?)");
                case QString s:
                    return Check(s.Value, column, alias);
                case QNumber n:
                    return Check(Literal(n), column, alias);
                case QBool b:
                    return Check(b.Value, column, alias);
                default:
                    throw Invalid($"unexpected value type {value.GetType().Name}");
            }
        }

        private static object Literal(QNumber n)
        {
            if (!n.IsFloat && long.TryParse(n.Text, NumberStyles.None, CultureInfo.InvariantCulture, out long l))
            {
                return l;
            }
            if (double.TryParse(n.Text, NumberStyles.Float, CultureInfo.InvariantCulture, out double d))
            {
                return d;
            }
            throw Invalid($"unable to parse value \"{n.Text}\"");
        }

        private DateTimeOffset DatetimeExpression(QValue value)
        {
            switch (value)
            {
                case QFunction f:
                    return Now(f);
                case QBinary { Left: QFunction f } b:
                    var at = Now(f);
                    string? offset = b.Right switch
                    {
                        QString s => s.Value,
                        QNumber { IsFloat: false } n => n.Text,
                        _ => null,
                    };
                    if (offset is null)
                    {
                        throw Invalid($"duration offset in \"{Show(b)}\" must be a quoted string or integer nanoseconds, e.g. NOW() - '5h' or NOW() - 300000000000");
                    }
                    if (!TryParseDuration(offset, out var duration))
                    {
                        throw Invalid($"invalid duration in \"{Show(b)}\"");
                    }
                    try
                    {
                        return b.Operator == '-' ? at - duration : at + duration;
                    }
                    catch (ArgumentOutOfRangeException)
                    {
                        throw Invalid($"datetime out of range in \"{Show(b)}\"");
                    }
                default:
                    throw NotSupported($"expression \"{Show(value)}\", only NOW() and NOW() +/- 'duration' are supported");
            }
        }

        private DateTimeOffset Now(QFunction f) =>
            f.Name.Equals("now", StringComparison.OrdinalIgnoreCase) && f.Arguments.Count == 0
                ? now.ToUniversalTime()
                : throw NotSupported($"function \"{Show(f)}\"");

        private static object Check(object value, CatalogColumn column, string alias)
        {
            if (alias == ExecutionStatus)
            {
                return StatusOf(value);
            }
            if (alias == ExecutionDuration)
            {
                return value switch
                {
                    long l => l,
                    string s => TryParseDurationNanos(s, out long nanos) ? nanos : throw Invalid($"invalid duration value for search attribute {alias}: {s}"),
                    _ => throw TypeError(value, column, alias),
                };
            }
            switch (column.Type)
            {
                case CatalogValueType.Int or CatalogValueType.Double: // Temporal da Int sütunu kesirli sayıyla karşılaştırır
                    return value is long or double ? value : throw TypeError(value, column, alias);
                case CatalogValueType.Bool:
                    return value is bool ? value : throw TypeError(value, column, alias);
                case CatalogValueType.Datetime:
                    return value switch
                    {
                        long nanos => DateTimeOffset.UnixEpoch.AddTicks(nanos / 100),
                        string s => ParseRfc3339(s) ?? throw Invalid($"unable to parse datetime '{s}'"),
                        _ => throw TypeError(value, column, alias),
                    };
                case CatalogValueType.Text:
                    return value is string text
                        ? string.IsNullOrWhiteSpace(text) ? throw Invalid($"no tokens found filtering on Text type search attribute {alias}") : text
                        : throw TypeError(value, column, alias);
                default: // Keyword, KeywordList, RunId
                    return value is string ? value : throw TypeError(value, column, alias);
            }
        }

        private static readonly Dictionary<string, Temporalio.Api.Enums.V1.WorkflowExecutionStatus> StatusNames =
            Enum.GetValues<Temporalio.Api.Enums.V1.WorkflowExecutionStatus>().ToDictionary(v => v.ToString(), StringComparer.Ordinal);

        private static long StatusOf(object value)
        {
            switch (value)
            {
                case long l:
                    return l is >= 0 and <= int.MaxValue && Enum.IsDefined(typeof(Temporalio.Api.Enums.V1.WorkflowExecutionStatus), (int)l)
                        ? l
                        : throw Invalid($"invalid {ExecutionStatus} value {l}");
                case string s:
                    // Tam ad: Enum.TryParse virgüllü adları birleştirir ('Running,Completed' → Failed) ve boşluğu kırpar.
                    return StatusNames.TryGetValue(s, out var status)
                        ? (long)status
                        : throw Invalid($"invalid {ExecutionStatus} value '{s}'");
                default:
                    throw Invalid($"unexpected value type {GoType(value)} for search attribute {ExecutionStatus}");
            }
        }

        private static VisibilityQueryException TypeError(object value, CatalogColumn column, string alias) =>
            Invalid($"invalid value type for search attribute {alias} of type {TypeName(column, alias)}: {Display(value)} (type: {GoType(value)})");

        private static string TypeName(CatalogColumn column, string alias) =>
            alias == ExecutionStatus ? Keyword : column.Type == CatalogValueType.RunId ? Keyword : column.Type.ToString();

        private static string GoType(object value) => value switch
        {
            long => "int64",
            double => "float64",
            bool => "bool",
            string => "string",
            _ => value.GetType().Name,
        };

        private static string Display(object value) => value switch
        {
            string s => "\"" + s + "\"",
            bool b => b ? "true" : "false",
            double d => d.ToString("R", CultureInfo.InvariantCulture),
            IFormattable f => f.ToString(null, CultureInfo.InvariantCulture),
            _ => value.ToString() ?? "",
        };

        private static string Show(QValue value) => value switch
        {
            QString s => "'" + s.Value.Replace("'", "''", StringComparison.Ordinal) + "'",
            QNumber n => n.Text,
            QBool b => b.Value ? "true" : "false",
            QUnary u => u.Operator + Show(u.Inner),
            QBinary b => $"{Show(b.Left)} {b.Operator} {Show(b.Right)}",
            QFunction f => $"{f.Name}({string.Join(", ", f.Arguments.Select(Show))})",
            QColumnValue c => c.Name,
            QTuple t => "(" + string.Join(", ", t.Items.Select(Show)) + ")",
            _ => value.ToString() ?? "",
        };
    }

    /// <summary>
    /// Temporal: query.ParseDurationStr. Tam sayı nanosaniye; Go süresi (<c>300ms</c>, <c>-1.5h</c>, <c>2h45m</c>, gün için
    /// <c>d</c>); ya da <c>hh:mm:ss</c>. Go gibi int64 nanosaniyeye sığmayan süre geçersizdir.
    /// </summary>
    public static bool TryParseDuration(string text, out TimeSpan duration)
    {
        bool ok = TryParseDurationNanos(text, out long nanos);
        duration = TimeSpan.FromTicks(nanos / 100);
        return ok;
    }

    /// <summary><see cref="TryParseDuration"/>, nanosaniye olarak (ExecutionDuration'ın saklama birimi).</summary>
    public static bool TryParseDurationNanos(string text, out long nanos)
    {
        ArgumentNullException.ThrowIfNull(text);
        if (long.TryParse(text, NumberStyles.AllowLeadingSign, CultureInfo.InvariantCulture, out nanos))
        {
            return true;
        }
        nanos = 0;
        if (GoDuration().Match(text) is { Success: true } m)
        {
            double totalNanos = 0;
            foreach (Capture part in m.Groups["part"].Captures)
            {
                var pm = GoDurationPart().Match(part.Value);
                double amount = double.Parse(pm.Groups[1].Value, CultureInfo.InvariantCulture);
                totalNanos += amount * pm.Groups[2].Value switch
                {
                    "ns" => 1,
                    "us" or "µs" or "μs" => 1e3,
                    "ms" => 1e6,
                    "s" => 1e9,
                    "m" => 60e9,
                    "h" => 3600e9,
                    _ => 86400e9, // d
                };
            }
            // 2^63 tam olarak temsil edilir; altı int64'e sığar.
            if (!(totalNanos < 9.223372036854775807e18))
            {
                return false;
            }
            nanos = (long)totalNanos;
            if (m.Groups["sign"].Value == "-")
            {
                nanos = -nanos;
            }
            return true;
        }
        if (HhMmSs().Match(text) is { Success: true } h
            && long.TryParse(h.Groups[1].Value, NumberStyles.None, CultureInfo.InvariantCulture, out long hours)
            && int.Parse(h.Groups[2].Value, CultureInfo.InvariantCulture) is var minutes and <= 59
            && int.Parse(h.Groups[3].Value, CultureInfo.InvariantCulture) is var seconds and <= 59
            && hours <= (long.MaxValue / 1_000_000_000L - 3599) / 3600)
        {
            nanos = ((hours * 3600) + (minutes * 60) + seconds) * 1_000_000_000L;
            return true;
        }
        return false;
    }

    [GeneratedRegex(@"^(?<sign>[+-]?)(?:(?<part>(?:\d+(?:\.\d*)?|\.\d+)(?:ns|us|µs|μs|ms|s|m|h|d)))+$", RegexOptions.CultureInvariant)]
    private static partial Regex GoDuration();

    [GeneratedRegex(@"^((?:\d+(?:\.\d*)?|\.\d+))(ns|us|µs|μs|ms|s|m|h|d)$", RegexOptions.CultureInvariant)]
    private static partial Regex GoDurationPart();

    /// <summary>Temporal: Sscanf("%d:%d:%d"); dakika ve saniye 0-59, tek haneli de olabilir.</summary>
    [GeneratedRegex(@"^(\d{1,19}):(\d{1,2}):(\d{1,2})$", RegexOptions.CultureInvariant)]
    private static partial Regex HhMmSs();

    /// <summary>
    /// RFC 3339 (Temporal: time.RFC3339Nano; saat dilimi zorunlu). Kesir en çok 9 hane; .NET'in 7 haneli tik
    /// çözünürlüğüne kırpılır.
    /// </summary>
    public static DateTimeOffset? ParseRfc3339(string text)
    {
        ArgumentNullException.ThrowIfNull(text);
        var m = Rfc3339().Match(text);
        if (!m.Success)
        {
            return null;
        }
        string fraction = m.Groups[2].Success ? m.Groups[2].Value : "";
        if (fraction.Length > 8)
        {
            fraction = fraction[..8]; // nokta + 7 hane
        }
        string normalized = m.Groups[1].Value + fraction + (m.Groups[3].Value == "Z" ? "+00:00" : m.Groups[3].Value);
        return DateTimeOffset.TryParseExact(normalized, ["yyyy-MM-ddTHH:mm:sszzz", "yyyy-MM-ddTHH:mm:ss.FFFFFFFzzz"], CultureInfo.InvariantCulture,
            DateTimeStyles.None, out var t)
            ? t.ToUniversalTime()
            : null;
    }

    [GeneratedRegex(@"^(\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2})(\.\d{1,9})?(Z|[+-]\d{2}:\d{2})$", RegexOptions.CultureInvariant)]
    private static partial Regex Rfc3339();
}
