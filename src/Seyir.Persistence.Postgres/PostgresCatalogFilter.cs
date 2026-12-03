using Npgsql;
using NpgsqlTypes;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Postgres;

/// <summary>
/// <see cref="CatalogFilter"/>'ı PostgreSQL'e çevirir (Temporal: postgresql query converter). Değerler sıralı parametredir
/// (mevcut parametrelerin ardından numaralanır), sütun adları yalnızca çözümleyicinin bildiği sütunlardan gelir. Run
/// alanlarının zamanları timestamptz, search attribute zamanları Unix mikrosaniye. KeywordList JSONB içerme
/// (<c>@&gt;</c>); Text, <c>&lt;sütun&gt;_tsv</c> tsvector'ünde kelimelerden biri ('simple' yapılandırması). Liste ve metin
/// koşulu boş sütunda NULL değil FALSE'tur; böylece olumsuzlanmış biçim (<c>!=</c>, <c>NOT IN</c>, dıştan <c>NOT</c>) boş
/// satırları da kapsar (SQLite ile aynı). STARTS_WITH, LIKE önekidir (keyword sütunları COLLATE "C" olduğundan normal indeksler kullanılır).
/// Search attribute indeksleri kısmidir (<c>WHERE sütun IS NOT NULL</c>, bkz. şema): olumlu koşullar katı operatörlerle
/// (<c>=</c>, <c>&lt;</c>, <c>IN</c>, <c>LIKE</c>, <c>@&gt;</c>, <c>@@</c>) ve parametreyle yazılır, planlayıcı sütunun NULL
/// olmadığını buradan çıkarır ve indeksi kullanır; liste ve metin koşulları bunu ayrıca açıkça yazar. <c>IS NULL</c> bu
/// indeksleri kullanamaz.
/// </summary>
internal sealed class PostgresCatalogFilter(NpgsqlParameterCollection parameters)
{
    public string Render(CatalogFilter filter) => filter switch
    {
        CatalogAnd a => $"({Render(a.Left)} AND {Render(a.Right)})",
        CatalogOr o => $"({Render(o.Left)} OR {Render(o.Right)})",
        CatalogNot n => $"(NOT {Render(n.Inner)})",
        CatalogCompare c => $"{c.Column.Name} {Operator(c.Operator)} {Param(c.Column, c.Value)}",
        CatalogIn i => $"{i.Column.Name} {(i.Negated ? "NOT IN" : "IN")} ({string.Join(", ", i.Values.Select(v => Param(i.Column, v)))})",
        CatalogBetween b => $"{b.Column.Name} {(b.Negated ? "NOT BETWEEN" : "BETWEEN")} {Param(b.Column, b.From)} AND {Param(b.Column, b.To)}",
        CatalogIsNull n => $"{n.Column.Name} IS {(n.Negated ? "NOT NULL" : "NULL")}",
        CatalogStartsWith s => $"{(s.Negated ? "NOT " : "")}({s.Column.Name} LIKE {Text(LikePrefix(s.Prefix))})",
        CatalogListContains l => Negatable(l.Negated,
            $"{l.Column.Name} IS NOT NULL AND ({string.Join(" OR ", l.Values.Select(v => $"{l.Column.Name} @> jsonb_build_array({Text(v)}::text)"))})"),
        CatalogTextMatch t => Negatable(t.Negated,
            $"{t.Column.Name}_tsv IS NOT NULL AND {t.Column.Name}_tsv @@ ({string.Join(" || ", t.Tokens.Select(token => $"plainto_tsquery('simple', {Text(token)})"))})"),
        CatalogNone => "FALSE",
        _ => throw new NotSupportedException($"Unknown filter {filter.GetType().Name}."),
    };

    /// <summary>
    /// Koşul boş sütunda FALSE (<c>IS NOT NULL AND ...</c>: attribute yoksa KeywordList de tsvector de NULL); olumlu biçim
    /// kısmi indeksi kullanabilir, olumsuzlaması ve dıştan <c>NOT</c>'u boş satırı kapsar.
    /// </summary>
    private static string Negatable(bool negated, string condition) =>
        negated ? $"(NOT COALESCE(({condition}), FALSE))" : $"({condition})";

    /// <summary>LIKE kalıbı: önekteki <c>\</c>, <c>%</c>, <c>_</c> kaçışlanır (varsayılan kaçış karakteri ters bölü).</summary>
    private static string LikePrefix(string prefix) =>
        prefix.Replace("\\", "\\\\", StringComparison.Ordinal)
            .Replace("%", "\\%", StringComparison.Ordinal)
            .Replace("_", "\\_", StringComparison.Ordinal) + "%";

    private static string Operator(CatalogOperator op) => op switch
    {
        CatalogOperator.Equal => "=",
        CatalogOperator.NotEqual => "!=",
        CatalogOperator.Less => "<",
        CatalogOperator.LessOrEqual => "<=",
        CatalogOperator.Greater => ">",
        _ => ">=",
    };

    private string Text(string value) => Add(new NpgsqlParameter<string> { TypedValue = value });

    private string Param(CatalogColumn column, object value) => Add(value switch
    {
        DateTimeOffset t when column.System => new NpgsqlParameter<DateTimeOffset> { TypedValue = t.ToUniversalTime() },
        DateTimeOffset t => new NpgsqlParameter<long> { TypedValue = (t.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10 },
        Guid g => new NpgsqlParameter<Guid> { TypedValue = g },
        string s => new NpgsqlParameter<string> { TypedValue = s },
        long l when column.Type == CatalogValueType.Double => new NpgsqlParameter<double> { TypedValue = l },
        long l when column.Name == "status" => new NpgsqlParameter<short> { TypedValue = (short)l },
        long l => new NpgsqlParameter<long> { TypedValue = l },
        // Tam sayı sütunu ondalıkla: numeric'te kesin karşılaştırma; decimal'e sığmayan (1e30, sonsuz) double olarak.
        double d when column.Type == CatalogValueType.Int && Math.Abs(d) < 7.9e28 =>
            new NpgsqlParameter { NpgsqlDbType = NpgsqlDbType.Numeric, Value = (decimal)d },
        double d => new NpgsqlParameter<double> { TypedValue = d },
        bool b => new NpgsqlParameter<bool> { TypedValue = b },
        _ => throw new NotSupportedException($"Unsupported filter value {value.GetType().Name}."),
    });

    private string Add(NpgsqlParameter parameter)
    {
        parameters.Add(parameter);
        return "$" + parameters.Count.ToString(System.Globalization.CultureInfo.InvariantCulture);
    }
}
