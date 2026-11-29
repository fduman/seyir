using System.Text;
using Microsoft.Data.Sqlite;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Sqlite;

/// <summary>
/// <see cref="CatalogFilter"/>'ı SQLite'a çevirir (Temporal: sqlite query converter). Değerler parametredir, sütun adları
/// yalnızca çözümleyicinin bildiği sütunlardan gelir. Zamanlar Unix mikrosaniye; run kimliği bayt dizisi. KeywordList
/// JSON dizisi üzerinde <c>json_each</c>; Text, FTS5 tablosunda (<c>executions_visibility_fts_text</c>) kelimelerden biri.
/// Olumsuzlanmış liste ve metin koşulları sütunu boş satırları da kapsar (Temporal SQLite gibi: rowid NOT IN).
/// </summary>
internal sealed class SqliteCatalogFilter(SqliteCommand command)
{
    private int _next;

    public string Render(CatalogFilter filter) => filter switch
    {
        CatalogAnd a => $"({Render(a.Left)} AND {Render(a.Right)})",
        CatalogOr o => $"({Render(o.Left)} OR {Render(o.Right)})",
        CatalogNot n => $"(NOT {Render(n.Inner)})",
        CatalogCompare c => $"{c.Column.Name} {Operator(c.Operator)} {Param(c.Value)}",
        CatalogIn i => $"{i.Column.Name} {(i.Negated ? "NOT IN" : "IN")} ({string.Join(", ", i.Values.Select(v => Param(v)))})",
        CatalogBetween b => $"{b.Column.Name} {(b.Negated ? "NOT BETWEEN" : "BETWEEN")} {Param(b.From)} AND {Param(b.To)}",
        CatalogIsNull n => $"{n.Column.Name} IS {(n.Negated ? "NOT NULL" : "NULL")}",
        CatalogStartsWith s => StartsWith(s),
        CatalogListContains l =>
            $"{(l.Negated ? "NOT " : "")}EXISTS (SELECT 1 FROM json_each(executions_visibility.{l.Column.Name}) WHERE value IN ({string.Join(", ", l.Values.Select(Text))}))",
        CatalogTextMatch t =>
            $"executions_visibility.rowid {(t.Negated ? "NOT IN" : "IN")} (SELECT rowid FROM executions_visibility_fts_text WHERE executions_visibility_fts_text MATCH {Text(FtsQuery(t))})",
        CatalogNone => "0 = 1",
        _ => throw new NotSupportedException($"Unknown filter {filter.GetType().Name}."),
    };

    private string StartsWith(CatalogStartsWith s)
    {
        // LIKE SQLite'ta ASCII'de büyük/küçük harf duyarsız; önek karşılaştırması tam olsun. Olumlu biçimde önekin
        // aralığı da yazılır (col >= p AND col < üst sınır): BINARY karşılaştırma UTF-8 bayt, yani kod noktası sırası;
        // böylece sütun indeksi kullanılır, substr kesin denetim olarak kalır.
        string p = Text(s.Prefix);
        string match = $"substr({s.Column.Name}, 1, length({p})) = {p}";
        if (s.Negated)
        {
            return $"NOT ({match})";
        }
        return UpperBound(s.Prefix) is { } upper
            ? $"({s.Column.Name} >= {p} AND {s.Column.Name} < {Text(upper)} AND {match})"
            : match;
    }

    /// <summary>
    /// Önekle başlayan her metinden büyük en küçük metin: son kod noktası bir artırılır (taşarsa atılır); yoksa ya da önekte
    /// eşsiz vekil karakter varsa (UTF-8 sırası belirsiz) null.
    /// </summary>
    private static string? UpperBound(string prefix)
    {
        for (int i = 0; i < prefix.Length; i++)
        {
            if (char.IsSurrogate(prefix[i]))
            {
                if (!char.IsSurrogatePair(prefix, i))
                {
                    return null;
                }
                i++;
            }
        }
        var runes = prefix.EnumerateRunes().ToList();
        while (runes.Count > 0)
        {
            int last = runes[^1].Value;
            runes.RemoveAt(runes.Count - 1);
            if (last < 0x10FFFF)
            {
                int next = last + 1 == 0xD800 ? 0xE000 : last + 1;
                runes.Add(new Rune(next));
                return string.Concat(runes.Select(r => r.ToString()));
            }
        }
        return null;
    }

    /// <summary>FTS5 sorgusu: <c>Text01 : ("a" OR "b")</c>; tırnaklar ikilenir.</summary>
    private static string FtsQuery(CatalogTextMatch t)
    {
        var sb = new StringBuilder(t.Column.Name).Append(" : (");
        for (int i = 0; i < t.Tokens.Count; i++)
        {
            if (i > 0)
            {
                sb.Append(" OR ");
            }
            sb.Append('"').Append(t.Tokens[i].Replace("\"", "\"\"", StringComparison.Ordinal)).Append('"');
        }
        return sb.Append(')').ToString();
    }

    private static string Operator(CatalogOperator op) => op switch
    {
        CatalogOperator.Equal => "=",
        CatalogOperator.NotEqual => "!=",
        CatalogOperator.Less => "<",
        CatalogOperator.LessOrEqual => "<=",
        CatalogOperator.Greater => ">",
        _ => ">=",
    };

    private string Text(string value) => Add(value);

    private string Param(object value) => Add(value switch
    {
        DateTimeOffset t => SqliteCatalogStore.Micros(t),
        Guid g => g.ToByteArray(),
        bool b => b ? 1L : 0L,
        _ => value,
    });

    private string Add(object value)
    {
        string name = "$f" + _next++.ToString(System.Globalization.CultureInfo.InvariantCulture);
        command.Parameters.AddWithValue(name, value);
        return name;
    }
}
