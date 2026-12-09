using System.Text;
using MongoDB.Bson;
using Seyir.Core.Ports;

namespace Seyir.Persistence.Mongo;

/// <summary>
/// <see cref="CatalogFilter"/>'ı Mongo sorgusuna çevirir (PostgreSQL'deki <c>PostgresCatalogFilter</c>'ın karşılığı).
/// </summary>
/// <remarks>
/// SQL'in üç değerli mantığı korunur: boş (NULL) sütunda karşılaştırma ne doğru ne yanlıştır; <c>NOT</c> onu da dışarıda
/// bırakır. Mongo'da <c>$ne</c> ve <c>$nin</c> eksik alanı da eşleştirir, bu yüzden her koşulun iki çevirisi vardır:
/// <see cref="True"/> (koşulun DOĞRU olduğu belgeler) ve <see cref="False"/> (YANLIŞ olduğu belgeler); <c>NOT</c> ikisini
/// yer değiştirir, De Morgan ile <c>AND</c>/<c>OR</c> içeri taşınır. Liste (KeywordList) ve metin koşulları PostgreSQL'de
/// boş sütunda YANLIŞ'tır (iki değerli): olumsuzlamaları boş satırları da kapsar.
/// Sütun → alan: run alanları aynı adla, run kimliği <c>_id.u</c>, search attribute'lar <c>sa.&lt;sütun&gt;</c>, Text
/// sütunlarının kelimeleri <c>tok.&lt;sütun&gt;</c> (küçük harfli, harf ve rakam dizileri). Run alanı zamanları UTC tick,
/// search attribute zamanları Unix mikrosaniye (JSON'daki gibi).
/// </remarks>
internal static class MongoCatalogFilter
{
    /// <summary>Hiçbir belgeye uymayan sorgu.</summary>
    private static BsonDocument Nothing => new("_id", new BsonDocument("$in", new BsonArray()));

    /// <summary>Her belgeye uyan sorgu.</summary>
    private static BsonDocument Everything => new();

    public static BsonDocument True(CatalogFilter filter) => filter switch
    {
        CatalogAnd a => new BsonDocument("$and", new BsonArray { True(a.Left), True(a.Right) }),
        CatalogOr o => new BsonDocument("$or", new BsonArray { True(o.Left), True(o.Right) }),
        CatalogNot n => False(n.Inner),
        CatalogCompare c => Compare(c.Column, c.Operator, c.Value),
        CatalogIn i => i.Negated ? NotIn(i.Column, i.Values) : In(i.Column, i.Values),
        CatalogBetween b => b.Negated ? Outside(b.Column, b.From, b.To) : Between(b.Column, b.From, b.To),
        CatalogIsNull n => IsNull(n.Column, !n.Negated),
        CatalogStartsWith s => s.Negated ? NotStartsWith(s.Column, s.Prefix) : StartsWith(s.Column, s.Prefix),
        CatalogListContains l => l.Negated ? Nor(ListContains(l)) : ListContains(l),
        CatalogTextMatch t => t.Negated ? Nor(TextMatch(t)) : TextMatch(t),
        CatalogNone => Nothing,
        _ => throw new NotSupportedException($"Unknown filter {filter.GetType().Name}."),
    };

    public static BsonDocument False(CatalogFilter filter) => filter switch
    {
        CatalogAnd a => new BsonDocument("$or", new BsonArray { False(a.Left), False(a.Right) }),
        CatalogOr o => new BsonDocument("$and", new BsonArray { False(o.Left), False(o.Right) }),
        CatalogNot n => True(n.Inner),
        CatalogCompare c => Compare(c.Column, Negate(c.Operator), c.Value),
        CatalogIn i => i.Negated ? In(i.Column, i.Values) : NotIn(i.Column, i.Values),
        CatalogBetween b => b.Negated ? Between(b.Column, b.From, b.To) : Outside(b.Column, b.From, b.To),
        CatalogIsNull n => IsNull(n.Column, n.Negated),
        CatalogStartsWith s => s.Negated ? StartsWith(s.Column, s.Prefix) : NotStartsWith(s.Column, s.Prefix),
        CatalogListContains l => l.Negated ? ListContains(l) : Nor(ListContains(l)),
        CatalogTextMatch t => t.Negated ? TextMatch(t) : Nor(TextMatch(t)),
        CatalogNone => Everything,
        _ => throw new NotSupportedException($"Unknown filter {filter.GetType().Name}."),
    };

    /// <summary>Sütunun belge alanı.</summary>
    public static string Field(CatalogColumn column) =>
        column.System ? (column.Type == CatalogValueType.RunId ? "_id.u" : column.Name) : "sa." + column.Name;

    /// <summary>Text sütununun kelime dizisi alanı.</summary>
    public static string TokenField(string column) => "tok." + column;

    /// <summary>
    /// Metnin kelimeleri: harf ve rakam dizileri, küçük harfle (PostgreSQL'in 'simple' yapılandırmasına yakın; tireli
    /// sözcükler parçalarına ayrılır).
    /// </summary>
    public static List<string> Words(string text)
    {
        var words = new List<string>();
        var current = new StringBuilder();
        foreach (char ch in text)
        {
            if (char.IsLetterOrDigit(ch))
            {
                current.Append(char.ToLowerInvariant(ch));
            }
            else if (current.Length > 0)
            {
                words.Add(current.ToString());
                current.Clear();
            }
        }
        if (current.Length > 0)
        {
            words.Add(current.ToString());
        }
        return words;
    }

    /// <summary>Filtre değerini sütunun saklanan biçimine çevirir.</summary>
    public static BsonValue Value(CatalogColumn column, object value) => value switch
    {
        DateTimeOffset t when column.System => t.UtcTicks,
        DateTimeOffset t => (t.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10,
        Guid g => MongoKeys.Uuid(g),
        string s => s,
        long l => l,
        double d => d,
        bool b => b,
        _ => throw new NotSupportedException($"Unsupported filter value {value.GetType().Name}."),
    };

    private static BsonDocument Compare(CatalogColumn column, CatalogOperator op, object value)
    {
        var v = Value(column, value);
        return op switch
        {
            CatalogOperator.Equal => new BsonDocument(Field(column), v),
            // $ne eksik alanı da eşleştirirdi: boş sütun ne eşit ne değil.
            CatalogOperator.NotEqual => new BsonDocument(Field(column), new BsonDocument("$nin", new BsonArray { v, BsonNull.Value })),
            CatalogOperator.Less => Op(column, "$lt", v),
            CatalogOperator.LessOrEqual => Op(column, "$lte", v),
            CatalogOperator.Greater => Op(column, "$gt", v),
            _ => Op(column, "$gte", v),
        };
    }

    private static CatalogOperator Negate(CatalogOperator op) => op switch
    {
        CatalogOperator.Equal => CatalogOperator.NotEqual,
        CatalogOperator.NotEqual => CatalogOperator.Equal,
        CatalogOperator.Less => CatalogOperator.GreaterOrEqual,
        CatalogOperator.LessOrEqual => CatalogOperator.Greater,
        CatalogOperator.Greater => CatalogOperator.LessOrEqual,
        _ => CatalogOperator.Less,
    };

    private static BsonDocument Op(CatalogColumn column, string op, BsonValue v) => new(Field(column), new BsonDocument(op, v));

    private static BsonDocument In(CatalogColumn column, IReadOnlyList<object> values) =>
        new(Field(column), new BsonDocument("$in", new BsonArray(values.Select(v => Value(column, v)))));

    private static BsonDocument NotIn(CatalogColumn column, IReadOnlyList<object> values)
    {
        var list = new BsonArray(values.Select(v => Value(column, v))) { BsonNull.Value };
        return new BsonDocument(Field(column), new BsonDocument("$nin", list));
    }

    private static BsonDocument Between(CatalogColumn column, object from, object to) =>
        new(Field(column), new BsonDocument { { "$gte", Value(column, from) }, { "$lte", Value(column, to) } });

    private static BsonDocument Outside(CatalogColumn column, object from, object to) =>
        new("$or", new BsonArray { Op(column, "$lt", Value(column, from)), Op(column, "$gt", Value(column, to)) });

    /// <summary><paramref name="isNull"/>: sütun boş (alan yok) mu.</summary>
    private static BsonDocument IsNull(CatalogColumn column, bool isNull) =>
        isNull ? new BsonDocument(Field(column), BsonNull.Value) : new BsonDocument(Field(column), new BsonDocument("$ne", BsonNull.Value));

    /// <summary>Önek: başa bağlı, kaçışlanmış düzenli ifade (büyük/küçük harf duyarlı; indeks aralığına döner).</summary>
    private static BsonDocument StartsWith(CatalogColumn column, string prefix) =>
        new(Field(column), Prefix(prefix));

    /// <summary>Önekle başlamayan, dolu değerler (boş sütun SQL'deki gibi dışarıda).</summary>
    private static BsonDocument NotStartsWith(CatalogColumn column, string prefix) =>
        new(Field(column), new BsonDocument { { "$type", "string" }, { "$not", Prefix(prefix) } });

    /// <summary>Dizi alanında değerlerden biri: Mongo dizinin her öğesini karşılaştırır (çok anahtarlı indeks).</summary>
    private static BsonDocument ListContains(CatalogListContains l) =>
        new(Field(l.Column), new BsonDocument("$in", new BsonArray(l.Values)));

    /// <summary>Kelimelerden biri (VEYA); bir token birden çok kelimeye bölünürse hepsi (VE, PostgreSQL'deki plainto_tsquery).</summary>
    private static BsonDocument TextMatch(CatalogTextMatch t)
    {
        var any = new BsonArray();
        foreach (string token in t.Tokens)
        {
            var words = Words(token);
            if (words.Count > 0)
            {
                any.Add(new BsonDocument(TokenField(t.Column.Name), new BsonDocument("$all", new BsonArray(words))));
            }
        }
        return any.Count == 0 ? Nothing : new BsonDocument("$or", any);
    }

    /// <summary>Başa bağlı düzenli ifade; harf ve rakam dışındaki ASCII karakterler ters bölüyle kaçışlanır (PCRE'de hepsi düz karakterdir).</summary>
    private static BsonRegularExpression Prefix(string prefix)
    {
        var sb = new StringBuilder("^", prefix.Length * 2 + 1);
        foreach (char ch in prefix)
        {
            if (ch < 128 && !char.IsAsciiLetterOrDigit(ch))
            {
                sb.Append('\\');
            }
            sb.Append(ch);
        }
        return new BsonRegularExpression(sb.ToString());
    }

    private static BsonDocument Nor(BsonDocument inner) => new("$nor", new BsonArray { inner });
}
