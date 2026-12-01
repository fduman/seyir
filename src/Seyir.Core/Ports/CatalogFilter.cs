namespace Seyir.Core.Ports;

/// <summary>Görünürlük sütununun saklama tipi (Temporal: IndexedValueType; ExecutionStatus sayı olarak saklanır).</summary>
/// <remarks>Değerler kalıcıdır (search_attributes.value_type): sırası değiştirilmez, yeni tip sona eklenir.</remarks>
[System.Diagnostics.CodeAnalysis.SuppressMessage("Naming", "CA1720", Justification = "Temporal IndexedValueType adlari.")]
public enum CatalogValueType : byte
{
    Keyword = 0,
    KeywordList = 1,
    Text = 2,
    Int = 3,
    Double = 4,
    Bool = 5,
    Datetime = 6,
    /// <summary>Run kimliği (store'un uuid/bayt biçimi); değer <see cref="Guid"/>.</summary>
    RunId = 7,
}

/// <summary>
/// Sorgulanabilir bir görünürlük sütunu. <see cref="Name"/> tablodaki sütun adıdır ve yalnızca bilinen sütunlardan gelir
/// (sorgudan doğrudan alınmaz). <see cref="System"/>: run alanı (start_time, status ...); değilse search attribute'tan
/// türetilmiş sütun (Datetime orada Unix mikrosaniye).
/// </summary>
public sealed record CatalogColumn(string Name, CatalogValueType Type, bool System);

public enum CatalogOperator : byte
{
    Equal,
    NotEqual,
    Less,
    LessOrEqual,
    Greater,
    GreaterOrEqual,
}

/// <summary>
/// Çözümlenmiş ve tipleri denetlenmiş görünürlük filtresi (store SQL'e çevirir). Değerler sütun tipinin CLR karşılığı:
/// string, long, double, bool, DateTimeOffset (UTC) ya da Guid.
/// </summary>
public abstract record CatalogFilter;

public sealed record CatalogAnd(CatalogFilter Left, CatalogFilter Right) : CatalogFilter;

public sealed record CatalogOr(CatalogFilter Left, CatalogFilter Right) : CatalogFilter;

public sealed record CatalogNot(CatalogFilter Inner) : CatalogFilter;

public sealed record CatalogCompare(CatalogColumn Column, CatalogOperator Operator, object Value) : CatalogFilter;

public sealed record CatalogIn(CatalogColumn Column, IReadOnlyList<object> Values, bool Negated) : CatalogFilter;

public sealed record CatalogBetween(CatalogColumn Column, object From, object To, bool Negated) : CatalogFilter;

public sealed record CatalogIsNull(CatalogColumn Column, bool Negated) : CatalogFilter;

/// <summary>Keyword önek araması (Temporal: STARTS_WITH; tam, büyük/küçük harf duyarlı önek).</summary>
public sealed record CatalogStartsWith(CatalogColumn Column, string Prefix, bool Negated) : CatalogFilter;

/// <summary>KeywordList değerlerinden biri listede mi (Temporal: KeywordList için = ve IN).</summary>
public sealed record CatalogListContains(CatalogColumn Column, IReadOnlyList<string> Values, bool Negated) : CatalogFilter;

/// <summary>Text sütununda kelimelerden biri geçiyor mu (Temporal: tam metin, kelimeler arasında VEYA).</summary>
public sealed record CatalogTextMatch(CatalogColumn Column, IReadOnlyList<string> Tokens, bool Negated) : CatalogFilter;

/// <summary>Hiçbir satıra uymayan koşul (ör. geçersiz biçimde bir run kimliğiyle eşitlik).</summary>
public sealed record CatalogNone : CatalogFilter
{
    public static readonly CatalogNone Instance = new();
}
