using System.Globalization;
using System.Text;
using System.Text.Json;
using Seyir.Core.Ports;
using Temporalio.Api.Common.V1;

namespace Seyir.Core.Visibility;

/// <summary>
/// Doğrulama hatası (Temporal'ın mesajıyla). <paramref name="SizeLimit"/>: değer ya da toplam boyut sınırı aşıldı
/// (Temporal: ValidateSize; komutta workflow sonlandırılır, diğer hatalarda turn başarısız olur).
/// </summary>
public sealed record SearchAttributeError(string Message, bool SizeLimit = false);

/// <summary>Search attribute doğrulama sınırları (Temporal: frontend.searchAttributes* dinamik ayarları, varsayılanlar).</summary>
public sealed record SearchAttributeLimits(int MaxKeys = 100, int MaxValueBytes = 2 * 1024, int MaxTotalBytes = 40 * 1024)
{
    public static readonly SearchAttributeLimits Default = new();
}

/// <summary>
/// Realm'in search attribute şeması: kayıtlı özel attribute'lar (takma ad → sütun) ve Temporal'ın önceden tanımlı,
/// yazılabilir attribute'ları. Başlatma ve upsert değerlerini doğrular (Temporal: searchattribute.Validator) ve
/// görünürlük satırının sütun adlı JSON'unu üretir. Değerler olayda ve durumda takma adla saklanır; sütuna çeviri
/// görünürlük yazısında o anki eşlemeyle yapılır, kaydı silinmiş attribute'un değeri yazılmaz.
/// </summary>
public sealed class SearchAttributeSchema
{
    /// <summary>Kayıtlı özel attribute'u olmayan şema (görünürlük deposu olmayan kurulum).</summary>
    public static readonly SearchAttributeSchema Empty = new([]);

    /// <summary>Temporal'ın kabul edip Seyir'in sütun ayırmadığı önceden tanımlı attribute'lar: saklanır, sorgulanmaz.</summary>
    private static readonly Dictionary<string, CatalogValueType> PredefinedWithoutColumn = new(StringComparer.Ordinal)
    {
        ["BatcherNamespace"] = CatalogValueType.Keyword,
        ["TemporalPauseInfo"] = CatalogValueType.KeywordList,
        ["TemporalReportedProblems"] = CatalogValueType.KeywordList,
    };

    /// <summary>Temporal: sadefs.reserved; özel attribute adı olamaz.</summary>
    private static readonly HashSet<string> ReservedNames = new(StringComparer.Ordinal) { "NamespaceId", "MemoEncoding", "Memo", "VisibilityTaskKey" };

    private readonly Dictionary<string, CatalogColumn> _custom;

    public SearchAttributeSchema(IEnumerable<SearchAttributeAlias> aliases)
    {
        ArgumentNullException.ThrowIfNull(aliases);
        Aliases = [.. aliases.OrderBy(a => a.Name, StringComparer.Ordinal)];
        _custom = new Dictionary<string, CatalogColumn>(StringComparer.Ordinal);
        foreach (var alias in Aliases)
        {
            if (VisibilityQueries.PreallocatedColumns.TryGetValue(alias.Column, out var column) && column.Type == alias.Type)
            {
                _custom[alias.Name] = column;
            }
        }
    }

    public IReadOnlyList<SearchAttributeAlias> Aliases { get; }

    /// <summary>Sorgu çözümleyicisinin özel attribute sözlüğü (takma ad → ayrılmış sütun).</summary>
    public IReadOnlyDictionary<string, CatalogColumn> Custom => _custom;

    /// <summary>Temporal: sadefs.IsReserved; ayrıca ayrılmış sütun adları (takma ad sütunla karışmasın).</summary>
    public static bool IsReserved(string name)
    {
        ArgumentNullException.ThrowIfNull(name);
        return VisibilityQueries.IsSystemName(name)
            || VisibilityQueries.PredefinedAttributes.ContainsKey(name)
            || PredefinedWithoutColumn.ContainsKey(name)
            || ReservedNames.Contains(name)
            || name.StartsWith("Temporal", StringComparison.Ordinal)
            || VisibilityQueries.PreallocatedColumns.ContainsKey(name);
    }

    /// <summary>Temporal'ın ListSearchAttributes'ta döndüğü sistem ve önceden tanımlı attribute'lar.</summary>
    public static IEnumerable<(string Name, CatalogValueType Type)> SystemAttributes()
    {
        foreach (var name in new[]
                 {
                     "WorkflowId", "RunId", "WorkflowType", "StartTime", "ExecutionTime", "CloseTime", "ExecutionStatus", "TaskQueue",
                     "HistoryLength", "ExecutionDuration", "StateTransitionCount", "HistorySizeBytes", "ParentWorkflowId", "ParentRunId",
                     "RootWorkflowId", "RootRunId",
                 })
        {
            yield return (name, name switch
            {
                "StartTime" or "ExecutionTime" or "CloseTime" => CatalogValueType.Datetime,
                "HistoryLength" or "ExecutionDuration" or "StateTransitionCount" or "HistorySizeBytes" => CatalogValueType.Int,
                _ => CatalogValueType.Keyword,
            });
        }
        foreach (var (name, column) in VisibilityQueries.PredefinedAttributes)
        {
            yield return (name, column.Type);
        }
        foreach (var (name, type) in PredefinedWithoutColumn)
        {
            yield return (name, type);
        }
    }

    /// <summary>
    /// Değerlere tip metadata'sı eklenmiş kopya (Temporal 1.24+: sunucu tipsiz attribute'lara da şemadaki tipi yazar;
    /// SDK'lar typed attribute'ları bununla çözer). Şemada olmayan ya da boş değerli alanlar olduğu gibi kalır.
    /// </summary>
    public SearchAttributes WithTypes(SearchAttributes attributes)
    {
        ArgumentNullException.ThrowIfNull(attributes);
        var typed = attributes.Clone();
        foreach (var (name, payload) in typed.IndexedFields)
        {
            if (!IsEmptyValue(payload) && TryResolve(name, out var type, out _) && TypeName(type) is { } typeName)
            {
                payload.Metadata["type"] = Google.Protobuf.ByteString.CopyFromUtf8(typeName);
            }
        }
        return typed;
    }

    private static string? TypeName(CatalogValueType type) => type switch
    {
        CatalogValueType.Keyword => "Keyword",
        CatalogValueType.KeywordList => "KeywordList",
        CatalogValueType.Text => "Text",
        CatalogValueType.Int => "Int",
        CatalogValueType.Double => "Double",
        CatalogValueType.Bool => "Bool",
        CatalogValueType.Datetime => "Datetime",
        _ => null,
    };

    /// <summary>Yazılabilir attribute'un tipi ve (varsa) sütunu.</summary>
    private bool TryResolve(string name, out CatalogValueType type, out CatalogColumn? column)
    {
        if (_custom.TryGetValue(name, out var custom))
        {
            (type, column) = (custom.Type, custom);
            return true;
        }
        if (VisibilityQueries.PredefinedAttributes.TryGetValue(name, out var predefined))
        {
            (type, column) = (predefined.Type, predefined);
            return true;
        }
        column = null;
        return PredefinedWithoutColumn.TryGetValue(name, out type);
    }

    /// <summary>
    /// Başlatma ya da upsert değerlerini doğrular (Temporal: Validator.Validate + ValidateSize, mesajlar aynı); geçerliyse
    /// null. Boş değer (binary/null ya da boş liste) upsert'te alanı siler, her tipte geçerlidir.
    /// </summary>
    /// <param name="deletable">
    /// Kayıtsız olsa da silinebilecek adlar (run'da önceden duran, ör. kaydı sonradan kaldırılmış):
    /// yalnızca boş değerle (silme) kabul edilir.
    /// </param>
    public SearchAttributeError? Validate(SearchAttributes? attributes, SearchAttributeLimits limits, Func<string, bool>? deletable = null)
    {
        ArgumentNullException.ThrowIfNull(limits);
        if (attributes is null || attributes.IndexedFields.Count == 0)
        {
            return null;
        }
        if (attributes.IndexedFields.Count > limits.MaxKeys)
        {
            return new($"number of search attributes {attributes.IndexedFields.Count} exceeds limit {limits.MaxKeys}");
        }
        foreach (var (name, payload) in attributes.IndexedFields)
        {
            if (VisibilityQueries.IsSystemName(name))
            {
                return new($"{name} attribute can't be set in SearchAttributes");
            }
            if (!TryResolve(name, out var type, out _))
            {
                if (deletable is not null && deletable(name) && IsEmptyValue(payload))
                {
                    continue;
                }
                return new($"search attribute {name} is not defined");
            }
            if (!TryDecode(payload, type, out _))
            {
                return new($"invalid value for search attribute {name} of type {type}: {Printable(payload)}");
            }
        }
        foreach (var (name, payload) in attributes.IndexedFields)
        {
            if (payload.Data.Length > limits.MaxValueBytes)
            {
                return new($"search attribute {name} value size {payload.Data.Length} exceeds size limit {limits.MaxValueBytes}", SizeLimit: true);
            }
        }
        return TotalSizeError(attributes, limits);
    }

    /// <summary>Toplam boyut (Temporal: ValidateSize'ın toplam denetimi; upsert'te birleşmiş haline uygulanır).</summary>
    public static SearchAttributeError? TotalSizeError(SearchAttributes attributes, SearchAttributeLimits limits)
    {
        ArgumentNullException.ThrowIfNull(attributes);
        ArgumentNullException.ThrowIfNull(limits);
        int total = attributes.CalculateSize();
        return total > limits.MaxTotalBytes
            ? new($"total size of search attributes {total} exceeds size limit {limits.MaxTotalBytes}", SizeLimit: true)
            : null;
    }

    /// <summary>Ad şemada (özel ya da önceden tanımlı) yazılabilir bir attribute mı.</summary>
    public bool Defines(string name) => TryResolve(name, out _, out _);

    /// <summary>
    /// Boş değer: veri yok, <c>binary/null</c>, JSON <c>null</c> ya da boş liste (Temporal: MergeMapOfPayload alanı siler).
    /// </summary>
    public static bool IsEmptyValue(Payload? payload)
    {
        if (payload is null || payload.Data.IsEmpty)
        {
            return true;
        }
        if (payload.Metadata.TryGetValue("encoding", out var e) && e.ToStringUtf8() == "binary/null")
        {
            return true;
        }
        string text = payload.Data.Length <= 16 ? payload.Data.ToStringUtf8().Trim() : "";
        return text is "null" or "[]";
    }

    /// <summary>
    /// Görünürlük satırının search attribute JSON'u (sütun adıyla; Datetime Unix mikrosaniye, KeywordList her zaman dizi).
    /// Sütunu olmayan, kaydı silinmiş ya da çözülemeyen değerler atlanır; hiç değer yoksa null.
    /// </summary>
    public string? ToCatalogJson(SearchAttributes? attributes)
    {
        if (attributes is null || attributes.IndexedFields.Count == 0)
        {
            return null;
        }
        var buffer = new System.Buffers.ArrayBufferWriter<byte>();
        int written = 0;
        using (var writer = new Utf8JsonWriter(buffer))
        {
            writer.WriteStartObject();
            foreach (var (name, payload) in attributes.IndexedFields.OrderBy(f => f.Key, StringComparer.Ordinal))
            {
                if (!TryResolve(name, out var type, out var column) || column is null || !TryDecode(payload, type, out var value) || value is null)
                {
                    continue;
                }
                writer.WritePropertyName(column.Name);
                switch (value)
                {
                    case string s:
                        writer.WriteStringValue(s);
                        break;
                    case long l:
                        writer.WriteNumberValue(l);
                        break;
                    case double d:
                        writer.WriteNumberValue(d);
                        break;
                    case bool b:
                        writer.WriteBooleanValue(b);
                        break;
                    case DateTimeOffset t:
                        writer.WriteNumberValue((t.UtcTicks - DateTimeOffset.UnixEpoch.UtcTicks) / 10);
                        break;
                    case IReadOnlyList<string> list:
                        writer.WriteStartArray();
                        foreach (string item in list)
                        {
                            writer.WriteStringValue(item);
                        }
                        writer.WriteEndArray();
                        break;
                }
                written++;
            }
            writer.WriteEndObject();
        }
        return written == 0 ? null : Encoding.UTF8.GetString(buffer.WrittenSpan);
    }

    /// <summary>
    /// Payload'ı tipe göre çözer (Temporal: sadefs.DecodeValue, liste izni kapalı). <paramref name="value"/>: string,
    /// long, double, bool, DateTimeOffset, string listesi ya da boş değer için null.
    /// </summary>
    internal static bool TryDecode(Payload payload, CatalogValueType type, out object? value)
    {
        value = null;
        string encoding = payload.Metadata.TryGetValue("encoding", out var e) ? e.ToStringUtf8() : "";
        if (encoding == "binary/null")
        {
            return true;
        }
        if (encoding != "json/plain")
        {
            return false;
        }
        try
        {
            using var doc = JsonDocument.Parse(payload.Data.Memory);
            var root = doc.RootElement;
            if (root.ValueKind == JsonValueKind.Null)
            {
                return true;
            }
            if (type == CatalogValueType.KeywordList)
            {
                if (root.ValueKind != JsonValueKind.Array)
                {
                    return false;
                }
                var items = new List<string>(root.GetArrayLength());
                foreach (var item in root.EnumerateArray())
                {
                    if (item.ValueKind != JsonValueKind.String)
                    {
                        return false;
                    }
                    string text = item.GetString()!;
                    if (text.Contains('\0', StringComparison.Ordinal))
                    {
                        return false; // PostgreSQL jsonb NUL karakterini kabul etmez
                    }
                    items.Add(text);
                }
                value = items.Count == 0 ? null : items;
                return true;
            }
            if (root.ValueKind == JsonValueKind.Array)
            {
                // Temporal: tek elemanlı liste değerin kendisi, boş liste boş değer; çok elemanlı liste geçersiz.
                int count = root.GetArrayLength();
                if (count == 0)
                {
                    return true;
                }
                if (count > 1)
                {
                    return false;
                }
                root = root[0];
            }
            return TryScalar(root, type, out value);
        }
        catch (Exception ex) when (ex is JsonException or InvalidOperationException)
        {
            return false; // InvalidOperationException: eşsiz vekil karakter kaçışı (ör. "\ud800")
        }
    }

    private static bool TryScalar(JsonElement element, CatalogValueType type, out object? value)
    {
        value = null;
        switch (type)
        {
            case CatalogValueType.Keyword or CatalogValueType.Text when element.ValueKind == JsonValueKind.String:
                string text = element.GetString()!;
                value = text;
                return !text.Contains('\0', StringComparison.Ordinal); // PostgreSQL jsonb NUL karakterini kabul etmez
            case CatalogValueType.Int when element.ValueKind == JsonValueKind.Number && element.TryGetInt64(out long l):
                value = l;
                return true;
            case CatalogValueType.Double when element.ValueKind == JsonValueKind.Number && element.TryGetDouble(out double d) && double.IsFinite(d):
                value = d;
                return true;
            case CatalogValueType.Bool when element.ValueKind is JsonValueKind.True or JsonValueKind.False:
                value = element.GetBoolean();
                return true;
            case CatalogValueType.Datetime when element.ValueKind == JsonValueKind.String
                                                && VisibilityQueries.ParseRfc3339(element.GetString()!) is { } t:
                value = t;
                return true;
            default:
                return false;
        }
    }

    /// <summary>Hata mesajındaki değer: JSON metni (Temporal çözülmüş değeri yazar), değilse payload'ın kendisi.</summary>
    private static string Printable(Payload payload)
    {
        string encoding = payload.Metadata.TryGetValue("encoding", out var e) ? e.ToStringUtf8() : "";
        return encoding == "json/plain" && payload.Data.Length <= 256
            ? payload.Data.ToStringUtf8()
            : string.Create(CultureInfo.InvariantCulture, $"value from <{payload}>");
    }
}
