namespace Seyir.Core.Ports;

/// <summary>
/// Bir run'ın görünürlük kaydı (Temporal: executions_visibility satırı). Sorgulanan alanlar ayrı sütunlara yazılır;
/// <see cref="Info"/> listede dönen <c>WorkflowExecutionInfo</c>'nun kodlanmış hali (store çözmez).
/// </summary>
/// <param name="Version">Run'ın durum sürümü: daha eski sürümlü bir yazı (geç işlenen kuyruk görevi) yeniyi ezmez.</param>
/// <param name="HistoryLength">Yalnızca kapanmış run'da (Temporal: kapanışta yazılır).</param>
/// <param name="ExecutionDurationNanos">Kapanış - başlangıç, nanosaniye (Temporal: ExecutionDuration); yalnızca kapanmışta.</param>
/// <param name="SearchAttributes">Search attribute'lar, sütun adıyla JSON nesnesi (ör. <c>{"Keyword01":"a"}</c>); yoksa null.</param>
public sealed record CatalogEntry(
    RealmId Realm,
    string FlowId,
    Guid RunId,
    long Version,
    string WorkflowType,
    string TaskQueue,
    int Status,
    DateTimeOffset StartTime,
    DateTimeOffset ExecutionTime,
    DateTimeOffset? CloseTime,
    long? HistoryLength,
    long? HistorySizeBytes,
    long? ExecutionDurationNanos,
    string? ParentFlowId,
    string? ParentRunId,
    string RootFlowId,
    string RootRunId,
    string? SearchAttributes,
    Blob Info)
{
    /// <summary>Kalıcı durum geçişi sayısı; yalnızca kapanmış run'da (Temporal: kapanışta yazılır).</summary>
    public long? StateTransitionCount { get; init; }
}

/// <summary>
/// Sayfa sınırı: varsayılan sıradaki son satır (Temporal SQL: kapanış zamanı azalan, çalışanlar önde; başlangıç
/// azalan; run kimliği azalan).
/// </summary>
public readonly record struct CatalogCursor(DateTimeOffset? CloseTime, DateTimeOffset StartTime, Guid RunId);

/// <param name="Filter">Görünürlük sorgusunun filtresi; null ise realm'deki bütün kayıtlar.</param>
public sealed record CatalogListRequest(RealmId Realm, int PageSize, CatalogCursor? After, CatalogFilter? Filter = null);

/// <param name="GroupBy">Gruplanacak sütun (Temporal: GROUP BY ExecutionStatus); null ise yalnızca toplam.</param>
public sealed record CatalogCountRequest(RealmId Realm, CatalogFilter? Filter = null, CatalogColumn? GroupBy = null);

/// <summary>Grup değeri sütunun saklanan değeri (status için sayı); sütunu boş satırların grubu null.</summary>
public sealed record CatalogGroup(object? Value, long Count);

public sealed record CatalogCount(long Count, IReadOnlyList<CatalogGroup> Groups);

/// <summary><see cref="Next"/> null ise sonraki sayfa yok.</summary>
public sealed record CatalogPage(IReadOnlyList<Blob> Executions, CatalogCursor? Next);

/// <summary>
/// Bir realm'e kayıtlı özel search attribute: takma ad, önceden ayrılmış sütun (ör. <c>Keyword01</c>) ve tip
/// (Temporal SQL: namespace'in CustomSearchAttributeAliases eşlemesi).
/// </summary>
public sealed record SearchAttributeAlias(string Name, string Column, CatalogValueType Type);

/// <summary>Kaldırılmış bir takma adın sütunu: değerleri temizlenene kadar yeniden verilmez.</summary>
public sealed record SearchAttributeScrub(RealmId Realm, string Column, string Name, CatalogValueType Type, DateTimeOffset RemovedAt);

/// <summary>
/// Kayıtlı bir namespace (Temporal: namespace kaydı). <see cref="Id"/> ilk kayıtta addan türetilir
/// (<see cref="RealmNames.IdOf"/>; kayıt zorunlu olmadan önce yazılmış veri buna bağlıdır), o kimlik daha önce
/// kullanılmışsa rastgeledir. <see cref="Version"/> iyimser eşzamanlılık için her güncellemede artar.
/// </summary>
/// <param name="Data">Kullanıcı verisi (Temporal: NamespaceInfo.data).</param>
/// <param name="FormerName">Silinen namespace'in eski adı (ad silmede boşaltılır).</param>
/// <param name="PurgedAt">Silinen namespace'in bütün kayıtları (run'lar, görünürlük, lane'ler) temizlendi.</param>
public sealed record NamespaceRecord(
    RealmId Id,
    string Name,
    Temporalio.Api.Enums.V1.NamespaceState State,
    string Description,
    string OwnerEmail,
    TimeSpan Retention,
    IReadOnlyDictionary<string, string> Data,
    long Version,
    DateTimeOffset CreatedAt,
    DateTimeOffset UpdatedAt,
    string? FormerName = null,
    DateTimeOffset? DeletedAt = null,
    DateTimeOffset? PurgedAt = null);

/// <summary>
/// Görünürlük deposu (Temporal: visibility store). Yazılar kuyruk işleyicisinden gelir, en az bir kez.
/// <see cref="UpsertAsync"/> ve <see cref="DeleteExecutionAsync"/> dayanıklı commit edilmeli (eşzamansız commit yasak):
/// dönüşlerinden sonra kaynakları olan catalog task'ı silinir. Veritabanı çöküp süreç ayakta kalırsa kaybolan bir
/// eşzamansız yazının kaynağı, çökme sonrasında yapılan dayanıklı bir silmeyle yok olabilir ve kayıt kalıcı olarak
/// bayat kalır.
/// </summary>
public interface ICatalogStore
{
    /// <summary>Satırı ekler ya da (daha yeni ya da eşit sürümlüyse) günceller; eski sürüm sessizce yok sayılır.</summary>
    ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct);

    /// <summary>
    /// <see cref="UpsertAsync"/>'in toplu hâli: satırlar tek dayanıklı commit'te yazılır (catalog işleyicisi bir sayfanın
    /// farklı run'larını böyle yazar; senkron gereken commit sayısı düşer). Aynı run birden çok kez verilebilir; sürüm kuralı
    /// satır başına uygulanır. Atomiktir: hata verirse hiçbiri yazılmamış sayılır. Varsayılan uygulama tek tek yazar.
    /// </summary>
    async ValueTask UpsertManyAsync(IReadOnlyList<CatalogEntry> entries, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(entries);
        foreach (var entry in entries)
        {
            await UpsertAsync(entry, ct);
        }
    }

    /// <summary>Run'ın görünürlük kaydını siler (run silindi; Temporal: DeleteWorkflowExecution). Kayıt yoksa bir şey yapmaz.</summary>
    ValueTask DeleteExecutionAsync(RealmId realm, Guid runId, CancellationToken ct);

    ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct);

    ValueTask<CatalogCount> CountAsync(CatalogCountRequest request, CancellationToken ct);

    /// <summary>Realm'e kayıtlı özel search attribute'lar (Temporal: namespace'in takma ad eşlemesi).</summary>
    ValueTask<IReadOnlyList<SearchAttributeAlias>> ListSearchAttributesAsync(RealmId realm, CancellationToken ct);

    /// <summary>
    /// Kayıtları hep birlikte ekler; bir ad ya da sütun realm'de zaten kullanılıyorsa (eşzamanlı kayıt) hiçbirini
    /// eklemeden false döner. Eklenen sütunların temizlik işaretleri aynı transaction'da silinir (kaldırılıp aynı ad ve
    /// tiple yeniden eklenen attribute sütununu ve değerlerini geri alır).
    /// </summary>
    ValueTask<bool> AddSearchAttributesAsync(RealmId realm, IReadOnlyList<SearchAttributeAlias> aliases, CancellationToken ct);

    /// <summary>
    /// Kayıtları siler (olmayanlar yok sayılır) ve sütunlarını temizlenecek diye işaretler (aynı transaction'da): sütundaki
    /// eski değerler <see cref="ScrubSearchAttributeColumnAsync"/> ile silinene kadar sütun yeniden verilmez.
    /// </summary>
    ValueTask RemoveSearchAttributesAsync(RealmId realm, IReadOnlyCollection<string> names, CancellationToken ct);

    /// <summary>Temizlenmeyi bekleyen sütunlar (bütün realm'ler; küçük tablo).</summary>
    ValueTask<IReadOnlyList<SearchAttributeScrub>> ListSearchAttributeScrubsAsync(CancellationToken ct);

    /// <summary>
    /// Sütun hâlâ temizlenecek diye işaretliyse realm'in en çok <paramref name="limit"/> görünürlük kaydından değerini
    /// siler, silinen sayıyı döner (işaret yoksa 0: bu arada aynı attribute yeniden eklenmiş olabilir). Değer kalmadıysa ve
    /// işaret <paramref name="settle"/>'dan eskiyse (deponun saatiyle) işaret de silinir: sütun yeniden verilebilir.
    /// </summary>
    ValueTask<int> ScrubSearchAttributeColumnAsync(RealmId realm, string column, int limit, TimeSpan settle, CancellationToken ct);

    /// <summary>Bütün namespace kayıtları (silinmişler dahil; küçük tablo, düğümler bellekte tutar).</summary>
    ValueTask<IReadOnlyList<NamespaceRecord>> ListNamespacesAsync(CancellationToken ct);

    /// <summary>Kaydı ekler; kimlik ya da ad zaten kullanılıyorsa eklemeden false döner.</summary>
    ValueTask<bool> InsertNamespaceAsync(NamespaceRecord record, CancellationToken ct);

    /// <summary>
    /// Kaydı günceller (sürümü <paramref name="record"/>'unki olur); saklanan sürüm <paramref name="expectedVersion"/>
    /// değilse ya da yeni ad başka kayıtta kullanılıyorsa değiştirmeden false döner.
    /// </summary>
    ValueTask<bool> UpdateNamespaceAsync(NamespaceRecord record, long expectedVersion, CancellationToken ct);

    /// <summary>Silinen namespace'in bir cell'deki run'ları temizlendi (idempotent).</summary>
    ValueTask MarkCellPurgedAsync(RealmId realm, CellId cell, CancellationToken ct);

    /// <summary>Silinen namespace'in run'ları temizlenmiş cell sayısı.</summary>
    ValueTask<int> CountPurgedCellsAsync(RealmId realm, CancellationToken ct);

    /// <summary>
    /// Realm'in en fazla <paramref name="limit"/> görünürlük kaydını siler ve silinen sayıyı döner; kayıt kalmadıysa
    /// realm'in search attribute eşlemesini de siler (namespace silme; büyük realm'ler parça parça).
    /// </summary>
    ValueTask<int> DeleteRealmVisibilityAsync(RealmId realm, int limit, CancellationToken ct);
}
