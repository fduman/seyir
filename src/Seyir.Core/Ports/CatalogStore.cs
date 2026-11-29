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
    Blob Info);

/// <summary>
/// Sayfa sınırı: varsayılan sıradaki son satır (Temporal SQL: kapanış zamanı azalan, çalışanlar önde; başlangıç
/// azalan; run kimliği azalan).
/// </summary>
public readonly record struct CatalogCursor(DateTimeOffset? CloseTime, DateTimeOffset StartTime, Guid RunId);

public sealed record CatalogListRequest(RealmId Realm, int PageSize, CatalogCursor? After);

/// <summary><see cref="Next"/> null ise sonraki sayfa yok.</summary>
public sealed record CatalogPage(IReadOnlyList<Blob> Executions, CatalogCursor? Next);

/// <summary>Görünürlük deposu (Temporal: visibility store). Yazılar kuyruk işleyicisinden gelir, en az bir kez.</summary>
public interface ICatalogStore
{
    /// <summary>Satırı ekler ya da (daha yeni ya da eşit sürümlüyse) günceller; eski sürüm sessizce yok sayılır.</summary>
    ValueTask UpsertAsync(CatalogEntry entry, CancellationToken ct);

    ValueTask<CatalogPage> ListAsync(CatalogListRequest request, CancellationToken ct);

    ValueTask<long> CountAsync(RealmId realm, CancellationToken ct);

    /// <summary>Cell'in run'ları görünürlüğe bir kez tarandı mı (yükseltmeden önceki run'lar için backfill).</summary>
    ValueTask<bool> IsBackfilledAsync(CellId cell, CancellationToken ct);

    ValueTask MarkBackfilledAsync(CellId cell, CancellationToken ct);
}
