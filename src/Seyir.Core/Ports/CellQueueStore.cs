using Seyir.Core.Queues;

namespace Seyir.Core.Ports;

/// <summary>
/// Temporal: history task tabloları. Task'lar flow yazısıyla aynı transaction'da eklenir (<see cref="FlowMutation.Tasks"/>);
/// bu port yalnızca okur ve işlenmiş aralıkları siler.
/// </summary>
public interface ICellQueueStore
{
    /// <summary>
    /// [<paramref name="inclusiveMin"/>, <paramref name="exclusiveMax"/>) aralığından en fazla <paramref name="batchSize"/> task,
    /// anahtar sırasıyla. Dispatch kuyruğunda üst sınır <c>CellContext.DispatchReadLimit</c>'i aşamaz (kural 1).
    /// </summary>
    ValueTask<QueuePage> ReadAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, int batchSize, CancellationToken ct);

    /// <summary>
    /// Aralığı siler; yalnızca cell'in kirası hâlâ <paramref name="epoch"/> ise (aksi halde false, hiçbir şey silinmez).
    /// Fence şarttır: cell'i kaybettiğini henüz bilmeyen eski sahip, yeni sahibin yazdığı alarmları okuyup kendi
    /// bayat durumuna göre "işlendi" sayarak silmemeli. Aralık <see cref="QueueRange.Validate"/> ile doğrulanır;
    /// sınırsız ya da boş aralık reddedilir.
    /// </summary>
    ValueTask<bool> RangeCompleteAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct);

    /// <summary>
    /// Task'ı tek transaction'da <see cref="ParkedQueueKind.Of"/> türüne taşır (silmez); yalnızca kira hâlâ
    /// <paramref name="epoch"/> ise (aksi halde false). Task yoksa ya da zaten park edildiyse hiçbir şey yapmaz
    /// (tekrarı zararsız).
    /// </summary>
    ValueTask<bool> ParkAsync(CellId cell, Epoch epoch, CellQueueKind kind, QueueKey key, CancellationToken ct);
}

/// <summary><see cref="NextKey"/>: sayfa doluysa bir sonraki okumanın başlangıcı, değilse null.</summary>
public sealed record QueuePage(IReadOnlyList<QueuedTask> Tasks, QueueKey? NextKey);
