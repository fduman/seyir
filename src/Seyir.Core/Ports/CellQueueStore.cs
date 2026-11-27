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

    /// <summary>Aralık <see cref="QueueRange.Validate"/> ile doğrulanır; sınırsız ya da boş aralık reddedilir, hiçbir şey silinmez.</summary>
    ValueTask RangeCompleteAsync(CellId cell, CellQueueKind kind, QueueKey inclusiveMin, QueueKey exclusiveMax, CancellationToken ct);
}

/// <summary><see cref="NextKey"/>: sayfa doluysa bir sonraki okumanın başlangıcı, değilse null.</summary>
public sealed record QueuePage(IReadOnlyList<QueuedTask> Tasks, QueueKey? NextKey);
