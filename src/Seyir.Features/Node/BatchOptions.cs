namespace Seyir.Features.Node;

/// <summary>Batch işlerinin sınırları (Temporal: frontend/worker dinamik ayarları).</summary>
public sealed record BatchOptions
{
    /// <summary>Namespace başına aynı anda çalışan en çok batch (Temporal: frontend.MaxConcurrentBatchOperationPerNamespace, 1).</summary>
    public int MaxConcurrentPerNamespace { get; init; } = 1;

    /// <summary>
    /// Batch başına saniyedeki en çok işlem (küme tavanı); istekteki değer bununla tavanlanır. 0: tavan yok (varsayılan), hız
    /// yalnızca eşzamanlılık penceresiyle (<see cref="MaxConcurrentOperations"/>) sınırlanır. Temporal'ın varsayılanı 50'dir
    /// (worker.BatcherRPS); Seyir hızlı toplu sonlandırma için tavansız başlar. Tavansız iş canlı trafiği yavaşlatabilir.
    /// </summary>
    public int MaxOperationsPerSecond { get; init; }

    /// <summary>
    /// Batch başına aynı anda süren en çok işlem. Gerçek sayı bunun altında gecikmeye göre uyarlanır (<c>BatchWindow</c>):
    /// işlemler yavaşlarsa (canlı trafikle yarışılıyor) azalır, hızlıysa artar. 1: işlemler sırayla (Temporal'ın batcher'ı gibi).
    /// </summary>
    public int MaxConcurrentOperations { get; init; } = 32;

    /// <summary>Açık hedef listesinin en çok uzunluğu.</summary>
    public int MaxTargets { get; init; } = 1000;
}
