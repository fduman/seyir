namespace Seyir.Features.Node;

/// <summary>Batch işlerinin sınırları (Temporal: frontend/worker dinamik ayarları).</summary>
public sealed record BatchOptions
{
    /// <summary>Namespace başına aynı anda çalışan en çok batch (Temporal: frontend.MaxConcurrentBatchOperationPerNamespace, 1).</summary>
    public int MaxConcurrentPerNamespace { get; init; } = 1;

    /// <summary>Batch başına saniyedeki en çok işlem; istekteki değer bununla tavanlanır (Temporal: worker.BatcherRPS, 50).</summary>
    public int MaxOperationsPerSecond { get; init; } = 50;

    /// <summary>
    /// Batch başına aynı anda süren en çok işlem. Gerçek sayı bunun altında gecikmeye göre uyarlanır (<c>BatchWindow</c>):
    /// işlemler yavaşlarsa (canlı trafikle yarışılıyor) azalır, hızlıysa artar. 1: işlemler sırayla (Temporal'ın batcher'ı gibi).
    /// </summary>
    public int MaxConcurrentOperations { get; init; } = 32;

    /// <summary>Açık hedef listesinin en çok uzunluğu.</summary>
    public int MaxTargets { get; init; } = 1000;
}
