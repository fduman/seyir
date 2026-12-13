using Seyir.Core.Queues;

namespace Seyir.Core.Ports;

/// <summary>
/// Çekirdeğin dışarıya bildirdiği işletim olayları (log ve metrik için). Çekirdek loglama ya da metrik kitaplığı
/// bilmez; composition root bu portu ILogger ve Meter'a bağlar. Uygulamalar hızlı olmalı ve istisna fırlatmamalıdır:
/// çağrılar sıcak yolun üstündedir.
/// </summary>
public interface INodeEvents
{
    /// <summary>Cell devralındı (yeni epoch).</summary>
    void CellAcquired(CellId cell, Epoch epoch);

    /// <summary>Cell'in sahipliği kaybedildi (kira yenilenemedi ya da başka düğüm devraldı).</summary>
    void CellLost(CellId cell, Epoch epoch);

    /// <summary>Kira yenilenemedi ve cell bırakıldı: <paramref name="error"/> null ise başka bir sahip devralmıştı, değilse yazının sonucu çözülemedi.</summary>
    void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error);

    /// <summary>Cell devralınamadı (veritabanı hatası); düğüm geri çekilip yeniden dener.</summary>
    void CellAcquireFailed(CellId cell, Exception error);

    /// <summary>Kuyruk işleyicisi bir sayfayı işleyemedi; aynı aralık geri çekilmeyle yeniden denenecek.</summary>
    void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error);

    /// <summary>
    /// Bir sayfanın toplu hazırlığı (ör. catalog'un toplu görünürlük yazısı) başarısız oldu; task'lar tek tek işlenir.
    /// </summary>
    void QueuePrepareFailed(CellId cell, CellQueueKind kind, Exception error)
    {
    }

    /// <summary>Tekrar tekrar işlenemeyen bir task park kuyruğuna taşındı (elle inceleme gerekir).</summary>
    void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error);

    /// <summary>Kümenin canlı üyeleri değişti (<paramref name="members"/>: düğüm adları, sıralı).</summary>
    void MembershipChanged(string nodeId, IReadOnlyList<string> members);

    /// <summary>Üyelik heartbeat'i ya da okuması başarısız oldu; son bilinen halka korunur.</summary>
    void MembershipFailed(string nodeId, Exception error);

    /// <summary>Cell düzgün kapanışta (durdurulunca) bırakıldı; devir süresini ölçmek için.</summary>
    void CellReleased(CellId cell, Epoch epoch)
    {
    }

    /// <summary>Silinen namespace'in kayıtları temizlenemedi; sonraki turda yeniden denenir.</summary>
    void NamespacePurgeFailed(string nodeId, Exception error)
    {
    }

    /// <summary>Bir cell'de yetim journal ağaçları silindi.</summary>
    void JournalTreesScavenged(string nodeId, CellId cell, int trees)
    {
    }

    /// <summary>Yetim journal ağaçları temizlenemedi; sonraki turda yeniden denenir.</summary>
    void JournalScavengeFailed(string nodeId, Exception error)
    {
    }

    /// <summary>Workflow kuralları okunamadı (son okunanlar yürürlükte kalır) ya da bir kural değerlendirilemiyor (hiçbir workflow'a uymaz).</summary>
    void WorkflowRulesFailed(string nodeId, Exception error)
    {
    }

    /// <summary>
    /// Bir workflow kuralı kaydı çözülemedi: atlandı (diğer kurallar yürürlükte), silinene kadar kalır. Düğüm başına bir kez.
    /// </summary>
    void WorkflowRuleUndecodable(string nodeId, string ruleId, string error)
    {
    }

    /// <summary>Silinen namespace'in bütün kayıtları temizlendi.</summary>
    void NamespacePurged(string name)
    {
    }

    /// <summary>
    /// Görev jetonlu bir RPC'de istekteki namespace (<paramref name="requestNamespace"/>) jetonun namespace'i
    /// (<paramref name="tokenNamespace"/>) değil. <paramref name="enforced"/>: istek reddedildi.
    /// </summary>
    void TaskTokenNamespaceMismatch(string method, string requestNamespace, string tokenNamespace, bool enforced)
    {
    }

    /// <summary>Batch yürütücüsü beklenmedik bir hatayla durdu; işin sonraki uyanması (en geç bir kira süresi) onu yeniden başlatır.</summary>
    void BatchRunnerFailed(string realmId, string jobId, Exception error)
    {
    }
}

/// <summary>Hiçbir şey yapmayan uygulama (testler ve varsayılan).</summary>
public sealed class NullNodeEvents : INodeEvents
{
    public static readonly NullNodeEvents Instance = new();

    private NullNodeEvents()
    {
    }

    public void CellAcquired(CellId cell, Epoch epoch)
    {
    }

    public void CellLost(CellId cell, Epoch epoch)
    {
    }

    public void CellAcquireFailed(CellId cell, Exception error)
    {
    }

    public void LeaseRenewalFailed(CellId cell, Epoch epoch, Exception? error)
    {
    }

    public void QueueProcessorFailed(CellId cell, CellQueueKind kind, int consecutiveFailures, Exception error)
    {
    }

    public void TaskParked(CellId cell, CellQueueKind kind, QueueKey key, Exception error)
    {
    }

    public void MembershipChanged(string nodeId, IReadOnlyList<string> members)
    {
    }

    public void MembershipFailed(string nodeId, Exception error)
    {
    }
}
