namespace Seyir.LoadGen;

/// <summary>
/// Komut satırından (<c>--Rate=200</c>) ya da ortamdan (<c>LOADGEN_Rate=200</c>) okunan ayarlar.
/// </summary>
public sealed class LoadOptions
{
    /// <summary>Senaryo: activity, timer, signal, child, history, heartbeat, update, standalone, nexus, nexusasync (bkz. <see cref="Scenarios"/>).</summary>
    public string Scenario { get; set; } = "activity";

    /// <summary><c>both</c>: worker ve yük aynı süreçte; <c>worker</c>: yalnızca worker; <c>load</c>: yalnızca yük.</summary>
    public string Mode { get; set; } = "both";

    public string Address { get; set; } = "localhost:7233";
    public string Namespace { get; set; } = "default";

    /// <summary>
    /// Karışık namespace: virgülle ayrılmış namespace'ler (ör. <c>default,tenant-a,tenant-b</c>). Verilirse
    /// <see cref="Namespace"/> yerine kullanılır: kayıtlı değillerse kaydedilir, her biri için aynı task queue'da bir worker
    /// koşar ve i'inci başlatma <c>i mod n</c>'inci namespace'e gider. Workflow ID'si <c>i / n</c> ile kurulur: aynı ID'ler
    /// her namespace'te bulunur. Payload ve girdi namespace işareti taşır (<see cref="NamespaceMarker"/>); doğrulama
    /// (--Mode=verify) her namespace'i ayrı doğrular ve namespace'ler arasında run kimliği tekrarını denetler.
    /// </summary>
    public string? Namespaces { get; set; }

    /// <summary>Karışık namespace'te kaydedilen namespace'lerin saklama süresi (retention; en az 1 sa). Var olanlarınki değişmez.</summary>
    public TimeSpan Retention { get; set; } = TimeSpan.FromDays(1);

    /// <summary>Koşulacak namespace'ler: <see cref="Namespaces"/> verilmişse onlar, yoksa yalnızca <see cref="Namespace"/>.</summary>
    public IReadOnlyList<string> NamespaceList => string.IsNullOrWhiteSpace(Namespaces)
        ? [Namespace]
        : [.. Namespaces.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)];

    /// <summary>Karışık namespace koşusu mu (işaretler ve yalıtım denetimi açık).</summary>
    public bool MixedNamespaces => !string.IsNullOrWhiteSpace(Namespaces);

    /// <summary>Task queue; boşsa <c>loadgen-&lt;senaryo&gt;</c>.</summary>
    public string? TaskQueue { get; set; }

    /// <summary>Saniyede başlatılan workflow (açık döngü: worker'ın yetişmesi beklenmez).</summary>
    public double Rate { get; set; } = 50;

    /// <summary>
    /// Doyma taraması: virgülle ayrılmış hızlar (ör. <c>50,100,200,400</c>). Verilirse <see cref="Rate"/> yerine her hız
    /// sırayla bir basamak olarak koşar (her basamak <see cref="Duration"/>, ısınma ve drain dahil); rapor basamak listesidir.
    /// </summary>
    public string? Rates { get; set; }

    /// <summary>Yük süresi (ısınma dahil).</summary>
    public TimeSpan Duration { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>Başlangıçtaki bu süredeki workflow'lar istatistiğe girmez.</summary>
    public TimeSpan Warmup { get; set; } = TimeSpan.FromSeconds(10);

    /// <summary>Yük bittikten sonra uçuştaki workflow'ların bitmesi için beklenen en uzun süre.</summary>
    public TimeSpan Drain { get; set; } = TimeSpan.FromSeconds(60);

    /// <summary>Aynı anda bitmeyi bekleyen en fazla workflow; doluysa başlatma atlanır ve "atlandı" sayılır.</summary>
    public int MaxInFlight { get; set; } = 10_000;

    public int PayloadBytes { get; set; } = 256;

    /// <summary>timer senaryosu: workflow'un beklediği süre.</summary>
    public TimeSpan Timer { get; set; } = TimeSpan.FromSeconds(1);

    /// <summary>
    /// Sıfırdan büyükse istemci çağrıları geçici hatalarda (Unavailable, Unknown, DeadlineExceeded, ResourceExhausted,
    /// bağlı düğüm ölünce kapanan bağlantının Cancelled'ı)
    /// bu süre boyunca saniyede bir yeniden denenir; başlatmanın tekrarı "zaten başladı" alırsa var olan workflow'a
    /// bağlanılır. Çökme testinde her iterasyonun tamamlanması için (eng/load/chaos2.sh); ölçümde kapalı.
    /// </summary>
    public TimeSpan RetryFor { get; set; }

    /// <summary>
    /// Hata enjeksiyonu: iterasyonların bu yüzdesinde activity'nin ilk 1–2 denemesi hata verir, sonra tamamlanır
    /// (activity, child, history senaryoları). Kararlıdır (ID'nin özeti): doğrulayıcı aynı ayarla bilir.
    /// </summary>
    public int RetryPercent { get; set; }

    /// <summary>
    /// Hata enjeksiyonu: iterasyonların bu yüzdesinde activity'nin 3 denemesinin hepsi hata verir ve workflow başarısız
    /// olur (activity ve child senaryoları). Raporda <c>Errors.InjectedFailure</c>; beklenen sonuçtur.
    /// </summary>
    public int FailPercent { get; set; }

    /// <summary>signal senaryosu: workflow'un tamamlanmak için beklediği signal sayısı.</summary>
    public int Signals { get; set; } = 5;

    /// <summary>
    /// nexus ve nexusasync: çağrı, çağıranın namespace'i yerine listede (<see cref="Namespaces"/>) ondan sonra gelen
    /// namespace'in endpoint'ine gider (sonuncusu ilkine). En az iki namespace ister; doğrulama aynı ayarla koşmalıdır.
    /// </summary>
    public bool NexusCross { get; set; }

    /// <summary>child senaryosu: workflow başına child sayısı.</summary>
    public int Children { get; set; } = 5;

    /// <summary>history senaryosu: workflow başına sıralı activity sayısı.</summary>
    public int Activities { get; set; } = 50;

    /// <summary>history senaryosu: bu kadar activity'den sonra continue-as-new (0: hiç).</summary>
    public int ContinueAsNewEvery { get; set; } = 20;

    /// <summary>heartbeat senaryosu: activity başına heartbeat sayısı (aralarında <see cref="HeartbeatInterval"/>).</summary>
    public int Heartbeats { get; set; } = 10;

    public TimeSpan HeartbeatInterval { get; set; } = TimeSpan.FromMilliseconds(100);

    /// <summary>update senaryosu: workflow başına update sayısı (her birinden önce bir query).</summary>
    public int Updates { get; set; } = 3;

    /// <summary>Worker: eşzamanlı workflow ve activity task poll'u (null: SDK varsayılanı).</summary>
    public int? WorkflowPollers { get; set; }

    public int? ActivityPollers { get; set; }

    /// <summary>Worker: sticky açıkken normal (sticky olmayan) kuyruğa ayrılan poller oranı (null: SDK varsayılanı, 0,2).</summary>
    public float? StickyPollRatio { get; set; }

    /// <summary>
    /// Worker: poller sayısını sunucunun ölçekleme önerileriyle ayarla (SDK PollerBehavior.Autoscaling; en çok
    /// <see cref="WorkflowPollers"/>/<see cref="ActivityPollers"/>, verilmezse SDK varsayılanı). false: sabit poller.
    /// </summary>
    public bool PollerAutoscaling { get; set; }

    /// <summary>Worker: eşzamanlı yürütülen workflow ve activity task'ı (null: SDK varsayılanı).</summary>
    public int? MaxConcurrentWorkflowTasks { get; set; }

    public int? MaxConcurrentActivities { get; set; }

    /// <summary>Sonuç raporu (JSON); boşsa yazılmaz.</summary>
    public string? Output { get; set; }

    /// <summary>İstemci metrikleri için OTLP adresi (ör. Aspire Dashboard http://localhost:4317); boşsa kapalı.</summary>
    public string? OtlpEndpoint { get; set; }

    /// <summary>Koşu kimliği: workflow ID öneki ve rapor alanı.</summary>
    public string RunId { get; set; } = DateTime.UtcNow.ToString("yyyyMMdd-HHmmss-fff", System.Globalization.CultureInfo.InvariantCulture);

    /// <summary>
    /// --Mode=verify: doğrulanacak workflow sayısı (koşunun Attempted değeri; ID'ler {RunId}-0-{Scenario}-{i}). Karışık
    /// namespace'te toplam başlatma sayısıdır: j'inci namespace'e düşen pay ayrıca hesaplanır.
    /// </summary>
    public int VerifyCount { get; set; }

    /// <summary>Rapora yazılan serbest etiket (ör. depo türü, commit, CPU sınırı).</summary>
    public string? Label { get; set; }

    /// <summary>Koşulacak hızlar: <see cref="Rates"/> verilmişse onlar, yoksa yalnızca <see cref="Rate"/>.</summary>
    public IReadOnlyList<double> RateSteps => string.IsNullOrWhiteSpace(Rates)
        ? [Rate]
        : [.. Rates.Split(',', StringSplitOptions.RemoveEmptyEntries | StringSplitOptions.TrimEntries)
            .Select(r => double.Parse(r, System.Globalization.CultureInfo.InvariantCulture))];

    public string EffectiveTaskQueue => string.IsNullOrEmpty(TaskQueue) ? $"loadgen-{Scenario}" : TaskQueue;

    /// <summary>Bu namespace'teki workflow'un Nexus çağrısının gittiği namespace (<see cref="NexusCross"/>).</summary>
    public string NexusTargetOf(string ns)
    {
        if (!NexusCross)
        {
            return ns;
        }
        var all = NamespaceList.ToList();
        return all[(all.IndexOf(ns) + 1) % all.Count];
    }

    public void Validate()
    {
        if (!Scenarios.Names.Contains(Scenario))
        {
            throw new ArgumentException($"Unknown scenario '{Scenario}'. Known: {string.Join(", ", Scenarios.Names)}.");
        }
        if (Mode is not ("both" or "worker" or "load" or "verify"))
        {
            throw new ArgumentException($"Mode must be both, worker, load or verify, not '{Mode}'.");
        }
        if (Mode == "verify" && Scenario == "standalone")
        {
            // Doğrulayıcı workflow geçmişlerini okur; standalone activity'nin geçmişi yoktur.
            throw new ArgumentException("verify mode does not support the standalone scenario.");
        }
        if (NamespaceList.Count == 0 || NamespaceList.Distinct(StringComparer.Ordinal).Count() != NamespaceList.Count)
        {
            throw new ArgumentException("Namespaces must list at least one namespace, each once.");
        }
        if (NexusCross && (!Scenarios.IsNexus(Scenario) || NamespaceList.Count < 2))
        {
            throw new ArgumentException("NexusCross needs a nexus scenario and at least two Namespaces.");
        }
        if (RetryPercent < 0 || FailPercent < 0 || RetryPercent + FailPercent > 100)
        {
            throw new ArgumentException("RetryPercent and FailPercent must be non-negative and add up to at most 100.");
        }
        if (RateSteps.Any(r => r <= 0) || Duration <= TimeSpan.Zero || Warmup < TimeSpan.Zero || Warmup >= Duration || MaxInFlight <= 0)
        {
            throw new ArgumentException("Rate, Duration and MaxInFlight must be positive and Warmup shorter than Duration.");
        }
    }
}
