using Seyir.Core.Queues;

namespace Seyir.Core.Ports;

/// <summary>
/// Temporal: ExecutionStore'un execution kısmı. Bir flow çalıştırmasının özet durumu (FlowState), haritaları,
/// bekleyen gelen kutusu, o yazıyla doğan kuyruk task'ları ve yazının journal düğümleri TEK transaction'da yazılır
/// (doğruluk kuralı 4). Her yazı cell'in epoch'unu koşul olarak taşır; epoch tutmazsa hiçbir şey yazılmaz ve
/// <see cref="FlowWriteOutcome.LeaseLost"/> döner.
/// </summary>
public interface IFlowStore
{
    /// <summary>
    /// Koşullar tutarsa run'ı ve <see cref="CreateFlowRequest.Journal"/> düğümlerini birlikte commit eder; tutmazsa hiçbiri
    /// yazılmaz. Journal düğümlerinin <see cref="IJournalStore.AppendAsync"/> ile aynı tekrar kuralı vardır: aynı (düğüm, txn)
    /// aynı içerikle zaten varsa kabul edilir, farklı içerikle varsa hiçbir şey yazılmaz ve
    /// <see cref="JournalConflictException"/> atılır.
    /// </summary>
    ValueTask<CreateFlowResult> CreateAsync(CreateFlowRequest request, CancellationToken ct);

    /// <summary>Koşullar tutarsa durumu ve <see cref="UpdateFlowRequest.Journal"/> düğümlerini birlikte commit eder (bkz. <see cref="CreateAsync"/>).</summary>
    ValueTask<FlowWriteOutcome> UpdateAsync(UpdateFlowRequest request, CancellationToken ct);

    ValueTask<FlowRecord?> GetAsync(CellId cell, FlowRef flow, CancellationToken ct);

    /// <summary>
    /// Verilen run'lardan kaydı duranlar (sırasız); yalnızca varlık sorulur, durum yüklenmez. Çağrıdan önce commit edilmiş
    /// bir silme görülür.
    /// </summary>
    ValueTask<IReadOnlyList<FlowRef>> FindStoredAsync(CellId cell, IReadOnlyCollection<FlowRef> flows, CancellationToken ct);

    ValueTask<CurrentRun?> GetCurrentAsync(CellId cell, RealmId realm, string flowId, CancellationToken ct);

    /// <summary>
    /// Cell'deki run'ların özetleri, (realm, flow, run) sırasıyla <paramref name="after"/>'dan sonrası, en çok
    /// <paramref name="limit"/> tane (cell taraması; ör. silinen namespace'in run'larını bulmak).
    /// </summary>
    ValueTask<IReadOnlyList<FlowRunSummary>> ListRunsAsync(CellId cell, FlowRef? after, int limit, CancellationToken ct);

    /// <summary>
    /// Realm'in bu cell'deki run'larını parça parça kalıcı olarak siler (namespace silme; Temporal: DeleteWorkflowExecution +
    /// history ağacı). Bir çağrı tek transaction'dır ve işi sınırlıdır: en fazla <see cref="DeleteRealmRunsRequest.Limit"/>
    /// run seçilir, önce journal ağaçlarından en fazla <see cref="DeleteRealmRunsRequest.JournalNodeLimit"/> düğüm silinir;
    /// sınır dolarsa run'lar sonraki çağrıya kalır (run satırı ağacından sonra silinir, böylece yarıda kalan iş tekrarlanabilir).
    /// Ağaçları biten run'ların durumu, haritaları, gelen kutusu ve current işaretçileri silinir. Cell epoch'u koşuldur.
    /// Kuyrukta bu run'lara ait task'lar kalır; işleyiciler kapalı realm'in task'ını atar. Silinen run ve journal düğümü
    /// sayısının toplamını döner (0: realm'in bu cell'de kaydı kalmadı).
    /// </summary>
    ValueTask<(FlowWriteOutcome Outcome, int Deleted)> DeleteRealmRunsAsync(DeleteRealmRunsRequest request, CancellationToken ct);

    /// <summary>
    /// Tek bir run'ı kalıcı olarak siler (saklama süresi ya da DeleteWorkflowExecution; Temporal: DeleteWorkflowExecution):
    /// durum, haritalar, gelen kutusu ve run'ı gösteriyorsa current işaretçisi; <see cref="DeleteRunRequest.Tasks"/> aynı
    /// transaction'da yazılır (görünürlük ve journal temizliği). Koşul: cell epoch'u ve kayıttaki sürüm. Journal'a dokunmaz.
    /// </summary>
    ValueTask<FlowWriteOutcome> DeleteRunAsync(DeleteRunRequest request, CancellationToken ct);

    /// <summary>
    /// Journal ağacının en fazla <paramref name="limit"/> düğümünü siler ve silinen sayıyı döner; cell'de ağacı kullanan bir run
    /// varsa (reset run'ları tabanın ağacını paylaşır) hiçbir şey silmez ve 0 döner. Epoch koşulu yoktur: kullanılmayan ağaca
    /// yeni run bağlanamaz (reset'in yazısı tabanın hâlâ var olmasını koşul koyar, bkz. <see cref="UpdateFlowRequest.NewRunBase"/>),
    /// silme tekrarlanabilir.
    /// </summary>
    ValueTask<int> DeleteJournalTreeAsync(CellId cell, Guid tree, int limit, CancellationToken ct);

    /// <summary>
    /// Run'a bağlı olmayan kuyruk görevlerini yazar (ör. büyük journal ağacının silinmesinin devamı). Koşul: cell epoch'u;
    /// tutmazsa <see cref="FlowWriteOutcome.LeaseLost"/>.
    /// </summary>
    ValueTask<FlowWriteOutcome> EnqueueAsync(CellId cell, Epoch epoch, IReadOnlyList<QueuedTask> tasks, CancellationToken ct);

    /// <summary>
    /// Yetim journal ağaçları (Temporal: history scavenger): cell'deki ağaçlar kimlik sırasıyla en çok <paramref name="limit"/>
    /// tanesi taranır (<paramref name="after"/>'dan sonra); hiçbir run'ın kullanmadığı ve bütün düğümleri
    /// <paramref name="writtenBeforeTxn"/>'den önceki txn'lerle yazılmış (yani artık commit edilemeyecek eski bir yazıya ait)
    /// olanlar döner. <see cref="JournalTreeScan.Next"/>: taramanın devamı (bittiyse null).
    /// </summary>
    ValueTask<JournalTreeScan> ScanOrphanJournalTreesAsync(CellId cell, Guid? after, long writtenBeforeTxn, int limit, CancellationToken ct);
}

/// <summary>Yetim journal ağacı taramasının bir sayfası.</summary>
public sealed record JournalTreeScan(IReadOnlyList<Guid> Orphans, Guid? Next);

/// <summary>Silinecek run: kayıttaki sürüm <see cref="ExpectedStateVersion"/> olmalı.</summary>
public sealed record DeleteRunRequest(CellId Cell, Epoch Epoch, FlowRef Flow, long ExpectedStateVersion, IReadOnlyList<QueuedTask> Tasks);

/// <summary>
/// Silinecek realm'in bir cell'deki run'ları: bir transaction'da en fazla <see cref="Limit"/> run ve
/// <see cref="JournalNodeLimit"/> journal düğümü (uzun geçmişli run'lar kira yenilemesini bekletmesin).
/// </summary>
public sealed record DeleteRealmRunsRequest(CellId Cell, Epoch Epoch, RealmId Realm, int Limit, int JournalNodeLimit = 1000);

/// <summary>Taramada dönen run özeti: kimlik, kalıcı durum sürümü, sonraki olay kimliği ve kodlanmış FlowInfo.</summary>
public sealed record FlowRunSummary(FlowRef Flow, long StateVersion, long NextEntryId, Blob Info);

/// <summary>Flow koşullu yazısının sonucu. Koşul hatası beklenen bir durumdur; çağıran durumu yeniden yükler.</summary>
public enum FlowWriteOutcome : byte
{
    Committed = 1,

    /// <summary>Kayıt beklenen sürümde değil ya da current işaretçisi beklenen durumda değil.</summary>
    ConditionFailed = 2,

    /// <summary>Cell'in epoch'u değişmiş: bu düğüm artık sahip değil.</summary>
    LeaseLost = 3,
}

/// <summary>Current işaretçisinin gördüğü durum (Temporal: current_executions.state).</summary>
public enum FlowRunStatus : byte
{
    Running = 1,
    Closed = 2,
}

/// <summary>
/// Bir flow ID'sinin güncel çalıştırması (Temporal: current_executions). <see cref="CreateRequestId"/>: aynı start
/// isteğinin tekrarını tanımak için; <see cref="ExecutionStatus"/> (temporal.api.enums.v1.WorkflowExecutionStatus) ve
/// <see cref="StartTime"/>: ID yeniden kullanım ve çakışma politikaları (ör. AllowDuplicateFailedOnly) için.
/// </summary>
public sealed record CurrentRun(Guid RunId, string CreateRequestId, FlowRunStatus Status, int ExecutionStatus, DateTimeOffset StartTime, long LastWriteVersion);

public enum FlowCreateMode : byte
{
    /// <summary>Bu flow ID için hiç current yok.</summary>
    BrandNew = 1,

    /// <summary>Current, <see cref="CreateFlowRequest.PreviousRunId"/>'yi göstermeli ve kapalı olmalı (ID yeniden kullanımı).</summary>
    ReplaceClosed = 2,
}

public sealed record CreateFlowRequest(CellId Cell, Epoch Epoch, FlowCreateMode Mode, FlowSnapshot Snapshot, Guid? PreviousRunId = null)
{
    /// <summary>
    /// Yazının journal düğümleri (yeni run'ın ilk olayları). Run kaydıyla aynı transaction'da, koşullardan sonra yazılır:
    /// yazı commit edilmezse düğümler de yazılmaz (sahipsiz düğüm kalmaz).
    /// </summary>
    public IReadOnlyList<JournalAppend> Journal { get; init; } = [];

    /// <summary>Adapter'lar yazmadan önce çağırır.</summary>
    public void Validate() => JournalAppend.ValidateCell(Journal, Cell);
}

/// <summary>Koşul hatasında <see cref="Existing"/> gerçek current'ı taşır; çağıran dedup ve politika kararını buna göre verir.</summary>
public sealed record CreateFlowResult(FlowWriteOutcome Outcome, CurrentRun? Existing)
{
    public static readonly CreateFlowResult Committed = new(FlowWriteOutcome.Committed, null);
    public static readonly CreateFlowResult LeaseLost = new(FlowWriteOutcome.LeaseLost, null);
}

public enum FlowUpdateMode : byte
{
    /// <summary>Çalıştırma current olmalı; current'ın durumu güncellenir (ya da <see cref="UpdateFlowRequest.NewRun"/>'a geçer).</summary>
    UpdateCurrent = 1,

    /// <summary>Çalıştırma current DEĞİL (ör. continue-as-new sonrası eski run'a geç gelen bir yazı); current'a dokunulmaz.</summary>
    BypassCurrent = 2,
}

/// <summary>
/// <see cref="NewRun"/>: aynı transaction'da doğan yeni çalıştırma (continue-as-new). Yalnızca
/// <see cref="FlowUpdateMode.UpdateCurrent"/> ile; eski run kapanmış olmalı, yeni run aynı realm ve flow ID'yi taşımalı;
/// current yeni run'a taşınır.
/// </summary>
public sealed record UpdateFlowRequest(CellId Cell, Epoch Epoch, FlowUpdateMode Mode, FlowMutation Mutation, FlowSnapshot? NewRun = null)
{
    /// <summary>
    /// Reset'in yeni run'ı: journal ağacını paylaştığı taban run. Koşul: taban hâlâ var (yoksa ConditionFailed); silinmiş
    /// tabanın ağacı temizlenmiş olabilir, yeni run'ın geçmişinin başı kaybolurdu.
    /// </summary>
    public FlowRef? NewRunBase { get; init; }

    /// <summary>
    /// Yazının journal düğümleri (çalıştırmanın yeni olayları; continue-as-new ve reset'te ardıl run'ın ilk olayları da).
    /// Durum yazısıyla aynı transaction'da, koşullardan sonra yazılır: yazı commit edilmezse düğümler de yazılmaz.
    /// </summary>
    public IReadOnlyList<JournalAppend> Journal { get; init; } = [];

    /// <summary>Adapter'lar yazmadan önce çağırır.</summary>
    public void Validate()
    {
        JournalAppend.ValidateCell(Journal, Cell);
        if (NewRun is not { } next)
        {
            return;
        }
        if (Mode != FlowUpdateMode.UpdateCurrent)
        {
            throw new ArgumentException("A new run can only be created together with UpdateCurrent.", nameof(NewRun));
        }
        if (Mutation.Status != FlowRunStatus.Closed)
        {
            throw new ArgumentException("The previous run must be closed when a new run is created.", nameof(NewRun));
        }
        if (next.Flow.Realm != Mutation.Flow.Realm || next.Flow.FlowId != Mutation.Flow.FlowId || next.Flow.RunId == Mutation.Flow.RunId)
        {
            throw new ArgumentException("The new run must have the same realm and flow ID and a different run ID.", nameof(NewRun));
        }
    }
}

/// <summary>
/// Bir flow çalıştırmasının tam durumu (Temporal: WorkflowSnapshot). Yeni run'ın sürümü 1'dir. <see cref="JournalTreeId"/>:
/// run'ın journal ağacı (silmede ağacı bulmak için run kaydında saklanır).
/// </summary>
public sealed record FlowSnapshot(
    FlowRef Flow,
    string CreateRequestId,
    FlowRunStatus Status,
    int ExecutionStatus,
    DateTimeOffset StartTime,
    long StateVersion,
    long NextEntryId,
    long LastWriteVersion,
    Blob Info,
    IReadOnlyDictionary<long, Blob> Steps,
    IReadOnlyDictionary<string, Blob> Alarms,
    IReadOnlyDictionary<long, Blob> Links,
    IReadOnlyList<QueuedTask> Tasks)
{
    public Guid JournalTreeId { get; init; }

    /// <summary>
    /// Step'lerin zamanlama öznitelikleri (input dahil), step'in kendi kaydından ayrı: heartbeat ve deneme değişiklikleri
    /// input'u yeniden yazmaz (Temporal: ActivityInfo input taşımaz, history'den okunur).
    /// </summary>
    public IReadOnlyDictionary<long, Blob> StepInputs { get; init; } = System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;

    /// <summary>Sonucu beklenen Nexus işlemleri, zamanlama olayının kimliğiyle.</summary>
    public IReadOnlyDictionary<long, Blob> NexusOperations { get; init; } = System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;

    /// <summary>Tamamlanma geri çağrıları, sırasıyla; run'la birlikte silinir.</summary>
    public IReadOnlyDictionary<long, Blob> Callbacks { get; init; } = System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;
}

/// <summary>
/// Delta güncelleme (Temporal: WorkflowMutation). Haritalar upsert + delete kümeleri olarak yazılır.
/// Koşul: kayıttaki sürüm <see cref="ExpectedStateVersion"/>; yazıdan sonra sürüm bir artar.
/// <see cref="AppendInbox"/> bir EKLEMEDİR, değiştirme değil (Mongo plugin'indeki buffered events dersi);
/// <see cref="ClearInbox"/> ekleme yapılmadan önce uygulanır.
/// </summary>
public sealed record FlowMutation(
    FlowRef Flow,
    long ExpectedStateVersion,
    FlowRunStatus Status,
    int ExecutionStatus,
    long NextEntryId,
    long LastWriteVersion,
    Blob Info,
    IReadOnlyDictionary<long, Blob> UpsertSteps,
    IReadOnlyCollection<long> DeleteSteps,
    IReadOnlyDictionary<string, Blob> UpsertAlarms,
    IReadOnlyCollection<string> DeleteAlarms,
    IReadOnlyDictionary<long, Blob> UpsertLinks,
    IReadOnlyCollection<long> DeleteLinks,
    Blob? AppendInbox,
    bool ClearInbox,
    IReadOnlyList<QueuedTask> Tasks)
{
    /// <summary>Zamanlama öznitelikleri yeni ya da değişmiş step'ler (<see cref="FlowSnapshot.StepInputs"/>).</summary>
    public IReadOnlyDictionary<long, Blob> UpsertStepInputs { get; init; } = System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;

    /// <summary>Yeni ya da değişmiş Nexus işlemleri (<see cref="FlowSnapshot.NexusOperations"/>).</summary>
    public IReadOnlyDictionary<long, Blob> UpsertNexusOperations { get; init; } = System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;

    public IReadOnlyCollection<long> DeleteNexusOperations { get; init; } = [];

    /// <summary>Yeni ya da değişmiş geri çağrılar (<see cref="FlowSnapshot.Callbacks"/>); tek tek silinmezler.</summary>
    public IReadOnlyDictionary<long, Blob> UpsertCallbacks { get; init; } = System.Collections.ObjectModel.ReadOnlyDictionary<long, Blob>.Empty;
}

/// <summary>Okunan çalıştırma: tam durum + gelen kutusundaki bekleyen kayıtlar (eklenme sırasıyla).</summary>
public sealed record FlowRecord(FlowSnapshot Snapshot, IReadOnlyList<Blob> Inbox);

public readonly record struct QueuedTask(CellQueueKind Kind, QueueKey Key, Blob Payload);
