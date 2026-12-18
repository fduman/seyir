using System.Globalization;
using Google.Protobuf;
using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Queues;
using Seyir.Core.Visibility;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Command.V1;
using Temporalio.Api.Common.V1;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.Sdk.V1;
using Temporalio.Api.TaskQueue.V1;

namespace Seyir.Core.Flows;

/// <summary>Bir flow başlatma isteği (Temporal: StartWorkflowExecutionRequest'in motorun kullandığı kısmı).</summary>
public sealed record FlowStartRequest(
    RealmId Realm,
    string FlowId,
    string RequestId,
    string WorkflowType,
    string TaskQueue,
    Payloads? Input,
    TimeSpan? RunTimeout,
    TimeSpan TurnTimeout,
    string Identity,
    Header? Header = null)
{
    /// <summary>Zincirin (continue-as-new, retry, cron dahil) toplam süresi (Temporal: WorkflowExecutionTimeout).</summary>
    public TimeSpan? ExecutionTimeout { get; init; }

    /// <summary>İlk turn'den önce beklenecek süre (Temporal: WorkflowStartDelay, FirstWorkflowTaskBackoff).</summary>
    public TimeSpan? FirstTurnDelay { get; init; }

    public Memo? Memo { get; init; }

    /// <summary>Search attribute'lar (takma adla; doğrulanmış).</summary>
    public SearchAttributes? SearchAttributes { get; init; }

    /// <summary>Workflow retry politikası (Temporal: run başarısız ya da zaman aşımına uğrarsa yeni deneme).</summary>
    public RetryPolicy? RetryPolicy { get; init; }

    /// <summary>Cron ifadesi (<see cref="WorkflowCron"/>): ilk run sonraki zamanlamada başlar, her kapanıştan sonra yenisi.</summary>
    public string? CronSchedule { get; init; }

    /// <summary>Boşsa yeni bir zincir başlar; doluysa önceki run'ın devamıdır.</summary>
    public FlowContinuation? Continuation { get; init; }

    /// <summary>Kapanmış run'ın ID'si yeniden kullanılabilir mi (Temporal: WorkflowIdReusePolicy).</summary>
    public WorkflowIdReusePolicy ReusePolicy { get; init; }

    /// <summary>Aynı ID'yle çalışan run varsa ne olur (Temporal: WorkflowIdConflictPolicy).</summary>
    public WorkflowIdConflictPolicy ConflictPolicy { get; init; }

    /// <summary>Signal-with-start: yeni run'a başlangıçta, çalışan run'a doğrudan verilen signal.</summary>
    public FlowSignal? InitialSignal { get; init; }

    /// <summary>TerminateExisting eski TerminateIfRunning yeniden kullanım politikasından geldi (sonlandırma nedeni için).</summary>
    public bool FromTerminateIfRunning { get; init; }

    /// <summary>İsteğin linkleri (Temporal: links): yeni run'ın başlangıç olayına yazılır.</summary>
    public IReadOnlyList<Link> Links { get; init; } = [];

    /// <summary>UseExisting çalışan run'ı bulunca isteğin ona eklenecek kısımları (Temporal: OnConflictOptions); null ise run değişmez.</summary>
    public FlowAttachOptions? OnConflict { get; init; }

    /// <summary>Zincir bitince sonucun bildirileceği yerler (Temporal: completion_callbacks); ardıl run'lara taşınır.</summary>
    public IReadOnlyList<Callback> Callbacks { get; init; } = [];

    /// <summary>Başlatan Nexus çağrısının adları (Temporal: propagated_nexus_serialization_context); ardıl run'lara taşınır.</summary>
    public Temporalio.Api.Nexus.V1.PropagatedSerializationContext? NexusContext { get; init; }

    /// <summary>Realm'in adı (Temporal: namespace); hedef namespace'i boş komutların olaylarına yazılır.</summary>
    public string? RealmName { get; init; }

    /// <summary>Child workflow ise ebeveyni (Temporal: ParentExecutionInfo); zincir boyunca devralınır.</summary>
    public FlowParent? Parent { get; init; }

    /// <summary>Başlatmadaki özet ve ayrıntı (Temporal: user_metadata); başlangıç olayına yazılır.</summary>
    public UserMetadata? UserMetadata { get; init; }

    /// <summary>Öncelik (Temporal: priority); başlangıç olayına yazılır, zincir boyunca devralınır.</summary>
    public Priority? Priority { get; init; }

    /// <summary>
    /// Eager başlatma (Temporal: request_eager_execution): ilk workflow task başlatma yazısında bu poll'a başlatılmış
    /// yazılır; başlatan istemcinin worker'ı onu yanıtta alır. Gecikmeli ya da cron'lu başlatmada yok sayılır.
    /// </summary>
    public FlowEagerTurn? EagerTurn { get; init; }

    /// <summary>Standalone activity (Temporal: StartActivityExecution): yürütme turn'süz, tek step'li bir flow'dur.</summary>
    public StandaloneActivity? Activity { get; init; }

    /// <summary>Schedule (Temporal: CreateSchedule): turn'süz bir flow; takvime göre workflow başlatır.</summary>
    public ScheduleStart? Schedule { get; init; }

    /// <summary>Batch işi (Temporal: StartBatchOperation): turn'süz bir flow; hedeflere işlemi düğümdeki yürütücü uygular.</summary>
    public BatchStart? Batch { get; init; }

    /// <summary>Zincir bitince kapanışın bildirileceği flow (schedule'ın başlattığı workflow).</summary>
    public CloseWatcher? Watcher { get; init; }

    /// <summary>İlk run'a verilecek önceki sonuç ve hata (schedule'ın başlattığı workflow; Temporal: last_completion_result).</summary>
    public Payloads? LastCompletionResult { get; init; }

    public Failure? ContinuedFailure { get; init; }
}

/// <summary>Başlatma isteğinin çalışan run'a eklenecek kısımları (Temporal: OnConflictOptions).</summary>
/// <param name="RequestId">İstek kimliği eklenir: aynı isteğin tekrarı bu run'ı bulur.</param>
/// <param name="Links">İsteğin linkleri <c>WorkflowExecutionOptionsUpdated</c> olayına yazılır.</param>
/// <param name="Callbacks">İsteğin tamamlanma geri çağrıları eklenir (Temporal: istek kimliğini eklemeyi de gerektirir).</param>
public sealed record FlowAttachOptions(bool RequestId, bool Links, bool Callbacks = false);

/// <summary>Eager başlatmada ilk turn'ü alacak worker (poll kimliği ve istek kimliği).</summary>
public sealed record FlowEagerTurn(string Identity, string RequestId);

/// <summary>Bir child'ın ebeveyni: realm, çalıştırma ve child'ı başlatan olay.</summary>
/// <param name="RootFlowId">Ebeveynin kökü (Temporal: root execution); null ise ebeveyn kendi köküdür.</param>
/// <param name="OriginalRunId">Ebeveynin soyu (original_run_id): ebeveyn reset'lenince child yeni run'a bağlanır.</param>
public sealed record FlowParent(string RealmId, string RealmName, string FlowId, string RunId, long InitiatedEventId,
    string? RootFlowId = null, string? RootRunId = null, string? OriginalRunId = null);

/// <summary>
/// Bir signal (Temporal: SignalWorkflowExecution / SignalWithStart'ın signal kısmı). <see cref="External"/>: signal'ı
/// başka bir workflow gönderdiyse o çalıştırma (Temporal: external_workflow_execution).
/// </summary>
public sealed record FlowSignal(string Name, Payloads? Input, Header? Header, string Identity, string RequestId, WorkflowExecution? External = null)
{
    /// <summary>İsteğin linkleri (Temporal: links): signal olayına yazılır.</summary>
    public IReadOnlyList<Link> Links { get; init; } = [];
}

/// <summary>
/// Önceki run'dan devralınan zincir bilgisi (Temporal: WorkflowExecutionStartedEventAttributes'in continued_* alanları).
/// Zincirin ilk run'ı ve bitiş anı değişmez.
/// </summary>
public sealed record FlowContinuation(
    Guid PreviousRunId,
    Guid FirstRunId,
    DateTimeOffset? ExecutionExpiration,
    ContinueAsNewInitiator Initiator,
    int Attempt = 1,
    Failure? ContinuedFailure = null,
    Payloads? LastCompletionResult = null,
    DateTimeOffset? ChainStart = null);

/// <summary>
/// Kapanan run'ın aynı yazıda doğacak ardılı (continue-as-new, retry, cron). <paramref name="CopyStartPayloads"/>:
/// girdi ve header önceki run'ın başlangıç olayından alınır (makine bunları bellekte tutmaz; motor journal'dan okur).
/// <paramref name="CopyLastCompletionResult"/>: son tamamlanma sonucu da oradan alınır (Temporal: retry ve hata ya da
/// zaman aşımı sonrası cron; başarılı kapanışta komutun sonucu, boş olsa bile, aynen geçer).
/// </summary>
public sealed record FlowSuccessor(FlowStartRequest Request, Guid RunId, bool CopyStartPayloads = false, bool CopyLastCompletionResult = false);

/// <summary>Cron ifadesinin doğrulaması (başlatma isteği ve continue-as-new için).</summary>
public static class CronValidation
{
    /// <summary>Geçerli ve en az bir kez tetikleniyorsa null; değilse neden.</summary>
    public static string? Validate(string schedule, DateTimeOffset now)
    {
        if (WorkflowCron.Parse(schedule, out string? error) is not { } cron)
        {
            return error;
        }
        return cron.Next(now) is null ? "Cron schedule never fires." : null;
    }
}

/// <summary>
/// Runner'ın turn sonucu (Temporal: RespondWorkflowTaskCompletedRequest'in motorun kullandığı kısmı).
/// <see cref="SdkMetadata"/> SDK'ların replay'de davranış seçmek için okuduğu bayrakları taşır; olaya aynen yazılmalı.
/// </summary>
public sealed record TurnCompletion(IReadOnlyList<Command> Commands, string Identity)
{
    /// <summary>
    /// Yeni turn gerekiyorsa aynı yazıda başlatılıp runner'a cevapta döner (Temporal: return_new_workflow_task;
    /// kuyruğa ve eşleşmeye gitmez, uzatılan turn local activity'yi çalıştıran worker'da kalır).
    /// </summary>
    public bool ReturnNewTurn { get; init; }

    public WorkflowTaskCompletedMetadata? SdkMetadata { get; init; }
    public MeteringMetadata? MeteringMetadata { get; init; }

    /// <summary>Runner'ın protokol mesajları (update kabulü, reddi, sonucu; Temporal: RespondWorkflowTaskCompleted.messages).</summary>
    public IReadOnlyList<Temporalio.Api.Protocol.V1.Message> Messages { get; init; } = [];

    /// <summary>Motorun bellekteki, henüz kabul edilmemiş update'leri (kimlik → istek); mesajlar bunlara göre doğrulanır.</summary>
    public IReadOnlyDictionary<string, Temporalio.Api.Update.V1.Request> InFlightUpdates { get; init; } =
        new Dictionary<string, Temporalio.Api.Update.V1.Request>();

    /// <summary>Bu turn'le gönderilmemiş update var: turn bitince yeni turn açılır (Temporal: HasOutgoingMessages).</summary>
    public bool HasPendingUpdates { get; init; }

    /// <summary>
    /// Worker'ın sticky kuyruğu (Temporal: StickyExecutionAttributes.worker_task_queue); null ya da boşsa sticky kapanır.
    /// </summary>
    public string? StickyQueue { get; init; }

    /// <summary>Sticky turn'ün başlaması için süre (Temporal: StickyExecutionAttributes.schedule_to_start_timeout).</summary>
    public TimeSpan StickyScheduleToStart { get; init; }

    /// <summary>
    /// Worker aynı olayları birden çok kez alabilir (Temporal: capabilities.discard_speculative_workflow_task_with_events):
    /// olay taşımış spekülatif turn de atılabilir.
    /// </summary>
    public bool DiscardSpeculativeWithEvents { get; init; }

    /// <summary>
    /// Worker yeni turn istiyor (Temporal: force_create_new_workflow_task; local activity heartbeat'i): komut olmasa da
    /// turn yazılır ve yeni turn açılır.
    /// </summary>
    public bool ForceNewTurn { get; init; }

    /// <summary>
    /// Eager activity açık (Temporal: system.enableActivityEagerExecution): <c>request_eager_execution</c> isteyen ve
    /// workflow'un task queue'sundaki activity'ler aynı yazıda başlatılıp cevapta döner
    /// (<see cref="FlowMachine.LastEagerSteps"/>).
    /// </summary>
    public bool EagerActivities { get; init; }

    /// <summary>
    /// Görev jetonundaki başlatma zamanı (Temporal: token.started_time); verilmişse turn'ünkiyle aynı olmalı. Aynı olay
    /// kimlikleriyle yeniden açılmış spekülatif turn'e eski worker'ın geç tamamlaması uygulanmasın.
    /// </summary>
    public DateTimeOffset? StartedTime { get; init; }

    /// <summary>
    /// Realm'in search attribute şeması: upsert, child ve continue-as-new komutlarının değerleri buna göre doğrulanır.
    /// Yoksa yalnızca boyut denetlenir.
    /// </summary>
    public SearchAttributeSchema? SearchAttributeSchema { get; init; }

    /// <summary>
    /// Komutlardaki hedef namespace adlarının çözülmüş kimlikleri (child, dış signal ve dış iptal). Namespace kimliği
    /// kayıttan gelir (addan türetilmemiş olabilir); yoksa addan türetilir (testler, kayıtsız kurulum).
    /// </summary>
    public IReadOnlyDictionary<string, RealmId>? TargetRealms { get; init; }

    /// <summary>
    /// Komutlardaki Nexus endpoint'lerinin kimlikleri (adla); kayıtlı olmayan ad yoktur. null: Nexus bu kümede henüz açık
    /// değil, komut reddedilir.
    /// </summary>
    public IReadOnlyDictionary<string, Guid>? NexusEndpoints { get; init; }
}

/// <summary>Bir işlemin sonucu. Beklenen durumlar istisna değil sonuçtur.</summary>
public enum FlowOpResult : byte
{
    Ok = 1,

    /// <summary>İstek, durumun güncel hâline uymuyor (eski bir turn, bitmiş bir step, yanlış attempt). Yok sayılır.</summary>
    Stale = 2,

    /// <summary>Flow kapanmış.</summary>
    Closed = 3,

    /// <summary>İstek geçersiz (ör. bilinmeyen bir alarm türü).</summary>
    Invalid = 4,

    /// <summary>
    /// Turn'ün komutları reddedildi: WorkflowTaskFailed yazıldı ve yeni bir deneme zamanlandı (değişiklikler yazılmalı).
    /// Runner'a hata dönülmeli (Temporal: InvalidArgument), aksi halde SDK komutlarının kabul edildiğini sanar.
    /// Ayrıntı <see cref="FlowMachine.LastRejection"/>'da.
    /// </summary>
    Rejected = 5,

    /// <summary>Bir sınır aşıldı (ör. turn çalışırken biriken sinyal sayısı); hiçbir şey değişmedi.</summary>
    LimitExceeded = 6,

    /// <summary>
    /// Workflow duraklatılmış ve istek yeni bir turn istiyor (turn heartbeat'i, ForceCreateNewWorkflowTask); hiçbir şey
    /// değişmedi (Temporal: FailedPrecondition).
    /// </summary>
    Paused = 7,
}

/// <summary>Bekleyen iş sayısı sınırları (kural 6). Aşan turn, Temporal'daki gibi ilgili nedenle başarısız olur.</summary>
public sealed record FlowMachineLimits
{
    public static readonly FlowMachineLimits Default = new();

    /// <summary>
    /// Düğümde yürürlükteki workflow kuralları (Hold): uyan run'ın turn'ü açılmaz ya da dağıtılmaz, update ve query
    /// reddedilir (bkz. <see cref="FlowMachine.HeldBy"/>). Yoksa kural uygulanmaz.
    /// </summary>
    public Rules.WorkflowRuleBook? Rules { get; init; }

    public int MaxPendingSteps { get; init; } = 2_000;
    public int MaxPendingTimers { get; init; } = 2_000;

    /// <summary>Sonucu beklenen dış signal ve dış iptal sayısı (Temporal: NumPendingSignalsLimit, NumPendingCancelRequestsLimit).</summary>
    public int MaxPendingExternalSignals { get; init; } = 2_000;
    public int MaxPendingExternalCancels { get; init; } = 2_000;

    /// <summary>Bekleyen (başlatılmış, kapanmamış) child workflow sayısı (Temporal: NumPendingChildExecutionsLimit).</summary>
    public int MaxPendingChildren { get; init; } = 2_000;

    /// <summary>Bekleyen Nexus işlemleri (Temporal: component.nexusoperations.limit.operation.concurrency, varsayılan 2 000).</summary>
    public int MaxPendingNexusOperations { get; init; } = 2_000;

    /// <summary>Nexus servis ve işlem adlarının en büyük boyutu (Temporal: limit.service.name.length, limit.operation.name.length).</summary>
    public int MaxNexusNameBytes { get; init; } = 1_000;

    /// <summary>Bir Nexus işleminin başlıklarının toplam boyutu (Temporal: limit.header.size).</summary>
    public int MaxNexusHeaderBytes { get; init; } = 8_192;

    /// <summary>Komutlardaki workflow ID ve namespace adlarının en büyük UTF-8 boyutu (Temporal: MaxIDLengthLimit).</summary>
    public int MaxIdBytes { get; init; } = 1_000;

    /// <summary>Komutlar başka bir realm'deki workflow'u hedefleyebilir mi (Temporal: system.enableCrossNamespaceCommands, varsayılan kapalı).</summary>
    public bool AllowCrossRealmCommands { get; init; }

    /// <summary>
    /// Turn çalışırken gelen kutusunda en fazla bu kadar olay varken yeni bir signal kabul edilir (sayım bütün
    /// olayları kapsar). İç olaylar (timer, step sonucu, zaman aşımı) reddedilmez: onları reddetmek alarmların ya da
    /// sonuçların kaybı demek olurdu. Büyük gelen kutusu journal'a birden çok düğüm olarak yazılır.
    /// </summary>
    public int MaxBufferedSignals { get; init; } = 1_000;

    /// <summary>Kabul edilen en uzun süre (Temporal: 100 yıl); daha uzunu zaman hesabını taşırır.</summary>
    public TimeSpan MaxDuration { get; init; } = TimeSpan.FromDays(36_500);

    /// <summary>
    /// Geçmiş bu kadar olayı ya da baytı aşınca çalıştırma sonlandırılır (Temporal: HistoryCountLimitError 51200,
    /// HistorySizeLimitError 50 MB). Sınırsız büyüyen geçmiş her turn'de baştan replay edilir ve belleği tüketir.
    /// </summary>
    public int MaxHistoryEvents { get; init; } = 51_200;
    public long MaxHistoryBytes { get; init; } = 50L * 1024 * 1024;

    /// <summary>Bu eşiklerin üstünde WorkflowTaskStarted runner'a continue-as-new önerir (Temporal: 4096 olay, 4 MB).</summary>
    public int SuggestContinueAsNewEvents { get; init; } = 4_096;
    public long SuggestContinueAsNewBytes { get; init; } = 4L * 1024 * 1024;

    /// <summary>Tek bir payload alanının (girdi, sonuç, hata) en büyük boyutu (Temporal: BlobSizeLimitError 2 MB).</summary>
    public int MaxPayloadBytes { get; init; } = 2 * 1024 * 1024;

    /// <summary>Bir çalıştırmanın kabul ettiği en çok signal (Temporal: MaximumSignalsPerExecution 10000).</summary>
    public int MaxSignalsPerRun { get; init; } = 10_000;

    /// <summary>
    /// Çalışan bir run'a eklenebilecek en çok başlatma isteği (<see cref="FlowMachine.AttachToRun"/>). Kimlikler run'ın her
    /// yazısında kodlanan bilgisinde durur; Temporal'da karşılığı olmayan bir sınır.
    /// </summary>
    public int MaxAttachedRequests { get; init; } = 2_000;

    /// <summary>Bir run'ın tamamlanma geri çağrıları (Temporal: system.maxCallbacksPerWorkflow, varsayılan 32).</summary>
    public int MaxCallbacks { get; init; } = 32;

    /// <summary>
    /// Realm'in saklama süresi (Temporal: namespace retention): run kapanırken kapanış zamanı + bu süreye silme alarmı kurulur.
    /// Null dönerse (süre henüz bilinmiyor) alarm <see cref="FlowMachine.UnknownRetentionRecheck"/> sonraya kurulur ve
    /// ateşlenince süre yeniden hesaplanır: hiçbir run erken silinmez ya da unutulmaz. Kendisi null ise alarm kurulmaz
    /// (testler, gömülü kullanım).
    /// </summary>
    public Func<RealmId, TimeSpan?>? Retention { get; init; }

    /// <summary>
    /// Zincirde art arda iki run'ın ilk turn'leri arasındaki en kısa süre (Temporal: history.workflowIdReuseMinimalInterval,
    /// 1 sn; ContinueAsNewMinBackoff): hızla continue-as-new yapan (ya da hemen başarısız olup yeniden denenen) workflow
    /// sıkı döngüye girmesin. Run bundan kısa sürdüyse ardılın ilk turn'ü aradaki fark kadar bekletilir.
    /// </summary>
    public TimeSpan MinRunInterval { get; init; } = TimeSpan.FromSeconds(1);

    /// <summary>Bir çalıştırmanın alabileceği en çok farklı update (reddedilenler hariç; Temporal: history.maxTotalUpdates).</summary>
    public int MaxUpdatesPerRun { get; init; } = 2_000;

    /// <summary>Aynı anda kabul ya da sonuç bekleyen en çok update (Temporal: history.maxInFlightUpdates).</summary>
    public int MaxInFlightUpdates { get; init; } = 10;

    /// <summary>Bekleyen (kabul edilmemiş) update isteklerinin toplam boyutu (Temporal: history.maxInFlightUpdatePayloads).</summary>
    public long MaxInFlightUpdateBytes { get; init; } = 20L * 1024 * 1024;

    /// <summary>
    /// İptal ve sonlandırma isteklerindeki serbest metinler (reason, identity) için üst sınır (UTF-8 bayt). Temporal
    /// identity'yi 1000 karakterle sınırlar; reason için ayrı bir sınır yok, ama geçmişi şişirmesin diye sınırlanır.
    /// </summary>
    public int MaxIdentityBytes { get; init; } = 1_000;
    public int MaxReasonBytes { get; init; } = 32 * 1024;

    /// <summary>
    /// Workflow'un ilerlemeden (komutsuz ForceCreateNewWorkflowTask ile, ör. uzun local activity) turn'ü uzatabileceği
    /// toplam süre (Temporal: history.workflowTaskHeartbeatTimeout, 30 dk). Aşılınca turn zaman aşımına düşer.
    /// </summary>
    public TimeSpan MaxTurnHeartbeat { get; init; } = TimeSpan.FromMinutes(30);
}

/// <summary>Bir yazıyla kuyruğa girecek iş. Task ID'si yazı sırasında cell'den alınır.</summary>
public readonly record struct PendingTask(CellQueueKind Kind, DateTimeOffset FireAt, IMessage Record);

/// <summary>
/// Bir turn'ün reddedilme nedeni. <see cref="Terminates"/> ise turn yeniden denenmez, çalıştırma sonlandırılır
/// (Temporal: sınırı aşan payload; aynı komut her denemede aynı sonucu verir, yeniden denemek sonsuz döngü olurdu).
/// </summary>
public readonly record struct TurnRejection(WorkflowTaskFailedCause Cause, string Message, bool Terminates = false)
{
    /// <summary>Turn heartbeat süresini aştı: WorkflowTaskTimedOut yazıldı (Temporal: NotFound "workflow task heartbeat timeout").</summary>
    public bool HeartbeatTimedOut { get; init; }
}

/// <summary>
/// Son kayıttan bu yana birikmiş değişiklikler. Motor bunu tek bir journal yazısına ve tek bir flow yazısına çevirir.
/// <see cref="Events"/> ID'leri verilmiş, journal'a gidecek olaylardır; <see cref="InboxAppend"/> turn çalışırken
/// gelen ve ID'siz bekleyen olaylardır.
/// </summary>
public sealed record FlowChanges(
    IReadOnlyList<HistoryEvent> Events,
    IReadOnlyList<HistoryEvent> InboxAppend,
    bool ClearInbox,
    IReadOnlyCollection<long> UpsertSteps,
    IReadOnlyCollection<long> DeleteSteps,
    IReadOnlyCollection<string> UpsertAlarms,
    IReadOnlyCollection<string> DeleteAlarms,
    IReadOnlyCollection<long> UpsertLinks,
    IReadOnlyCollection<long> DeleteLinks,
    IReadOnlyList<PendingTask> Tasks)
{
    public static readonly FlowChanges None = new([], [], false, [], [], [], [], [], [], []);

    /// <summary>
    /// <see cref="UpsertSteps"/>'tan zamanlama öznitelikleri (input) yeni ya da değişmiş olanlar: yalnızca bunların input'u
    /// yeniden yazılır (heartbeat, deneme, başlama input'u yazmaz).
    /// </summary>
    public IReadOnlyCollection<long> UpsertStepInputs { get; init; } = [];

    public IReadOnlyCollection<long> UpsertNexusOperations { get; init; } = [];

    public IReadOnlyCollection<long> DeleteNexusOperations { get; init; } = [];

    public IReadOnlyCollection<long> UpsertCallbacks { get; init; } = [];

    public bool IsEmpty => Events.Count == 0 && InboxAppend.Count == 0 && !ClearInbox && UpsertSteps.Count == 0 && DeleteSteps.Count == 0
        && UpsertAlarms.Count == 0 && DeleteAlarms.Count == 0 && UpsertLinks.Count == 0 && DeleteLinks.Count == 0 && Tasks.Count == 0
        && UpsertNexusOperations.Count == 0 && DeleteNexusOperations.Count == 0 && UpsertCallbacks.Count == 0;
}

/// <summary>
/// Bir flow çalıştırmasının saf durum makinesi (Temporal: mutable state + task generator + command handler'ın Faz 1 kısmı).
/// I/O yapmaz, saat dışarıdan verilir; aynı girdiler aynı olayları üretir. Tek yazar tarafından kullanılır.
/// Değişiklikler <see cref="TakeChanges"/> ile alınır; yazı başarısız olursa makine atılıp kayıttan yeniden
/// yüklenmelidir (bellekteki durum geri alınmaz).
///
/// Olay kuralları:
/// - Turn (workflow task) çalışırken gelen olaylar (signal, step sonucu, timer) journal'a değil gelen kutusuna gider;
///   turn bitince (tamamlanma, başarısızlık, zaman aşımı) komut olaylarından sonra sırayla journal'a eklenir
///   (Temporal: buffered events).
/// - Step başladığında olay yazılmaz; ActivityTaskStarted, sonuç olayıyla birlikte yazılır (Temporal'ın retry'lı
///   activity davranışı). Böylece gelen kutusundaki olayların ID'leri flush sırasında tutarlı verilir.
/// - Süreler (Duration) sıfır ya da yoksa "ayarlanmamış" sayılır (SDK'lar ayarsız süreyi 0 gönderir).
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Sistemin kullandığı task queue adlarının öneki (lane bölümleri); kullanıcı adı bununla başlayamaz.</summary>
    public const string ReservedTaskQueuePrefix = "/_sys/";

    /// <summary>Bu denemeden itibaren başarısız turn'ler geri çekilmeyle yeniden dağıtılır (sonsuz sıcak döngü yok).</summary>
    public const int TurnBackoffFromAttempt = 3;

    private static readonly TimeSpan MaxTurnBackoff = TimeSpan.FromMinutes(10);
    private static readonly TimeSpan DefaultTurnTimeout = TimeSpan.FromSeconds(10);

    private readonly Dictionary<long, StepInfo> _steps;
    private readonly Dictionary<string, AlarmInfo> _alarms;
    private readonly Dictionary<long, LinkInfo> _links;
    private readonly List<HistoryEvent> _inbox;
    private readonly FlowMachineLimits _limits;
    private int _unstartedSteps; // lane'de bekleyen (başlamamış, geri çekilmede olmayan) step'ler
    private int _backoffSteps;   // yeniden deneme için geri çekilmede bekleyen step'ler

    // Zamanlama öznitelikleri (input) kayıttakinden farklı step'ler: yeni step, seçenek değişikliği, eski biçimden okunan.
    // Öznitelikler yerinde değiştirilmez; step.Scheduled'a atama yapan her yer MarkInputChanged çağırır.
    private HashSet<long>? _changedInputs;
    /// <summary>Görünürlük kaydını etkileyen bir değişiklik oldu (başlangıç, kapanış, search attribute, memo): yazıya catalog görevi eklenir.</summary>
    private bool _catalogChanged;
    private bool _clearInbox;
    private FlowSuccessor? _successor;
    private long _batchFirstEventId; // bu yazının ilk olayının ID'si (journal düğümü buradan başlar)
    private bool _speculativeCommitObserved;
    public const string TaskTypeWorkflow = "Workflow";
    public const string TaskTypeActivity = "Activity";
    private bool _closedNow;         // run bu işlemde kapandı: kapanış işleri (ebeveyne bildirim, kapanış politikası) eklenecek

    private FlowMachine(FlowInfo info, long nextEventId, Dictionary<long, StepInfo> steps, Dictionary<string, AlarmInfo> alarms,
        Dictionary<long, LinkInfo> links, List<HistoryEvent> inbox, FlowMachineLimits limits, Func<long, bool>? storedInput = null)
    {
        Info = info;
        NextEventId = nextEventId;
        _steps = steps;
        _alarms = alarms;
        _links = links;
        _inbox = inbox;
        _limits = limits;
        // Sözlüğün kendisi gezilir: .Values her makinede ayrı bir ValueCollection nesnesi kurup sözlükte tutardı.
        foreach (var (_, s) in steps)
        {
            if (s.RetryAt is not null)
            {
                _backoffSteps++;
            }
            else if (s.StartedTime is null)
            {
                _unstartedSteps++;
            }
        }
        // storedInput: zamanlama öznitelikleri ayrı parçada okunmuş step'ler. Öbürleri (öznitelikler eski biçimde step
        // kaydının içinde) ilk yazıda ayrı parçaya taşınır.
        if (storedInput is not null)
        {
            foreach (var (id, step) in steps)
            {
                if (step.Scheduled is not null && !storedInput(id))
                {
                    MarkInputChanged(id);
                }
            }
        }
    }

    public FlowInfo Info { get; }
    public long NextEventId { get; private set; }
    public IReadOnlyDictionary<long, StepInfo> Steps => _steps;
    public IReadOnlyDictionary<string, AlarmInfo> Alarms => _alarms;

    /// <summary>Sonucu beklenen dış işler (dış signal, dış iptal), başlatan olayın ID'siyle.</summary>
    public IReadOnlyDictionary<long, LinkInfo> Links => _links;

    /// <summary>Kalıcı gelen kutusu (yazılmış ama henüz journal'a geçmemiş olaylar).</summary>
    public IReadOnlyList<HistoryEvent> Inbox => _inbox;

    /// <summary>Son <see cref="FlowOpResult.Rejected"/> sonucunun nedeni.</summary>
    public TurnRejection? LastRejection { get; private set; }

    public bool IsRunning => Info.Status == (int)WorkflowExecutionStatus.Running;
    private bool TurnInFlight => Info.Turn is { StartedEventId: > 0 };
    private bool TurnPending => Info.Turn is not null;

    // ------------------------------------------------------------------ oluşturma

    /// <summary>
    /// Yeni bir çalıştırma: WorkflowExecutionStarted + ilk turn (gecikme varsa ilk turn gecikme bitince zamanlanır).
    /// Run zaman aşımı gecikmeden sonra başlar ve zincirin bitiş anını aşamaz.
    /// </summary>
    public static FlowMachine Start(FlowStartRequest request, Guid runId, Guid journalTreeId, DateTimeOffset now, FlowMachineLimits? limits = null)
    {
        ArgumentNullException.ThrowIfNull(request);
        var max = (limits ?? FlowMachineLimits.Default).MaxDuration;
        TimeSpan? Clamp(TimeSpan? t) => t is { } v && v > TimeSpan.Zero ? (v < max ? v : max) : null; // çok büyük süre zaman hesabını taşırmasın
        var turnTimeout = Clamp(request.TurnTimeout) ?? DefaultTurnTimeout;
        var delay = Clamp(request.FirstTurnDelay) ?? TimeSpan.Zero;
        string cronSchedule = request.CronSchedule ?? "";
        if (request.Continuation is null && cronSchedule.Length > 0 && WorkflowCron.Parse(cronSchedule, out _)?.Next(now) is { } firstTick)
        {
            delay = firstTick - now; // Temporal: ilk cron run'ı sonraki zamanlamada başlar
        }
        var executionTimeout = Clamp(request.ExecutionTimeout);
        var continuation = request.Continuation;
        DateTimeOffset? expiration = continuation is not null
            ? continuation.ExecutionExpiration
            : executionTimeout is { } total ? now + total : null; // Temporal: başlatma gecikmesi dahil değil
        var runTimeout = Clamp(request.RunTimeout);
        if (continuation is null && executionTimeout is { } chain && (runTimeout is null || runTimeout > chain))
        {
            runTimeout = chain; // Temporal: run süresi yoksa ya da daha uzunsa zincir süresine eşitlenir
        }

        var info = new FlowInfo
        {
            RealmId = request.Realm.ToString(),
            FlowId = request.FlowId,
            RunId = runId.ToString(),
            WorkflowType = request.WorkflowType,
            TaskQueue = request.TaskQueue,
            TurnTimeout = Duration.FromTimeSpan(turnTimeout),
            StartTime = Timestamp.FromDateTimeOffset(now),
            Status = (int)WorkflowExecutionStatus.Running,
            CreateRequestId = request.RequestId,
            JournalTreeId = ByteString.CopyFrom(journalTreeId.ToByteArray()),
            JournalBranchId = ByteString.CopyFrom(journalTreeId.ToByteArray()),
            FirstRunId = (continuation?.FirstRunId ?? runId).ToString(),
            PreviousRunId = continuation?.PreviousRunId.ToString() ?? "",
            Attempt = continuation?.Attempt ?? 1,
            Memo = request.Memo,
            SearchAttributes = WithoutEmpty(request.SearchAttributes),
            RunTimeout = ToDuration(runTimeout),
            ExecutionTimeout = ToDuration(executionTimeout),
            ExecutionExpirationTime = expiration is { } e ? Timestamp.FromDateTimeOffset(e) : null,
            ExecutionTime = Timestamp.FromDateTimeOffset(now + delay),
            RetryPolicy = request.RetryPolicy is null ? null : NormalizeRetryPolicy(request.RetryPolicy),
            CronSchedule = cronSchedule,
            RealmName = request.RealmName ?? "",
            ParentRealmId = request.Parent?.RealmId ?? "",
            ParentRealmName = request.Parent?.RealmName ?? "",
            ParentFlowId = request.Parent?.FlowId ?? "",
            ParentRunId = request.Parent?.RunId ?? "",
            ParentInitiatedEventId = request.Parent?.InitiatedEventId ?? 0,
            RootFlowId = request.Parent?.RootFlowId ?? request.Parent?.FlowId ?? "",
            RootRunId = request.Parent?.RootRunId ?? request.Parent?.RunId ?? "",
            ParentOriginalRunId = request.Parent?.OriginalRunId ?? "",
            OriginalRunId = runId.ToString(),
            ChainStartTime = continuation?.ChainStart is { } chainStart ? Timestamp.FromDateTimeOffset(chainStart) : null,
            UserMetadata = request.UserMetadata,
            Priority = request.Priority,
            CloseWatcher = request.Watcher,
            NexusSerializationContext = request.NexusContext,
        };

        var machine = new FlowMachine(info, nextEventId: 1, [], [], [], [], limits ?? FlowMachineLimits.Default);
        // Durdurulan workflow'un ilk turn'ü başlatmayla birlikte başlatılmaz: kuyruğa gider ve orada bekler.
        var eagerTurn = machine.HeldBy is null ? request.EagerTurn : null;
        var started = machine.NewEvent(EventType.WorkflowExecutionStarted, now);
        started.WorkflowExecutionStartedEventAttributes = new WorkflowExecutionStartedEventAttributes
        {
            WorkflowType = new WorkflowType { Name = request.WorkflowType },
            TaskQueue = new TaskQueue { Name = request.TaskQueue, Kind = TaskQueueKind.Normal },
            Input = request.Input,
            WorkflowExecutionTimeout = info.ExecutionTimeout,
            WorkflowRunTimeout = info.RunTimeout,
            WorkflowTaskTimeout = info.TurnTimeout,
            WorkflowExecutionExpirationTime = info.ExecutionExpirationTime,
            FirstWorkflowTaskBackoff = delay > TimeSpan.Zero ? Duration.FromTimeSpan(delay) : null,
            OriginalExecutionRunId = info.RunId,
            FirstExecutionRunId = info.FirstRunId,
            ContinuedExecutionRunId = continuation?.PreviousRunId.ToString() ?? "",
            Initiator = continuation?.Initiator ?? ContinueAsNewInitiator.Unspecified,
            ContinuedFailure = continuation?.ContinuedFailure ?? request.ContinuedFailure,
            LastCompletionResult = continuation?.LastCompletionResult ?? request.LastCompletionResult,
            Identity = request.Identity,
            Attempt = info.Attempt,
            WorkflowId = request.FlowId,
            Header = request.Header,
            Memo = request.Memo,
            SearchAttributes = info.SearchAttributes,
            RetryPolicy = info.RetryPolicy,
            CronSchedule = cronSchedule,
            Priority = request.Priority,
            EagerExecutionAccepted = eagerTurn is not null && delay == TimeSpan.Zero,
            PropagatedNexusSerializationContext = request.NexusContext,
        };
        started.UserMetadata = request.UserMetadata;
        started.Links.AddRange(request.Links);
        if (request.Callbacks.Count > 0)
        {
            started.WorkflowExecutionStartedEventAttributes.CompletionCallbacks.AddRange(request.Callbacks);
            machine.AddCallbacks(request.Callbacks, request.RequestId, now);
        }
        if (request.Parent is { } parent)
        {
            var attrs = started.WorkflowExecutionStartedEventAttributes;
            // Temporal: kökü kendisi olan workflow'da boş; child'da zincirin kökü.
            attrs.RootWorkflowExecution = new WorkflowExecution { WorkflowId = info.RootFlowId, RunId = info.RootRunId };
            attrs.ParentWorkflowNamespace = parent.RealmName;
            attrs.ParentWorkflowNamespaceId = parent.RealmId;
            attrs.ParentWorkflowExecution = new WorkflowExecution { WorkflowId = parent.FlowId, RunId = parent.RunId };
            attrs.ParentInitiatedEventId = parent.InitiatedEventId;
        }
        machine.Append(started);
        if (request.InitialSignal is { } signal)
        {
            // Temporal: Started, Signaled, WorkflowTaskScheduled (signal ilk turn'le birlikte görülür).
            machine.Info.SignalCount++;
            if (!string.IsNullOrEmpty(signal.RequestId))
            {
                machine.Info.SignalRequestIds.Add(signal.RequestId);
            }
            machine.Append(machine.SignaledEvent(signal, now));
        }

        // Run'ın bitişi: gecikme + run süresi, zincirin bitişini aşamaz.
        DateTimeOffset? runEnd = runTimeout is { } run ? now + delay + run : null;
        if (expiration is { } chainEnd && (runEnd is null || chainEnd < runEnd))
        {
            runEnd = chainEnd;
        }
        if (runEnd is { } end)
        {
            machine.AddAlarmTask(end, machine.NewAlarmRecord(r => r.RunTimeout = new RunTimeout()));
        }
        if (request.Activity is { } activity)
        {
            machine.StartStandaloneActivity(activity, now);
        }
        else if (request.Schedule is { } schedule)
        {
            machine.StartSchedule(schedule, now);
        }
        else if (request.Batch is { } batch)
        {
            machine.StartBatch(batch, now);
        }
        else if (delay > TimeSpan.Zero)
        {
            info.FirstTurnTime = Timestamp.FromDateTimeOffset(now + delay);
            machine.AddAlarmTask(now + delay, machine.NewAlarmRecord(r => r.FirstTurn = new FirstTurn()));
        }
        else
        {
            // Eager başlatma: turn aynı yazıda başlatılır (Temporal gibi), kuyruğa dağıtılmaz; worker almazsa StartToClose
            // zaman aşımıyla sonraki deneme normal yoldan dağıtılır.
            machine.ScheduleTurn(now, attempt: 1, dispatch: eagerTurn is null);
            if (eagerTurn is { } eager && machine.Info.Turn is { } first)
            {
                machine.RecordTurnStarted(first.ScheduledEventId, eager.RequestId, eager.Identity, now);
            }
        }
        machine.UpdateWaitReasons(now);
        machine._catalogChanged = true;
        return machine;
    }

    /// <summary>
    /// Kapanırken doğan ardıl run (continue-as-new): motor onu kapanışla aynı yazıda oluşturur. Alındıktan sonra
    /// temizlenir.
    /// </summary>
    public FlowSuccessor? TakeSuccessor()
    {
        var successor = _successor;
        _successor = null;
        return successor;
    }

    /// <summary>Kayıttan yükler (codec tarafından çözülmüş parçalarla).</summary>
    public static FlowMachine Load(FlowInfo info, long nextEventId, IEnumerable<StepInfo> steps, IEnumerable<AlarmInfo> alarms,
        IEnumerable<HistoryEvent> inbox, FlowMachineLimits? limits = null, IEnumerable<LinkInfo>? links = null,
        Func<long, bool>? storedInput = null, IEnumerable<NexusOperationInfo>? nexusOperations = null,
        IEnumerable<CompletionCallbackInfo>? callbacks = null)
    {
        ArgumentNullException.ThrowIfNull(info);
        ArgumentNullException.ThrowIfNull(steps);
        ArgumentNullException.ThrowIfNull(alarms);
        ArgumentNullException.ThrowIfNull(inbox);
        return new FlowMachine(info, nextEventId,
            steps.ToDictionary(s => s.ScheduledEventId),
            alarms.ToDictionary(a => a.TimerId, StringComparer.Ordinal),
            links?.ToDictionary(l => l.InitiatedEventId) ?? [],
            inbox.ToList(),
            limits ?? FlowMachineLimits.Default,
            storedInput)
        {
            _nexus = nexusOperations?.ToDictionary(o => o.ScheduledEventId),
            _callbacks = callbacks?.ToDictionary(c => c.Index),
        };
    }

    // ------------------------------------------------------------------ turn (workflow task)

    /// <summary>
    /// Matching turn'ü bir runner'a verdi. Aynı request ID ile tekrar gelirse idempotenttir. <paramref name="stickyQueue"/>:
    /// poll eden worker'ın sticky kuyruğu (normal kuyruktan poll ise null). Sticky turn başka bir kuyruktan alınırsa
    /// (worker yakın zamanda poll etmediği için normal kuyruğa düştü) sticky kapanır; normal turn sticky poller'a verilmez
    /// (Temporal ile aynı).
    /// </summary>
    public FlowOpResult RecordTurnStarted(long scheduledEventId, string requestId, string identity, DateTimeOffset now, string? stickyQueue = null)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var turn = Info.Turn;
        if (turn is null || turn.ScheduledEventId != scheduledEventId || turn.RetryAt is not null)
        {
            return FlowOpResult.Stale;
        }
        if (turn.StartedEventId > 0)
        {
            return turn.RequestId == requestId ? FlowOpResult.Ok : FlowOpResult.Stale;
        }
        if (IsPaused)
        {
            return FlowOpResult.Stale; // duraklatıldı: kuyruktaki görev bayatlar, duraklatma kalkınca yeniden dağıtılır
        }
        if (!string.IsNullOrEmpty(stickyQueue) && (!turn.Sticky || !IsSticky))
        {
            // Turn normal kuyruğa geçmiş ya da sticky sıfırlanmış (worker run'ı önbellekten attı): sticky poller'a
            // verilmez, turn zaman aşımıyla normal kuyruğa geçer (Temporal: recordworkflowtaskstarted).
            return FlowOpResult.Stale;
        }
        if (turn.Sticky && stickyQueue != turn.TaskQueue)
        {
            ClearSticky(); // başka worker aldı: o worker run'ı baştan replay eder
        }

        var started = NewEvent(EventType.WorkflowTaskStarted, now);
        started.WorkflowTaskStartedEventAttributes = new WorkflowTaskStartedEventAttributes
        {
            ScheduledEventId = scheduledEventId,
            Identity = identity,
            RequestId = requestId,
            HistorySizeBytes = Info.HistorySizeBytes,
        };
        if (NextEventId > _limits.SuggestContinueAsNewEvents)
        {
            started.WorkflowTaskStartedEventAttributes.SuggestContinueAsNew = true;
            started.WorkflowTaskStartedEventAttributes.SuggestContinueAsNewReasons.Add(SuggestContinueAsNewReason.TooManyHistoryEvents);
        }
        if (Info.HistorySizeBytes > _limits.SuggestContinueAsNewBytes)
        {
            started.WorkflowTaskStartedEventAttributes.SuggestContinueAsNew = true;
            started.WorkflowTaskStartedEventAttributes.SuggestContinueAsNewReasons.Add(SuggestContinueAsNewReason.HistorySizeTooLarge);
        }
        turn.RequestId = requestId;
        turn.StartedTime = Timestamp.FromDateTimeOffset(now);
        if (requestId != InlineTurnRequestId) // Temporal yalnızca poll'la başlayan turn'leri ölçer
        {
            // Sticky turn normal kuyruğun adıyla, partition=__sticky__ (Temporal: StickyPartition.MetricTag).
            Pending.Observations.Add(new FlowObservation(FlowObservationKind.TaskStarted, TaskType: TaskTypeWorkflow, TaskQueue: Info.TaskQueue,
                Sticky: turn.Sticky, Total: turn.ScheduledTime is { } scheduled ? now - scheduled.ToDateTimeOffset() : null));
        }
        if (turn.Speculative)
        {
            StartSpeculative(turn, started, now); // olay yazılmaz; zaman aşımı motorun bellekteki zamanlayıcısında
            return FlowOpResult.Ok;
        }
        Append(started);
        turn.StartedEventId = started.EventId;
        AddAlarmTask(now + turn.StartToCloseTimeout.ToTimeSpan(), NewAlarmRecord(r => r.TurnTimeout = new TurnTimeout
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Attempt = turn.Attempt,
            TimeoutType = (int)TimeoutType.StartToClose,
        }));
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Runner turn'ü tamamladı ve komutlar gönderdi. Komutlar önce bütünüyle doğrulanır; geçersizse hiçbiri uygulanmaz,
    /// turn başarısız sayılır (<see cref="FlowOpResult.Rejected"/>). Geçerliyse sırayla uygulanır, ardından gelen
    /// kutusu journal'a boşaltılır ve gerekiyorsa yeni bir turn zamanlanır.
    /// </summary>
    public FlowOpResult CompleteTurn(long startedEventId, TurnCompletion completion, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(completion);
        LastRejection = null;
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (IsPaused && completion.ForceNewTurn)
        {
            return FlowOpResult.Paused; // Temporal: durum değişmeden reddedilir
        }
        var turn = Info.Turn;
        LastTurnDiscarded = false;
        LastTurnStartedInline = false;
        LastEagerSteps = [];
        _eagerCandidates = null;
        if (turn is null || turn.StartedEventId != startedEventId || startedEventId == 0 || !SameStart(turn, completion.StartedTime))
        {
            return FlowOpResult.Stale;
        }

        var commands = completion.Commands;
        LastUpdateOutcomes = [];
        _turnSchema = completion.SearchAttributeSchema;
        _turnTargets = completion.TargetRealms;
        _turnNexusEndpoints = completion.NexusEndpoints;
        var validation = ValidateCommands(turn, completion, out int canceledBufferedTimers) ?? ValidateMessages(commands, completion);
        _turnSchema = null; // makine önbellekte kalır; şema yalnızca bu doğrulama için
        if (validation is { } error)
        {
            if (error.Terminates)
            {
                TerminateRun(error.Message, null, ServerIdentity, now, (turn, error.Cause, completion.Identity, new Failure { Message = error.Message }));
                LastRejection = error;
                return FlowOpResult.Rejected;
            }
            return Reject(turn, error, completion.Identity, now);
        }
        if (TryDiscardSpeculative(completion, out string? commitReason))
        {
            Pending.Observations.Add(new FlowObservation(FlowObservationKind.SpeculativeRolledBack));
            return FlowOpResult.Ok; // yalnızca ret: hiçbir şey yazılmaz
        }
        if (commitReason is not null)
        {
            Pending.Observations.Add(new FlowObservation(FlowObservationKind.SpeculativeCommitted, Reason: commitReason));
            _speculativeCommitObserved = true; // bu turn'ün çevrilmesi close_transaction sayılmaz
        }

        // Gelen kutusunda işlenmemiş olay varken flow kapatılamaz: runner önce o olayları görmeli (Temporal: UnhandledCommand).
        // Aynı turn'ün iptal ettiği ateşlenmiş timer'lar sayılmaz (iptal edildiklerinde olayları atılır).
        if (commands.Any(IsCloseCommand) && _inbox.Count + PendingView.NewInbox.Count - canceledBufferedTimers > 0)
        {
            return Reject(turn, new TurnRejection(WorkflowTaskFailedCause.UnhandledCommand, "Flow has unhandled events; it cannot close yet."),
                completion.Identity, now);
        }

        // Yalnızca turn uzatma (Temporal: WT heartbeat): workflow ilerlemiyor; toplam süre sınırlı.
        bool heartbeat = completion.ForceNewTurn && commands.Count == 0 && completion.Messages.Count == 0;
        if (heartbeat && turn.OriginalScheduledTime?.ToDateTimeOffset() is { } original && now > original + _limits.MaxTurnHeartbeat)
        {
            return TimeOutHeartbeat(turn, now);
        }

        Materialize(withTasks: false); // turn bu yazıda biter: kalıcı dispatch ya da alarm gerekmez
        var completed = NewEvent(EventType.WorkflowTaskCompleted, now);
        completed.WorkflowTaskCompletedEventAttributes = new WorkflowTaskCompletedEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Identity = completion.Identity,
            SdkMetadata = completion.SdkMetadata,
            MeteringMetadata = completion.MeteringMetadata,
        };
        Append(completed);
        Info.LastCompletedTurnStartedId = turn.StartedEventId;
        Info.Turn = null;
        SetSticky(completion.StickyQueue, completion.StickyScheduleToStart); // sonraki turn bu worker'a

        // Durdurulan run: eager activity ve aynı yazıda başlatılan turn yok (işleri kuyrukta bekler).
        bool held = HeldBy is not null || IsPaused; // duraklatılmış run da aynı: işler duraklatma kalkınca dağıtılır
        _eagerTurn = completion.EagerActivities && !held;
        var messages = new MessageQueue(completion.Messages);
        foreach (var command in commands)
        {
            if (command.CommandType == CommandType.ProtocolMessage)
            {
                ApplyMessage(messages.Take(command.ProtocolMessageCommandAttributes.MessageId)!, completion, now);
                continue;
            }
            ApplyCommand(command, completed.EventId, now);
        }
        foreach (var message in messages.Remaining())
        {
            ApplyMessage(message, completion, now);
        }
        _eagerTurn = false;
        StartEagerSteps(completion.Identity, now);
        if (IsRunning && !completion.ForceNewTurn)
        {
            RejectUnprocessedInHistory(turn.StartedEventId);
        }

        bool hadBuffered = FlushInbox();
        if (IsRunning && (hadBuffered || completion.ForceNewTurn))
        {
            // Heartbeat zinciri sürüyorsa ilk zamanı taşınır.
            bool inline = completion.ReturnNewTurn && !held;
            ScheduleTurn(now, attempt: 1, heartbeat ? turn.OriginalScheduledTime?.ToDateTimeOffset() : null, dispatch: !inline);
            if (inline)
            {
                StartTurnInline(completion.Identity, now);
            }
        }
        else if (IsRunning && completion.HasPendingUpdates && !IsPaused)
        {
            // Yalnızca gönderilmemiş update'ler için: yazıdan sonra spekülatif turn (Temporal ile aynı). Temporal bunu da
            // cevapta döner; burada kuyruktan (sticky'de doğrudan) gider: bir gidiş-dönüş fazla.
            _speculativeAfterCommit = true;
        }
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>Runner turn'ü başarısız bildirdi (ör. determinizm hatası). Yeni bir deneme zamanlanır.</summary>
    public FlowOpResult FailTurnByRunner(long startedEventId, WorkflowTaskFailedCause cause, Failure? failure, string identity, DateTimeOffset now,
        DateTimeOffset? startedTime = null)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        var turn = Info.Turn;
        if (turn is null || turn.StartedEventId != startedEventId || startedEventId == 0 || !SameStart(turn, startedTime))
        {
            return FlowOpResult.Stale;
        }
        FailTurn(turn, cause, failure ?? new Failure { Message = "Workflow task failed." }, identity, now);
        return FlowOpResult.Ok;
    }

    // ------------------------------------------------------------------ step (activity)

    /// <summary>Matching step'i bir runner'a verdi. Olay yazılmaz; ActivityTaskStarted sonuçla birlikte yazılır.</summary>
    /// <remarks>attempt: dağıtımın denemesi; 0 ise denetlenmez. Önceki denemenin geç kalmış dağıtımı bayattır.</remarks>
    public FlowOpResult RecordStepStarted(long scheduledEventId, string requestId, string identity, DateTimeOffset now, int attempt = 0)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!_steps.TryGetValue(scheduledEventId, out var step) || step.RetryAt is not null
            || (attempt != 0 && attempt != step.Attempt) || (step.Paused && step.StartedTime is null))
        {
            return FlowOpResult.Stale; // yok, geri çekilmede (önceki denemenin geç kalmış dağıtımı) ya da duraklatılmış
        }
        if (step.StartedTime is not null)
        {
            return step.RequestId == requestId ? FlowOpResult.Ok : FlowOpResult.Stale;
        }
        if (IsPaused)
        {
            return FlowOpResult.Stale; // workflow duraklatıldı: görev bayatlar, duraklatma kalkınca yeniden dağıtılır
        }
        if (step.Attempt <= 1 && PauseByActivityRule(step, "Scheduled", now))
        {
            UpdateWaitReasons(now);
            // Activity kuralı duraklattı (Temporal: görev NotFound ile düşer). Duraklatma yazılmalı: Ok döner ama step
            // başlamaz (StartedTime boş); çağıran başlamayı StartedTime'a bakarak anlar.
            return FlowOpResult.Ok;
        }

        step.StartedTime = Timestamp.FromDateTimeOffset(now);
        Pending.Observations.Add(new FlowObservation(FlowObservationKind.TaskStarted, TaskType: TaskTypeActivity, TaskQueue: step.Scheduled.TaskQueue?.Name,
            Total: step.AttemptScheduledTime is { } scheduled ? now - scheduled.ToDateTimeOffset() : null));
        step.RequestId = requestId;
        step.Identity = identity;
        step.LastHeartbeatTime = null;
        _unstartedSteps--;
        Pending.UpsertSteps.Add(scheduledEventId);
        if (Positive(step.Scheduled.StartToCloseTimeout) is { } startToClose)
        {
            AddStepTimeout(step, TimeoutType.StartToClose, now + startToClose);
        }
        if (Positive(step.Scheduled.HeartbeatTimeout) is { } heartbeat)
        {
            AddHeartbeatTimeout(step, now + heartbeat);
        }
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <remarks>attempt: görev jetonundaki deneme; 0 ise denetlenmez. Önceki denemenin geç gelen yanıtı reddedilir.
    /// forceStart: kimlikle tamamlama (Temporal: RespondActivityTaskCompletedById); step başlamamışsa (dağıtılmamış ya da
    /// yeniden deneme beklemesinde) sunucu adına başlatılır, ActivityTaskStarted sonuçla birlikte yazılır.</remarks>
    public FlowOpResult CompleteStep(long scheduledEventId, Payloads? result, string identity, DateTimeOffset now, int attempt = 0,
        bool forceStart = false)
    {
        if (forceStart && IsRunning && _steps.TryGetValue(scheduledEventId, out var unstarted) && unstarted.StartedTime is null
            && (attempt == 0 || unstarted.Attempt == attempt))
        {
            // Temporal: fabricateStartedEvent (istek kimliği boş; duraklatılmış step de tamamlanır, Temporal yalnızca başlamış
            // olmasına bakar). Bekleyen dağıtım ve geri çekilme alarmı step gidince bayattır.
            if (unstarted.RetryAt is not null)
            {
                LeaveBackoff(unstarted);
            }
            unstarted.StartedTime = Timestamp.FromDateTimeOffset(now);
            unstarted.RequestId = "";
            unstarted.Identity = identity;
            _unstartedSteps--;
        }
        if (!TryGetStartedStep(scheduledEventId, attempt, out var step, out var rejection))
        {
            return rejection;
        }
        if (TooLarge(result))
        {
            // Temporal gibi: sınırı aşan sonuç kaydedilmez, step yeniden denenmeyen bir sunucu hatasıyla başarısız olur.
            return FailStep(scheduledEventId, ServerFailure("Complete result exceeds size limit."), identity, now, attempt);
        }
        var completed = NewEvent(EventType.ActivityTaskCompleted, now);
        completed.ActivityTaskCompletedEventAttributes = new ActivityTaskCompletedEventAttributes
        {
            Result = result,
            ScheduledEventId = scheduledEventId,
            Identity = identity,
        };
        FinishStep(step, completed, now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Runner step'in başarısız olduğunu bildirdi. Retry politikası izin veriyorsa journal'a hiçbir şey yazılmaz: step
    /// geri çekilmeden sonra yeniden dağıtılır (Temporal gibi; denemeler yalnızca son sonuçla birlikte görünür).
    /// İzin vermiyorsa ActivityTaskFailed, nedeniyle (RetryState) yazılır.
    /// </summary>
    /// <remarks>lastHeartbeatDetails: runner'ın son heartbeat ayrıntısı; varsa sonraki denemeye taşınır.</remarks>
    public FlowOpResult FailStep(long scheduledEventId, Failure failure, string identity, DateTimeOffset now, int attempt = 0,
        Payloads? lastHeartbeatDetails = null)
    {
        if (!TryGetStartedStep(scheduledEventId, attempt, out var step, out var rejection))
        {
            return rejection;
        }
        if (TooLarge(failure))
        {
            failure = ServerFailure("Failure exceeds size limit.");
        }
        if (lastHeartbeatDetails is not null && !TooLarge(lastHeartbeatDetails))
        {
            step.HeartbeatDetails = lastHeartbeatDetails;
        }
        int attempt0 = step.Attempt;
        if (RetryWhileHeld(step, failure, identity, now, ActivityResult.Failed))
        {
            return FlowOpResult.Ok;
        }
        // Bekleyen sıfırlama da burada uygulanır.
        var retryState = RetryStateAfterAttempt(step, failure, now, out var backoff, out int nextAttempt);
        if (retryState == RetryState.InProgress)
        {
            RetryStepLater(step, failure, identity, nextAttempt, backoff, now, ActivityResult.Failed);
            return FlowOpResult.Ok;
        }
        step.Attempt = attempt0; // sonuç olayı gerçek denemeyi taşır
        var failed = NewEvent(EventType.ActivityTaskFailed, now);
        failed.ActivityTaskFailedEventAttributes = new ActivityTaskFailedEventAttributes
        {
            Failure = failure,
            ScheduledEventId = scheduledEventId,
            Identity = identity,
            RetryState = retryState,
        };
        FinishStep(step, failed, now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Heartbeat (Temporal: RecordActivityTaskHeartbeat): son heartbeat zamanı ve ayrıntısı kaydedilir; heartbeat zaman
    /// aşımı buna göre ölçülür. <paramref name="signal"/>: workflow iptal istedi, step duraklatıldı ya da sıfırlandı
    /// (runner denemeyi bırakmalı).
    /// </summary>
    public FlowOpResult RecordStepHeartbeat(long scheduledEventId, Payloads? details, DateTimeOffset now, out StepHeartbeatSignal signal, int attempt = 0)
    {
        signal = default;
        if (!TryGetStartedStep(scheduledEventId, attempt, out var step, out var rejection))
        {
            return rejection;
        }
        if (TooLarge(details))
        {
            return FlowOpResult.Invalid;
        }
        // Temporal gibi ayrıntı koşulsuz yazılır (boş heartbeat önceki ayrıntıyı temizler).
        step.LastHeartbeatTime = Timestamp.FromDateTimeOffset(now);
        step.HeartbeatDetails = details;
        Pending.UpsertSteps.Add(scheduledEventId);
        // Durdurulan run'ın çalışan activity'sine duraklatıldı denir (Temporal: activity_paused): SDK denemeyi bırakır.
        signal = new StepHeartbeatSignal(step.CancelRequestedEventId != 0, step.Paused || HeldBy is not null, step.ResetRequested);
        return FlowOpResult.Ok;
    }

    /// <summary>Runner, iptal isteğine uyarak step'i iptal edilmiş bildirdi. İptal istenmemişse reddedilir.</summary>
    public FlowOpResult CancelStep(long scheduledEventId, Payloads? details, string identity, DateTimeOffset now, int attempt = 0)
    {
        if (!TryGetStartedStep(scheduledEventId, attempt, out var step, out var rejection))
        {
            return rejection;
        }
        if (step.CancelRequestedEventId == 0)
        {
            return FlowOpResult.Rejected; // Temporal: iptal istenmeden iptal bildirilemez (InvalidArgument)
        }
        if (TooLarge(details))
        {
            details = null; // iptal yine de kaydedilir; ayrıntı sınırı aşıyorsa atılır
        }
        var canceled = NewEvent(EventType.ActivityTaskCanceled, now);
        canceled.ActivityTaskCanceledEventAttributes = new ActivityTaskCanceledEventAttributes
        {
            Details = details,
            LatestCancelRequestedEventId = step.CancelRequestedEventId,
            ScheduledEventId = scheduledEventId,
            Identity = identity,
        };
        FinishStep(step, canceled, now);
        return FlowOpResult.Ok;
    }

    // ------------------------------------------------------------------ dış olaylar ve alarmlar

    /// <summary>Signal: turn çalışıyorsa gelen kutusuna, değilse journal'a; gerekiyorsa turn zamanlanır.</summary>
    public FlowOpResult Signal(string signalName, Payloads? input, Header? header, string identity, string requestId, DateTimeOffset now,
        WorkflowExecution? external = null,
        IReadOnlyList<Link>? links = null)
    {
        // Aynı istek zaten kabul edildi (yanıtı kaybolmuş, istemci yeniden denedi: iletim, cell devri): yazmadan Ok.
        // Temporal gibi kapanış denetiminden önce: teslim edilmiş bir dış signal'ın tekrarı, hedef kapandıktan sonra
        // "bulunamadı" sonucuna dönmesin.
        if (IsSignalAccepted(requestId))
        {
            return FlowOpResult.Ok;
        }
        if (!HasTurns)
        {
            return FlowOpResult.Stale; // standalone activity ve schedule'ın turn'ü yok: workflow işlemleri onlara uygulanmaz
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (TooLarge(input) || TooLarge(header))
        {
            return FlowOpResult.Invalid;
        }
        // Kalıcı ret (Temporal: ErrSignalsLimitExceeded, InvalidArgument; yeniden denemek işe yaramaz): çalıştırma
        // başına signal sınırı ve geçmiş payı. Signal + turn (Scheduled, Started, Completed) için yer bırakılır:
        // signal'lar bir çalıştırmayı sonlandırma sınırının ötesine itmemeli.
        if (Info.SignalCount >= _limits.MaxSignalsPerRun
            || NextEventId - 1 + _inbox.Count + PendingView.NewInbox.Count + SignalHistoryHeadroom > _limits.MaxHistoryEvents)
        {
            return FlowOpResult.Invalid;
        }
        // Geçici ret (ResourceExhausted, istemci geri çekilip yeniden dener): turn sürerken gelen kutusu dolu.
        if (TurnInFlight && _inbox.Count + PendingView.NewInbox.Count >= _limits.MaxBufferedSignals)
        {
            return FlowOpResult.LimitExceeded;
        }
        Info.SignalCount++;
        if (!string.IsNullOrEmpty(requestId))
        {
            Info.SignalRequestIds.Add(requestId);
        }
        AddExternal(now, SignaledEvent(new FlowSignal(signalName, input, header, identity, requestId, external) { Links = links ?? [] }, now));
        return FlowOpResult.Ok;
    }

    /// <summary>Bu istek kimliğiyle bir signal zaten kabul edildi mi.</summary>
    public bool IsSignalAccepted(string requestId) => !string.IsNullOrEmpty(requestId) && Info.SignalRequestIds.Contains(requestId);

    /// <summary>
    /// Çalıştırma, verilen çalıştırmanın child'ı mı (Temporal: child_workflow_only denetimi; workflow ID ve run ID
    /// karşılaştırılır).
    /// </summary>
    public bool IsChildOf(WorkflowExecution? parent, string? parentOriginalRunId = null) =>
        parent is not null && !string.IsNullOrEmpty(Info.ParentFlowId) && Info.ParentFlowId == parent.WorkflowId
        && (Info.ParentRunId == parent.RunId
            // Ebeveyn reset'lendi: yeni run aynı soydandır (base'in başlattığı child'ı devraldı).
            || (!string.IsNullOrEmpty(parentOriginalRunId) && Info.ParentOriginalRunId == parentOriginalRunId));

    /// <summary>Soyun ilk run'ı (Temporal: original_execution_run_id): reset run'ı base'inkini devralır.</summary>
    public string OriginalRunId => OriginalRunIdOf(Info);

    /// <summary>Kaydın soyu; alan boşsa (eski kayıt) run'ın kendisi.</summary>
    public static string OriginalRunIdOf(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return info.OriginalRunId.Length > 0 ? info.OriginalRunId : info.RunId;
    }

    private HistoryEvent SignaledEvent(FlowSignal signal, DateTimeOffset now)
    {
        var signaled = NewEvent(EventType.WorkflowExecutionSignaled, now);
        signaled.WorkflowExecutionSignaledEventAttributes = new WorkflowExecutionSignaledEventAttributes
        {
            SignalName = signal.Name,
            Input = signal.Input,
            Header = signal.Header,
            Identity = signal.Identity,
            RequestId = signal.RequestId,
            ExternalWorkflowExecution = signal.External,
        };
        signaled.Links.AddRange(signal.Links);
        return signaled;
    }

    /// <summary>
    /// Signal-with-start'ın çalışan run'a düşen kısmı: signal verilir; run başlatma gecikmesindeyse gecikme kalkar ve
    /// ilk turn hemen açılır (Temporal: "another SignalWithStart before the delay dispatches the workflow task"). Zincir
    /// geri çekilmeleri (retry, cron, continue-as-new) kalkmaz.
    /// </summary>
    public FlowOpResult SignalFromStart(FlowSignal signal, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(signal);
        var result = Signal(signal.Name, signal.Input, signal.Header, signal.Identity, signal.RequestId, now, links: signal.Links);
        bool startDelay = Info.FirstTurnTime is not null && string.IsNullOrEmpty(Info.CronSchedule) && Info.Attempt <= 1 && FirstRunId == Info.RunId;
        if (result == FlowOpResult.Ok && IsRunning && startDelay && HeldBy is null && !IsPaused) // kabul edilmiş signal'ın tekrarı kapanmış run'a da Ok döner
        {
            // Run fiilen şimdi başlıyor (başlatma gecikmesi kısaldı). Kuralla ertelenen ilk turn'de (ör. kuraldan önce çalışmış
            // run'a signal) başlangıç geçmişte kalmıştır: değişmez.
            if (Info.ExecutionTime is null || Info.ExecutionTime.ToDateTimeOffset() > now)
            {
                Info.ExecutionTime = Timestamp.FromDateTimeOffset(now);
                _catalogChanged = true;
            }
            StartFirstTurn(now);
        }
        return result;
    }

    /// <summary>
    /// Çakışma politikası TerminateExisting: bu run sonlandırılır ve yeni (bağımsız zincirli) run aynı yazıda doğar.
    /// </summary>
    public FlowOpResult TerminateForStart(FlowStartRequest request, Guid newRunId, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(request);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        // Temporal ile aynı neden, ayrıntı ve kimlik (sonlandırmayı sunucu yapar; yeni run ayrıntıda).
        string reason = request.FromTerminateIfRunning ? "TerminateIfRunning WorkflowIdReusePolicy" : "TerminateExisting WorkflowIdConflictPolicy";
        var details = new Payloads
        {
            Payloads_ =
            {
                new Payload
                {
                    Metadata = { ["encoding"] = ByteString.CopyFromUtf8("json/plain") },
                    Data = ByteString.CopyFromUtf8($"\"terminated by new runID: {newRunId}\""),
                },
            },
        };
        TerminateRun(reason, details, ServerIdentity, now, StartedTurnToForceClose(ServerIdentity, failure: null));
        _successor = new FlowSuccessor(request with { Continuation = null }, newRunId);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Workflow iptal isteği (Temporal: RequestCancelWorkflowExecution): WorkflowExecutionCancelRequested olayı signal
    /// gibi yazılır ve turn zamanlanır; workflow kendisi CancelWorkflowExecution komutuyla kapanır. İkinci istek
    /// (aynı ya da farklı istek kimliğiyle) olay yazmaz ve Ok döner.
    /// </summary>
    public FlowOpResult RequestCancel(string reason, string identity, DateTimeOffset now, long externalInitiatedEventId = 0,
        WorkflowExecution? external = null)
    {
        if (!HasTurns)
        {
            return FlowOpResult.Stale; // standalone activity ve schedule'ın turn'ü yok: workflow işlemleri onlara uygulanmaz
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (Info.CancelRequested)
        {
            return FlowOpResult.Ok;
        }
        if (!TextWithinLimits(reason, identity))
        {
            return FlowOpResult.Invalid;
        }
        bool wasHeld = HeldBy is not null;
        Info.CancelRequested = true;
        var requested = NewEvent(EventType.WorkflowExecutionCancelRequested, now);
        requested.WorkflowExecutionCancelRequestedEventAttributes = new WorkflowExecutionCancelRequestedEventAttributes
        {
            Cause = reason,
            Identity = identity,
            ExternalInitiatedEventId = externalInitiatedEventId,
            ExternalWorkflowExecution = external,
        };
        AddExternal(now, requested);
        if (wasHeld)
        {
            ResumeTurnAfterCancel(now);
        }
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// İstemcinin sonlandırması (Temporal: TerminateWorkflowExecution): başlamış turn başarısız yazılır
    /// (ForceCloseCommand), gelen kutusu boşaltılır ve WorkflowExecutionTerminated ile çalıştırma kapanır.
    /// </summary>
    public FlowOpResult Terminate(string reason, Payloads? details, string identity, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (TooLarge(details) || !TextWithinLimits(reason, identity))
        {
            return FlowOpResult.Invalid;
        }
        // Temporal: başlamış turn isteği yapanın kimliğiyle, hatasız ForceCloseCommand olarak kapanır.
        TerminateRun(reason, details, identity, now, StartedTurnToForceClose(identity, failure: null));
        return FlowOpResult.Ok;
    }

    /// <summary>Alarm kuyruğundan gelen kayıt. Eski (artık geçerli olmayan) kayıtlar <see cref="FlowOpResult.Stale"/> döner.</summary>
    public FlowOpResult FireAlarm(AlarmRecord record, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (!string.IsNullOrEmpty(record.RunId) && record.RunId != Info.RunId)
        {
            return FlowOpResult.Stale; // başka bir çalıştırmanın alarmı (savunma)
        }
        if (record.WorkCase == AlarmRecord.WorkOneofCase.RelayRetry)
        {
            return record.RelayRetry.CallbackIndex > 0 ? RequeueCallback(record.RelayRetry, now) : RequeueLink(record.RelayRetry, now); // kapanış işleri kapanmış run'da da sürer
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        return record.WorkCase switch
        {
            AlarmRecord.WorkOneofCase.Timer => FireUserTimer(record.Timer, now),
            AlarmRecord.WorkOneofCase.TurnTimeout => TimeOutTurn(record.TurnTimeout, now),
            AlarmRecord.WorkOneofCase.StepTimeout => TimeOutStep(record.StepTimeout, now),
            AlarmRecord.WorkOneofCase.RunTimeout => TimeOutRun(now),
            AlarmRecord.WorkOneofCase.TurnRetry => RetryTurn(record.TurnRetry, now),
            AlarmRecord.WorkOneofCase.StepRetry => RetryStep(record.StepRetry, now),
            AlarmRecord.WorkOneofCase.FirstTurn => StartFirstTurn(now),
            AlarmRecord.WorkOneofCase.ScheduleWake => FireScheduleWake(record.ScheduleWake, now),
            AlarmRecord.WorkOneofCase.BatchWake => FireBatchWake(record.BatchWake, now),
            AlarmRecord.WorkOneofCase.DispatchRetry => RetryDispatch(record.DispatchRetry, now),
            AlarmRecord.WorkOneofCase.NexusTimeout => FireNexusTimeout(record.NexusTimeout, now),
            AlarmRecord.WorkOneofCase.NexusRetry => RetryNexusCall(record.NexusRetry, now),
            _ => FlowOpResult.Invalid,
        };
    }

    // ------------------------------------------------------------------ değişiklikleri alma

    /// <summary>
    /// Birikmiş değişiklikleri verir ve sıfırlar. Bu işlemde gelen kutusuna eklenen olaylar bundan sonra kalıcı
    /// gelen kutusunun parçası sayılır (yazı başarısız olursa makine zaten atılır).
    /// </summary>
    /// <summary>
    /// Son alımdan bu yana biriken gözlemler (metrik için; bkz. <see cref="FlowObservation"/>). Motor bunları yalnızca
    /// yazı commit edilince kullanır; yazılamayan işlemde makine atılır, gözlemleri de onunla gider. <see cref="TakeChanges"/>
    /// de gözlem üretebilir (geçmiş sınırı yüzünden sonlandırma, spekülatif turn'ün çevrilmesi): ondan sonra çağrılmalı.
    /// </summary>
    public IReadOnlyList<FlowObservation> TakeObservations()
    {
        if (_pending is not { Observations.Count: > 0 } pending)
        {
            return [];
        }
        FlowObservation[] taken = [.. pending.Observations];
        pending.Observations.Clear();
        ReleasePendingIfEmpty();
        return taken;
    }

    public FlowChanges TakeChanges()
    {
        if (HasPendingChanges)
        {
            Materialize(); // yazı yapılacak: spekülatif turn kalıcı durumda olamaz (Temporal: closeTransaction'da çevrilir)
        }
        EnforceHistoryLimit();
        if (_closedNow)
        {
            _closedNow = false;
            AddCloseLink();
            ScheduleCallbacks();
            AddRetentionAlarm();
        }
        if (_catalogChanged)
        {
            _catalogChanged = false;
            Pending.Tasks.Add(new PendingTask(CellQueueKind.Catalog, default, new CatalogRecord
            {
                RealmId = Info.RealmId,
                FlowId = Info.FlowId,
                RunId = Info.RunId,
            }));
        }
        if (!_clearInbox && !PendingView.HasChanges)
        {
            ReleasePendingIfEmpty();
            return FlowChanges.None;
        }
        Info.StateTransitionCount++; // Temporal: her kalıcı geçişte (closeTransaction) bir artar
        List<long>? inputs = null;
        if (_changedInputs is not null)
        {
            foreach (long id in _changedInputs)
            {
                if (PendingView.UpsertSteps.Contains(id))
                {
                    (inputs ??= []).Add(id);
                }
            }
            _changedInputs.Clear(); // yazı düşerse makine zaten atılır (sınıf açıklaması)
        }
        // Boş kümeler paylaşılan boş koleksiyondur: çoğu yazıda kümelerin çoğu boş.
        var changes = new FlowChanges(
            Pending.NewEvents.Count == 0 ? [] : [.. Pending.NewEvents],
            Pending.NewInbox.Count == 0 ? [] : [.. Pending.NewInbox],
            _clearInbox,
            Pending.UpsertSteps.Count == 0 ? [] : [.. Pending.UpsertSteps],
            Pending.DeleteSteps.Count == 0 ? [] : [.. Pending.DeleteSteps],
            Pending.UpsertAlarms.Count == 0 ? [] : [.. Pending.UpsertAlarms],
            Pending.DeleteAlarms.Count == 0 ? [] : [.. Pending.DeleteAlarms],
            Pending.UpsertLinks.Count == 0 ? [] : [.. Pending.UpsertLinks],
            Pending.DeleteLinks.Count == 0 ? [] : [.. Pending.DeleteLinks],
            Pending.Tasks.Count == 0 ? [] : [.. Pending.Tasks])
        {
            UpsertStepInputs = (IReadOnlyCollection<long>?)inputs ?? [],
            UpsertNexusOperations = Pending.UpsertNexus.Count == 0 ? [] : [.. Pending.UpsertNexus],
            DeleteNexusOperations = Pending.DeleteNexus.Count == 0 ? [] : [.. Pending.DeleteNexus],
            UpsertCallbacks = Pending.UpsertCallbacks.Count == 0 ? [] : [.. Pending.UpsertCallbacks],
        };
        _inbox.AddRange(Pending.NewInbox);
        Pending.NewEvents.Clear();
        Pending.NewInbox.Clear();
        _clearInbox = false;
        Pending.UpsertSteps.Clear();
        Pending.DeleteSteps.Clear();
        Pending.UpsertAlarms.Clear();
        Pending.DeleteAlarms.Clear();
        Pending.UpsertLinks.Clear();
        Pending.DeleteLinks.Clear();
        Pending.UpsertNexus.Clear();
        Pending.DeleteNexus.Clear();
        Pending.UpsertCallbacks.Clear();
        Pending.Tasks.Clear();
        ReleasePendingIfEmpty(); // gözlem yoksa koleksiyonlar şimdi, varsa TakeObservations'ta havuza döner
        return changes;
    }

    // ------------------------------------------------------------------ iç işler: alarmlar

    private FlowOpResult FireUserTimer(UserTimer timer, DateTimeOffset now)
    {
        if (!_alarms.TryGetValue(timer.TimerId, out var alarm) || alarm.StartedEventId != timer.StartedEventId)
        {
            return FlowOpResult.Stale; // iptal edilmiş ya da aynı ID ile yeniden kurulmuş
        }
        RemoveAlarm(timer.TimerId);

        var fired = NewEvent(EventType.TimerFired, now);
        fired.TimerFiredEventAttributes = new TimerFiredEventAttributes { TimerId = timer.TimerId, StartedEventId = timer.StartedEventId };
        AddExternal(now, fired);
        return FlowOpResult.Ok;
    }

    private FlowOpResult TimeOutTurn(TurnTimeout timeout, DateTimeOffset now)
    {
        var turn = Info.Turn;
        if ((TimeoutType)timeout.TimeoutType == TimeoutType.ScheduleToStart)
        {
            return TimeOutStickyTurn(timeout, now);
        }
        if (turn is null || turn.ScheduledEventId != timeout.ScheduledEventId || turn.StartedEventId != timeout.StartedEventId || turn.StartedEventId == 0)
        {
            return FlowOpResult.Stale;
        }
        var timedOut = NewEvent(EventType.WorkflowTaskTimedOut, now);
        timedOut.WorkflowTaskTimedOutEventAttributes = new WorkflowTaskTimedOutEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            TimeoutType = (TimeoutType)timeout.TimeoutType,
        };
        Append(timedOut);
        RescheduleAfterFailure(turn, now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Heartbeat süresi aşıldı (Temporal: AddWorkflowTaskTimedOutEvent + ClearStickyTaskQueue): turn zaman aşımına düşer,
    /// sticky kapanır ve yeni turn normal kuyruğa gider; runner NotFound alır.
    /// </summary>
    private FlowOpResult TimeOutHeartbeat(TurnInfo turn, DateTimeOffset now)
    {
        Materialize(withTasks: false);
        var timedOut = NewEvent(EventType.WorkflowTaskTimedOut, now);
        timedOut.WorkflowTaskTimedOutEventAttributes = new WorkflowTaskTimedOutEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            TimeoutType = TimeoutType.StartToClose,
        };
        Append(timedOut);
        RescheduleAfterFailure(turn, now); // sticky'yi kendisi kapatır; sticky turn denemesi sayılmaz (Temporal ile aynı)
        LastRejection = new TurnRejection(WorkflowTaskFailedCause.Unspecified, "workflow task heartbeat timeout") { HeartbeatTimedOut = true };
        return FlowOpResult.Rejected;
    }

    private FlowOpResult RetryTurn(TurnRetry retry, DateTimeOffset now)
    {
        var turn = Info.Turn;
        if (turn is null || turn.ScheduledEventId != retry.ScheduledEventId || turn.Attempt != retry.Attempt || turn.RetryAt is null)
        {
            return FlowOpResult.Stale;
        }
        turn.RetryAt = null;
        AddTurnDispatch(turn, now);
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    private FlowOpResult TimeOutStep(StepTimeout timeout, DateTimeOffset now)
    {
        var type = (TimeoutType)timeout.TimeoutType;
        // ScheduleToClose bütün denemeleri kapsar (attempt 0); diğerleri yalnızca kendi denemesine aittir.
        if (!_steps.TryGetValue(timeout.ScheduledEventId, out var step)
            || (type != TimeoutType.ScheduleToClose && step.Attempt != timeout.Attempt)
            || (type == TimeoutType.Heartbeat && !Equals(timeout.FireTime, step.HeartbeatTimeoutTime)))
        {
            return FlowOpResult.Stale;
        }
        if (RecheckStepDeadline(step, type, now) is { } recheck)
        {
            return recheck; // seçenekler değişti: süre kalktı ya da uzadı
        }
        if (ExtendStepTimeoutForHold(step, type, now) is { } extended)
        {
            return extended; // kuyrukta bekleme süresi, durdurulduğu süre kadar uzadı
        }
        bool started = step.StartedTime is not null;
        // Temporal zaman aşımlarını önce son tarihe, eşitse türe göre sıralar (timerSequence: ScheduleToStart
        // ScheduleToClose'dan önce). Başlamamış denemenin ScheduleToStart son tarihi ScheduleToClose'unkinden geç değilse
        // (eşitlenmiş ya da eşit verilmiş süreler) activity ScheduleToStart ile kapanır. Saate değil son tarihlere bakılır:
        // alarm geç işlense de sonuç aynı.
        if (type == TimeoutType.ScheduleToClose && !started && step.RetryAt is null && !step.Paused
            && Positive(step.Scheduled.ScheduleToStartTimeout) is { } toStart && Positive(step.Scheduled.ScheduleToCloseTimeout) is { } toClose
            && step.AttemptScheduledTime.ToDateTimeOffset() + toStart <= step.ScheduledTime.ToDateTimeOffset() + toClose)
        {
            type = TimeoutType.ScheduleToStart;
        }
        // Duraklatılmış step'in ScheduleToStart'ı işlemez: duraklatma kalkınca yeniden kurulur. Workflow duraklatması
        // onu durdurmaz (Temporal: activity zaman aşımı görevinde workflow duraklatması denetlenmez).
        if ((type == TimeoutType.ScheduleToStart && (started || step.RetryAt is not null || step.Paused))
            || (type is TimeoutType.StartToClose or TimeoutType.Heartbeat && !started)
            || (type == TimeoutType.Heartbeat && Positive(step.Scheduled.HeartbeatTimeout) is null))
        {
            return FlowOpResult.Stale;
        }
        if (type == TimeoutType.Heartbeat && Positive(step.Scheduled.HeartbeatTimeout) is { } heartbeat)
        {
            // Alarm başlangıçta kurulur; heartbeat geldikçe yeniden kurulmaz (her heartbeat'te kuyruğa yazılmasın).
            // Ateşlendiğinde son heartbeat'e bakılır: süre dolmadıysa alarm o ana ertelenir.
            var last = (step.LastHeartbeatTime ?? step.StartedTime)!.ToDateTimeOffset();
            if (last + heartbeat > now)
            {
                AddHeartbeatTimeout(step, last + heartbeat);
                Pending.UpsertSteps.Add(step.ScheduledEventId);
                return FlowOpResult.Ok;
            }
        }

        var failure = TimeoutFailure(type, step);
        if (type is TimeoutType.StartToClose or TimeoutType.Heartbeat && RetryWhileHeld(step, failure, step.Identity, now, ActivityResult.TimedOut, type))
        {
            return FlowOpResult.Ok;
        }
        // Yalnızca çalışma sırasındaki zaman aşımları yeniden denenir (Temporal: StartToClose, Heartbeat).
        var backoff = TimeSpan.Zero;
        int attempt0 = step.Attempt;
        int nextAttempt = 0;
        var retryState = RetryState.Timeout;
        if (type is TimeoutType.StartToClose or TimeoutType.Heartbeat)
        {
            // Bekleyen sıfırlama da burada uygulanır.
            retryState = RetryStateAfterAttempt(step, failure, now, out backoff, out nextAttempt);
        }
        if (retryState == RetryState.InProgress)
        {
            RetryStepLater(step, failure, step.Identity, nextAttempt, backoff, now, ActivityResult.TimedOut, type);
            return FlowOpResult.Ok;
        }
        step.Attempt = attempt0; // sonuç olayı gerçek denemeyi taşır
        if (retryState == RetryState.Timeout && type is TimeoutType.StartToClose or TimeoutType.Heartbeat)
        {
            // Sonraki deneme ScheduleToClose'u aşacaktı: Temporal sonucu ScheduleToClose zaman aşımı olarak yazar
            // (ScheduleToStart zaten yeniden denenmez, kendi türüyle yazılır).
            failure = TimeoutFailure(TimeoutType.ScheduleToClose, step);
        }
        // Önceki denemenin hatası yalnızca son olaya neden olarak eklenir (zincir bir katmandan derin olmaz).
        failure.Cause = step.LastFailure;

        var timedOut = NewEvent(EventType.ActivityTaskTimedOut, now);
        timedOut.ActivityTaskTimedOutEventAttributes = new ActivityTaskTimedOutEventAttributes
        {
            Failure = failure,
            ScheduledEventId = step.ScheduledEventId,
            RetryState = retryState,
        };
        if (step.RetryAt is not null)
        {
            // Geri çekilmedeyken ScheduleToClose doldu: deneme başlamamış sayılır.
            step.RetryAt = null;
            _backoffSteps--;
            _unstartedSteps++;
        }
        FinishStep(step, timedOut, now, type); // olayın hatası ScheduleToClose'a çevrilmiş olabilir; etiket ateşlenen zamanlayıcı
        return FlowOpResult.Ok;
    }

    private static Failure TimeoutFailure(TimeoutType type, StepInfo step) => new()
    {
        Message = $"activity {TimeoutName(type)} timeout",
        TimeoutFailureInfo = new TimeoutFailureInfo { TimeoutType = type, LastHeartbeatDetails = step.HeartbeatDetails },
    };

    private static string TimeoutName(TimeoutType type) => type switch
    {
        TimeoutType.StartToClose => "StartToClose",
        TimeoutType.ScheduleToStart => "ScheduleToStart",
        TimeoutType.ScheduleToClose => "ScheduleToClose",
        TimeoutType.Heartbeat => "Heartbeat",
        _ => type.ToString(),
    };

    /// <summary>Geri çekilme bitti: step'in yeni denemesi lane'e dağıtılır.</summary>
    private FlowOpResult RetryStep(StepRetry retry, DateTimeOffset now)
    {
        if (!_steps.TryGetValue(retry.ScheduledEventId, out var step) || step.Attempt != retry.Attempt || step.RetryAt is null
            || (retry.FireTime is not null && !Equals(retry.FireTime, step.RetryAt)))
        {
            return FlowOpResult.Stale;
        }
        // Temporal: yeniden deneme zamanlayıcısında kural değerlendirilir (BackoffInterval için RetryAt gerekli: önce).
        bool ruled = PauseByActivityRule(step, "Scheduled", now);
        LeaveBackoff(step);
        Pending.UpsertSteps.Add(step.ScheduledEventId);
        if (!ruled && !step.Paused)
        {
            DispatchStep(step, now); // duraklatılmışsa deneme bekler; duraklatma kalkınca dağıtılır
        }
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Başarısız denemeden sonra yeniden denenir mi (Temporal: retry policy). <see cref="RetryState.InProgress"/> ise
    /// <paramref name="backoff"/> sonraki denemeye kadar beklenecek süredir.
    /// </summary>
    private RetryState RetryStateFor(StepInfo step, Failure failure, DateTimeOffset now, out TimeSpan backoff)
    {
        backoff = TimeSpan.Zero;
        if (step.CancelRequestedEventId != 0)
        {
            return RetryState.CancelRequested; // iptal istenmiş step yeniden denenmez
        }
        if (step.Scheduled.RetryPolicy is not { } policy)
        {
            return RetryState.RetryPolicyNotSet;
        }
        if (!IsRetryable(failure) || policy.NonRetryableErrorTypes.Contains(FailureTypeOf(failure)))
        {
            return RetryState.NonRetryableFailure;
        }
        // Temporal (RetryActivity): activity kuralı deneme artmadan, durum Started iken ve deneme hakkı/süre denetiminden
        // önce değerlendirilir; uyarsa activity başarısız olmaz, duraklatılır ve sonraki deneme duraklatma kalkınca başlar.
        if (PauseByActivityRule(step, "Started", now))
        {
            return RetryState.InProgress; // backoff 0: alarm hemen ateşlenir, duraklatılmış step dağıtılmaz
        }
        if (policy.MaximumAttempts > 0 && step.Attempt - step.HeldAttempts >= policy.MaximumAttempts)
        {
            return RetryState.MaximumAttemptsReached; // durdurulmuşken biten denemeler sayılmaz
        }
        backoff = failure.ApplicationFailureInfo?.NextRetryDelay is { } explicitDelay && !IsOutOfRange(explicitDelay)
                  && Positive(explicitDelay) is { } d
            ? d
            : RetryBackoff(policy, step.Attempt);
        // Runner'ın verdiği gecikme ne olursa olsun zaman taşmasın.
        if (backoff > DateTimeOffset.MaxValue - now)
        {
            return RetryState.Timeout;
        }
        // Sonraki deneme ScheduleToClose'dan sonra başlayacaksa yeniden denemenin anlamı yok (Temporal: After).
        if (Positive(step.Scheduled.ScheduleToCloseTimeout) is { } scheduleToClose
            && now + backoff > step.ScheduledTime.ToDateTimeOffset() + scheduleToClose)
        {
            return RetryState.Timeout;
        }
        return RetryState.InProgress;
    }

    /// <summary>
    /// Temporal: non-retryable işaretli hatalar, runner'ın bildirdiği iptal/sonlandırma ve çalışma dışı zaman aşımları
    /// yeniden denenmez.
    /// </summary>
    private static bool IsRetryable(Failure failure) => failure switch
    {
        { ApplicationFailureInfo.NonRetryable: true } or { ServerFailureInfo.NonRetryable: true } => false,
        { CanceledFailureInfo: not null } or { TerminatedFailureInfo: not null } => false,
        { TimeoutFailureInfo: { } t } => t.TimeoutType is TimeoutType.StartToClose or TimeoutType.Heartbeat,
        _ => true,
    };

    /// <summary>Temporal: initial × coefficient^(attempt-1), en çok maximum interval.</summary>
    private static TimeSpan RetryBackoff(RetryPolicy policy, int attempt)
    {
        var initial = policy.InitialInterval.ToTimeSpan();
        var maximum = policy.MaximumInterval.ToTimeSpan();
        double seconds = initial.TotalSeconds * Math.Pow(policy.BackoffCoefficient, Math.Max(0, attempt - 1));
        return double.IsFinite(seconds) && seconds < maximum.TotalSeconds ? TimeSpan.FromSeconds(seconds) : maximum;
    }

    /// <summary>Retry politikasının non-retryable listesinin eşleştirdiği tip (Temporal ile aynı adlar).</summary>
    private static string FailureTypeOf(Failure failure) => failure switch
    {
        { ApplicationFailureInfo: { } app } => app.Type,
        { TimeoutFailureInfo: { } timeout } => "TemporalTimeout:" + TimeoutName(timeout.TimeoutType),
        _ => "",
    };

    /// <summary>Denemeyi kapatır ve sonrakini geri çekilmeden sonra dağıtılmak üzere kurar; journal'a yazılmaz.</summary>
    /// <summary>Activity sonucu gözlemi (Temporal: RecordActivityCompletionMetrics); zaman aşımında deneme süresi yok.</summary>
    private void ObserveStep(FlowObservationKind kind, StepInfo step, ActivityResult result, TimeoutType timeout, DateTimeOffset now) =>
        Pending.Observations.Add(new FlowObservation(kind, ActivityType: step.Scheduled?.ActivityType?.Name is { Length: > 0 } type ? type : null,
            TaskQueue: step.Scheduled?.TaskQueue?.Name, Result: result, TimeoutType: timeout,
            AttemptDuration: result != ActivityResult.TimedOut && step.StartedTime is { } started ? now - started.ToDateTimeOffset() : null,
            Total: kind == FlowObservationKind.ActivityClosed && step.ScheduledTime is { } scheduled ? now - scheduled.ToDateTimeOffset() : null));

    /// <param name="result">Denemenin sonucu çağıran yoldan (worker hatası Failed, zaman aşımı TimedOut): hatanın biçiminden değil.</param>
    /// <param name="timer">Zaman aşımında ateşlenen zamanlayıcı (Temporal: timeout_type etiketi).</param>
    private void RetryStepLater(StepInfo step, Failure failure, string identity, int nextAttempt, TimeSpan backoff, DateTimeOffset now,
        ActivityResult result, TimeoutType timer = TimeoutType.Unspecified)
    {
        ObserveStep(FlowObservationKind.ActivityAttemptFailed, step, result, timer, now);
        // Activity kuralı RetryStateFor'da değerlendirildi; duraklatılan step'in geri çekilme alarmı ateşlenince dağıtılmaz.
        step.LastAttemptCompleteTime = Timestamp.FromDateTimeOffset(now);
        // Sonraki denemeye taşınan hata kırpılır: nedeni ve heartbeat ayrıntısı (ayrıca tutulur) her denemede
        // iç içe büyümesin.
        var last = failure.Clone();
        last.Cause = null;
        if (last.TimeoutFailureInfo is { } timeoutInfo)
        {
            timeoutInfo.LastHeartbeatDetails = null;
        }
        step.LastFailure = last;
        step.LastWorkerIdentity = identity;
        step.Attempt = nextAttempt;
        step.StartedTime = null;
        step.RequestId = "";
        step.Identity = "";
        step.LastHeartbeatTime = null;
        step.HeartbeatTimeoutTime = null;
        _backoffSteps++;
        Pending.UpsertSteps.Add(step.ScheduledEventId);
        AddStepRetryAlarm(step, now + backoff);
        UpdateWaitReasons(now);
    }

    private FlowOpResult StartFirstTurn(DateTimeOffset now)
    {
        if (Info.FirstTurnTime is null || !IsRunning)
        {
            return FlowOpResult.Stale;
        }
        Info.FirstTurnTime = null;
        ScheduleTurn(now, attempt: 1);
        UpdateWaitReasons(now);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Run zaman aşımı: retry politikası ya da cron ardılı doğurabilir. Zincirin bitişi (execution timeout) geldiyse
    /// ardıl yoktur. Başlamış turn ve gelen kutusu sonlandırmadaki gibi önce yazılır (Temporal: TimeoutWorkflow): reset beklenen
    /// sonuçları geçmişte bulur.
    /// </summary>
    private FlowOpResult TimeOutRun(DateTimeOffset now)
    {
        bool chainEnded = Info.ExecutionExpirationTime?.ToDateTimeOffset() is { } end && now >= end;
        var (retryState, next) = chainEnded
            ? (RetryState.Timeout, null)
            : SuccessorAfterFailure(TimeoutFailure(TimeoutType.StartToClose), now);
        EndTurnForClose(StartedTurnToForceClose(ServerIdentity, failure: null), now);
        var timedOut = NewEvent(EventType.WorkflowExecutionTimedOut, now);
        timedOut.WorkflowExecutionTimedOutEventAttributes = new WorkflowExecutionTimedOutEventAttributes
        {
            RetryState = retryState,
            NewExecutionRunId = next?.RunId.ToString() ?? "",
        };
        Append(timedOut);
        Close(WorkflowExecutionStatus.TimedOut, now);
        _successor = next;
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Ardılın ilk turn gecikmesi (Temporal: ContinueAsNewMinBackoff): run'ın ömrü (yürütme zamanından, yoksa başlangıçtan)
    /// ile istenen gecikme toplamı <see cref="FlowMachineLimits.MinRunInterval"/>'dan kısaysa gecikme aradaki farka çıkar.
    /// </summary>
    private TimeSpan? MinRunBackoff(TimeSpan? backoff, DateTimeOffset now)
    {
        var lifetime = now - Info.StartTime.ToDateTimeOffset();
        if (Info.ExecutionTime is { } execution && now - execution.ToDateTimeOffset() is var fromExecution && fromExecution >= TimeSpan.Zero)
        {
            lifetime = fromExecution;
        }
        if (lifetime < TimeSpan.Zero)
        {
            lifetime = TimeSpan.Zero;
        }
        return lifetime + (backoff ?? TimeSpan.Zero) < _limits.MinRunInterval ? _limits.MinRunInterval - lifetime : backoff;
    }

    private static Failure TimeoutFailure(TimeoutType type) => new()
    {
        Message = "workflow timeout",
        TimeoutFailureInfo = new TimeoutFailureInfo { TimeoutType = type },
    };

    /// <summary>
    /// Başarısız ya da zaman aşımına uğramış run: retry politikası izin veriyorsa yeni deneme (Temporal: önce retry),
    /// yoksa cron'un sonraki run'ı. Dönen durum kapanış olayının RetryState'idir.
    /// </summary>
    private (RetryState State, FlowSuccessor? Next) SuccessorAfterFailure(Failure failure, DateTimeOffset now)
    {
        var state = WorkflowRetryState(failure, now, out var backoff);
        if (state == RetryState.InProgress)
        {
            return (state, Successor(ContinueAsNewInitiator.Retry, Info.Attempt + 1, backoff, failure, lastCompletionResult: null, copyLastCompletion: true, now));
        }
        return (state, CronSuccessor(now, failure, lastCompletionResult: null, copyLastCompletion: true));
    }

    /// <summary>Temporal'ın workflow retry kararı (activity'ninkiyle aynı kurallar; deneme sayısı run zincirinden).</summary>
    private RetryState WorkflowRetryState(Failure failure, DateTimeOffset now, out TimeSpan backoff)
    {
        backoff = TimeSpan.Zero;
        if (Info.RetryPolicy is not { } policy)
        {
            return RetryState.RetryPolicyNotSet;
        }
        if (!IsRetryable(failure) || policy.NonRetryableErrorTypes.Contains(FailureTypeOf(failure)))
        {
            return RetryState.NonRetryableFailure;
        }
        int attempt = Math.Max(1, Info.Attempt);
        if (policy.MaximumAttempts > 0 && attempt >= policy.MaximumAttempts)
        {
            return RetryState.MaximumAttemptsReached;
        }
        backoff = failure.ApplicationFailureInfo?.NextRetryDelay is { } explicitDelay && !IsOutOfRange(explicitDelay)
                  && Positive(explicitDelay) is { } d
            ? d
            : RetryBackoff(policy, attempt);
        if (backoff > DateTimeOffset.MaxValue - now
            || (Info.ExecutionExpirationTime?.ToDateTimeOffset() is { } end && now + backoff > end))
        {
            return RetryState.Timeout;
        }
        return RetryState.InProgress;
    }

    /// <summary>Cron varsa sonraki zamanlamada başlayacak run (zincirin bitişini aşıyorsa yok).</summary>
    private FlowSuccessor? CronSuccessor(DateTimeOffset now, Failure? continuedFailure, Payloads? lastCompletionResult, bool copyLastCompletion = false)
    {
        if (string.IsNullOrEmpty(Info.CronSchedule) || WorkflowCron.Parse(Info.CronSchedule, out _)?.Next(now) is not { } next)
        {
            return null;
        }
        if (Info.ExecutionExpirationTime?.ToDateTimeOffset() is { } end && next > end)
        {
            return null;
        }
        return Successor(ContinueAsNewInitiator.CronSchedule, attempt: 1, next - now, continuedFailure, lastCompletionResult, copyLastCompletion, now);
    }

    /// <summary>
    /// Aynı zincirde yeni run (retry ya da cron): tip, task queue, süreler, retry politikası, cron ve memo aynen
    /// sürer; girdi, header ve search attribute'lar motor tarafından önceki run'ın başlangıç olayından kopyalanır.
    /// </summary>
    private FlowSuccessor Successor(ContinueAsNewInitiator initiator, int attempt, TimeSpan backoff, Failure? failure, Payloads? lastCompletionResult,
        bool copyLastCompletion, DateTimeOffset now)
    {
        var realm = new RealmId(Guid.ParseExact(Info.RealmId, "N"));
        var request = new FlowStartRequest(realm, Info.FlowId, Guid.CreateVersion7().ToString(), Info.WorkflowType, Info.TaskQueue,
            Input: null, Info.RunTimeout?.ToTimeSpan(), Info.TurnTimeout.ToTimeSpan(), Identity: "")
        {
            ExecutionTimeout = Info.ExecutionTimeout?.ToTimeSpan(),
            FirstTurnDelay = MinRunBackoff(backoff > TimeSpan.Zero ? backoff : null, now),
            Memo = Info.Memo,
            // Search attribute'lar motor tarafından başlangıç olayından kopyalanır (Temporal: retry/cron başlangıçtakileri taşır).
            RetryPolicy = Info.RetryPolicy,
            CronSchedule = Info.CronSchedule,
            RealmName = Info.RealmName,
            Parent = ParentOf(Info),
            Watcher = Info.CloseWatcher,
            Callbacks = CallbacksToCarry(),
            NexusContext = Info.NexusSerializationContext,
            Priority = Info.Priority,
            Continuation = new FlowContinuation(Guid.Parse(Info.RunId, CultureInfo.InvariantCulture), Guid.Parse(FirstRunId, CultureInfo.InvariantCulture),
                Info.ExecutionExpirationTime?.ToDateTimeOffset(), initiator, attempt, failure, lastCompletionResult, ChainStart),
        };
        return new FlowSuccessor(request, Guid.CreateVersion7(), CopyStartPayloads: true, copyLastCompletion);
    }

    /// <summary>Zincirin ilk run'ı.</summary>
    public string FirstRunId => Info.FirstRunId;

    /// <summary>Kayıttaki ebeveyn (yoksa null).</summary>
    public static FlowParent? ParentOf(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return string.IsNullOrEmpty(info.ParentFlowId)
            ? null
            : new FlowParent(info.ParentRealmId, info.ParentRealmName, info.ParentFlowId, info.ParentRunId, info.ParentInitiatedEventId,
                RootOfParent(info) ? null : info.RootFlowId, RootOfParent(info) ? null : info.RootRunId,
                string.IsNullOrEmpty(info.ParentOriginalRunId) ? null : info.ParentOriginalRunId);
    }

    /// <summary>Ebeveyn kendi kökü mü (kök bilgisi yok ya da kök ebeveynin kendisi): FlowParent'ta kök boş bırakılır.</summary>
    private static bool RootOfParent(FlowInfo info) => string.IsNullOrEmpty(info.RootFlowId)
        || (info.RootFlowId == info.ParentFlowId && info.RootRunId == info.ParentRunId);

    // ------------------------------------------------------------------ iç işler: dış signal ve dış iptal

#pragma warning disable CS0612 // control alanı Temporal'da kullanımdan kalktı; SDK'lar gönderebilir, olaylara olduğu gibi taşınır
    private void SignalExternal(SignalExternalWorkflowExecutionCommandAttributes a, long completedEventId, DateTimeOffset now)
    {
        var (ns, nsId) = TargetRealm(a.Namespace);
        var initiated = NewEvent(EventType.SignalExternalWorkflowExecutionInitiated, now);
        initiated.SignalExternalWorkflowExecutionInitiatedEventAttributes = new SignalExternalWorkflowExecutionInitiatedEventAttributes
        {
            WorkflowTaskCompletedEventId = completedEventId,
            Namespace = ns,
            NamespaceId = nsId,
            WorkflowExecution = a.Execution,
            SignalName = a.SignalName,
            Input = a.Input,
            Control = a.Control,
            ChildWorkflowOnly = a.ChildWorkflowOnly,
            Header = a.Header,
        };
        Append(initiated);
        AddLink(LinkKind.Signal, initiated.EventId, ns, nsId, a.Execution.Clone(), a.Control, now);
    }

    private void CancelExternal(RequestCancelExternalWorkflowExecutionCommandAttributes a, long completedEventId, DateTimeOffset now)
    {
        var (ns, nsId) = TargetRealm(a.Namespace);
        var execution = new WorkflowExecution { WorkflowId = a.WorkflowId, RunId = a.RunId };
        var initiated = NewEvent(EventType.RequestCancelExternalWorkflowExecutionInitiated, now);
        initiated.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes = new RequestCancelExternalWorkflowExecutionInitiatedEventAttributes
        {
            WorkflowTaskCompletedEventId = completedEventId,
            Namespace = ns,
            NamespaceId = nsId,
            WorkflowExecution = execution,
            Control = a.Control,
            ChildWorkflowOnly = a.ChildWorkflowOnly,
            Reason = a.Reason,
        };
        Append(initiated);
        AddLink(LinkKind.Cancel, initiated.EventId, ns, nsId, execution.Clone(), a.Control, now);
    }

    /// <summary>
    /// Relay'in sonucu (Temporal: SignalExternalExecutionCompleted/Failed, RequestCancelExternal...): sonuç olayı dış
    /// olay gibi yazılır (turn çalışıyorsa gelen kutusuna) ve turn açar. Bekleyen kayıt yoksa (sonuç zaten yazıldı)
    /// <see cref="FlowOpResult.Stale"/>.
    /// </summary>
    public FlowOpResult RecordLinkOutcome(long initiatedEventId, DeliverOutcome outcome, DateTimeOffset now, string? startedRunId = null)
    {
        if (outcome == DeliverOutcome.Unspecified)
        {
            return FlowOpResult.Invalid;
        }
        if (_links.TryGetValue(initiatedEventId, out var closing) && closing.Kind == LinkKind.Close)
        {
            RemoveLink(initiatedEventId); // kapanış işleri bitti (run kapalıdır)
            ResumeDeletion(now);
            return FlowOpResult.Ok;
        }
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!_links.TryGetValue(initiatedEventId, out var link))
        {
            return FlowOpResult.Stale;
        }
        if (link.Kind == LinkKind.Child)
        {
            return RecordChildStartOutcome(link, outcome, startedRunId, now);
        }
        if (link.Kind is not (LinkKind.Signal or LinkKind.Cancel))
        {
            return FlowOpResult.Stale;
        }
        RemoveLink(initiatedEventId);
        if (IsSchedule)
        {
            return FlowOpResult.Ok; // schedule geçmişe olay yazmaz (CancelOther/TerminateOther sonucu yalnızca bağlantıyı kapatır)
        }

        HistoryEvent e;
        if (link.Kind == LinkKind.Signal && outcome == DeliverOutcome.Delivered)
        {
            e = NewEvent(EventType.ExternalWorkflowExecutionSignaled, now);
            e.ExternalWorkflowExecutionSignaledEventAttributes = new ExternalWorkflowExecutionSignaledEventAttributes
            {
                InitiatedEventId = initiatedEventId,
                Namespace = link.Namespace,
                NamespaceId = link.NamespaceId,
                WorkflowExecution = link.Execution,
                Control = link.Control,
            };
        }
        else if (link.Kind == LinkKind.Signal)
        {
            e = NewEvent(EventType.SignalExternalWorkflowExecutionFailed, now);
            e.SignalExternalWorkflowExecutionFailedEventAttributes = new SignalExternalWorkflowExecutionFailedEventAttributes
            {
                Cause = outcome == DeliverOutcome.SignalLimitExceeded
                    ? SignalExternalWorkflowExecutionFailedCause.SignalCountLimitExceeded
                    : SignalExternalWorkflowExecutionFailedCause.ExternalWorkflowExecutionNotFound,
                // Temporal: workflow_task_completed_event_id boş (EmptyEventID) yazılır.
                Namespace = link.Namespace,
                NamespaceId = link.NamespaceId,
                WorkflowExecution = link.Execution,
                InitiatedEventId = initiatedEventId,
                Control = link.Control,
            };
        }
        else if (outcome == DeliverOutcome.Delivered)
        {
            e = NewEvent(EventType.ExternalWorkflowExecutionCancelRequested, now);
            e.ExternalWorkflowExecutionCancelRequestedEventAttributes = new ExternalWorkflowExecutionCancelRequestedEventAttributes
            {
                InitiatedEventId = initiatedEventId,
                Namespace = link.Namespace,
                NamespaceId = link.NamespaceId,
                WorkflowExecution = link.Execution,
            };
        }
        else
        {
            e = NewEvent(EventType.RequestCancelExternalWorkflowExecutionFailed, now);
            e.RequestCancelExternalWorkflowExecutionFailedEventAttributes = new RequestCancelExternalWorkflowExecutionFailedEventAttributes
            {
                Cause = CancelExternalWorkflowExecutionFailedCause.ExternalWorkflowExecutionNotFound,
                Namespace = link.Namespace,
                NamespaceId = link.NamespaceId,
                WorkflowExecution = link.Execution,
                InitiatedEventId = initiatedEventId, // Temporal: control yazılmaz
            };
        }
        AddExternal(now, e);
        return FlowOpResult.Ok;
    }
#pragma warning restore CS0612

    /// <summary>İstenen silme kapanış işlerini bekliyordu: sonuncusu bittiyse ertelemenin dolmasını beklemeden silinir.</summary>
    private void ResumeDeletion(DateTimeOffset now)
    {
        if (Info.DeletionRequested && !HasPendingCallbacks && !_links.Values.Any(l => l.Kind == LinkKind.Close))
        {
            AddAlarmTask(now, NewAlarmRecord(r => r.Retention = new RetentionExpiry { Requested = true }));
        }
    }

    /// <summary>Hedef realm'in adı ve kimliği: komutta namespace yoksa bu çalıştırmanınki (Temporal ile aynı).</summary>
    private (string Name, string Id) TargetRealm(string ns) =>
        string.IsNullOrEmpty(ns) || ns == Info.RealmName ? (Info.RealmName, Info.RealmId)
        : (ns, (_turnTargets is not null && _turnTargets.TryGetValue(ns, out var id) ? id : RealmNames.IdOf(ns)).ToString());

    private IReadOnlyDictionary<string, RealmId>? _turnTargets;

    /// <summary>
    /// Bekleyen kaydı ve relay task'ını ekler. İstek kimliği çalıştırma + başlatan olaydan türetilir: aynı iş her
    /// yeniden denemede aynı kimlikle teslim edilir (Temporal bunu UUID olarak saklar).
    /// </summary>
    private void AddLink(LinkKind kind, long initiatedEventId, string ns, string nsId, WorkflowExecution execution, string control,
        DateTimeOffset now)
    {
        _links[initiatedEventId] = NewLink(kind, initiatedEventId, ns, nsId, execution, control, _batchFirstEventId);
        Pending.UpsertLinks.Add(initiatedEventId);
        Pending.DeleteLinks.Remove(initiatedEventId);
        AddRelayTask(initiatedEventId, now);
    }

    /// <summary>
    /// Dış işin kaydı (canlı yol ve reset'in yeniden kurması ortak kullanır). Tekrar engelleme kimliği run'a bağlıdır:
    /// reset'in yeni run'ı yeniden teslim eder (Temporal da yeni kimlik üretir).
    /// </summary>
    private LinkInfo NewLink(LinkKind kind, long initiatedEventId, string ns, string nsId, WorkflowExecution execution, string control,
        long initiatedBatchId) => new()
    {
        InitiatedEventId = initiatedEventId,
        Kind = kind,
        RequestId = string.Create(CultureInfo.InvariantCulture, $"{Info.RunId}:{initiatedEventId}"),
        Namespace = ns,
        NamespaceId = nsId,
        Execution = execution,
        Control = control,
        InitiatedEventBatchId = initiatedBatchId,
    };

    private void RemoveLink(long id)
    {
        _links.Remove(id);
        Pending.UpsertLinks.Remove(id);
        Pending.DeleteLinks.Add(id);
    }

    // ------------------------------------------------------------------ iç işler: child workflow

#pragma warning disable CS0612 // namespace ve control alanları Temporal'da kullanımdan kalktı; SDK'lar gönderebilir
    /// <summary>Temporal: CommandAttrValidator.ValidateStartChildExecutionAttributes ve boyut denetimleri.</summary>
    private TurnRejection? ValidateStartChild(StartChildWorkflowExecutionCommandAttributes? a, HashSet<string> childrenInBatch)
    {
        const WorkflowTaskFailedCause bad = WorkflowTaskFailedCause.BadStartChildExecutionAttributes;
        if (a is null)
        {
            return new(bad, "StartChildWorkflowExecutionCommandAttributes is not set on StartChildWorkflowExecutionCommand.");
        }
        if (IsSystemFlowId(a.WorkflowId))
        {
            return new(bad, "WorkflowId on StartChildWorkflowExecutionCommand is reserved.");
        }
        string ns = a.Namespace;
        if (!_limits.AllowCrossRealmCommands && ns.Length > 0 && TargetRealm(ns).Id != Info.RealmId)
        {
            return new(bad, "cross namespace commands are not allowed");
        }
        if (string.IsNullOrEmpty(a.WorkflowId))
        {
            return new(bad, "Required field WorkflowId is not set on StartChildWorkflowExecutionCommand.");
        }
        if (string.IsNullOrEmpty(a.WorkflowType?.Name))
        {
            return new(bad, "Required field WorkflowType is not set on StartChildWorkflowExecutionCommand.");
        }
        if (Utf8Bytes(ns) > _limits.MaxIdBytes || Utf8Bytes(a.WorkflowId) > _limits.MaxIdBytes || Utf8Bytes(a.WorkflowType.Name) > _limits.MaxIdBytes)
        {
            return new(bad, "Namespace, WorkflowId or WorkflowType on StartChildWorkflowExecutionCommand exceeds length limit.");
        }
        if (IsOutOfRange(a.WorkflowExecutionTimeout) || IsOutOfRange(a.WorkflowRunTimeout) || IsOutOfRange(a.WorkflowTaskTimeout))
        {
            return new(bad, "StartChildWorkflowExecutionCommand timeouts must be between zero and the maximum duration.");
        }
        if (a.TaskQueue is { Name: { Length: > 0 } queue } && (queue.StartsWith(ReservedTaskQueuePrefix, StringComparison.Ordinal) || Utf8Bytes(queue) > _limits.MaxIdBytes))
        {
            return new(bad, "Invalid TaskQueue on StartChildWorkflowExecutionCommand.");
        }
        if (InvalidRetryPolicy(a.RetryPolicy) is { } badRetry)
        {
            return new(bad, $"invalid WorkflowRetryPolicy on StartChildWorkflowExecutionCommand: {badRetry}");
        }
        if (!string.IsNullOrEmpty(a.CronSchedule) && CronValidation.Validate(a.CronSchedule, DateTimeOffset.UtcNow) is { } cronError)
        {
            return new(bad, $"invalid CronSchedule on StartChildWorkflowExecutionCommand: {cronError}");
        }
        if (InvalidSearchAttributes(a.SearchAttributes, sameRealm: ns.Length == 0 || TargetRealm(ns).Id == Info.RealmId) is { } badChildAttributes)
        {
            // Temporal: boyut aşımı workflow'u sonlandırır (BadStartChildExecutionAttributes).
            return badChildAttributes.SizeLimit
                ? new(bad, badChildAttributes.Message, Terminates: true)
                : new(WorkflowTaskFailedCause.BadSearchAttributes, badChildAttributes.Message);
        }
        if (Priorities.Validate(a.Priority) is { } badPriority)
        {
            return new(bad, badPriority); // Temporal: priorities.Validate, aynı neden
        }
        if (TooLarge(a.Input) || TooLarge(a.Header) || TooLarge(a.Memo))
        {
            return new(bad, "StartChildWorkflowExecutionCommandAttributes.Input exceeds size limit.", Terminates: true);
        }
        childrenInBatch.Add(a.WorkflowId);
        return null;
    }

    private static int Utf8Bytes(string text) => System.Text.Encoding.UTF8.GetByteCount(text);

    /// <summary>
    /// Child başlatma isteği (Temporal: StartChildWorkflowExecutionInitiated). Task queue verilmezse ebeveyninki; run süresi
    /// yoksa ya da zincir süresinden uzunsa zincir süresine, turn süresi run süresine eşitlenir; kapanış politikası
    /// verilmezse Terminate.
    /// </summary>
    private void StartChild(StartChildWorkflowExecutionCommandAttributes a, long completedEventId, DateTimeOffset now)
    {
        var (ns, nsId) = TargetRealm(a.Namespace);
        var execution = Positive(a.WorkflowExecutionTimeout);
        var run = Positive(a.WorkflowRunTimeout);
        if (execution is { } chain && (run is null || run > chain))
        {
            run = chain;
        }
        var turn = Positive(a.WorkflowTaskTimeout) ?? DefaultTurnTimeout;
        if (run is { } r && turn > r)
        {
            turn = r;
        }
        var policy = a.ParentClosePolicy == ParentClosePolicy.Unspecified ? ParentClosePolicy.Terminate : a.ParentClosePolicy;
        var initiated = NewEvent(EventType.StartChildWorkflowExecutionInitiated, now);
        initiated.StartChildWorkflowExecutionInitiatedEventAttributes = new StartChildWorkflowExecutionInitiatedEventAttributes
        {
            Namespace = ns,
            NamespaceId = nsId,
            WorkflowId = a.WorkflowId,
            WorkflowType = a.WorkflowType,
            TaskQueue = new TaskQueue { Name = string.IsNullOrEmpty(a.TaskQueue?.Name) ? Info.TaskQueue : a.TaskQueue.Name, Kind = TaskQueueKind.Normal },
            Input = a.Input,
            WorkflowExecutionTimeout = ToDuration(execution),
            WorkflowRunTimeout = ToDuration(run),
            WorkflowTaskTimeout = Duration.FromTimeSpan(turn),
            ParentClosePolicy = policy,
            Control = a.Control,
            WorkflowTaskCompletedEventId = completedEventId,
            // Temporal: verilmeyen yeniden kullanım politikası AllowDuplicate yazılır.
            WorkflowIdReusePolicy = a.WorkflowIdReusePolicy == WorkflowIdReusePolicy.Unspecified ? WorkflowIdReusePolicy.AllowDuplicate : a.WorkflowIdReusePolicy,
            RetryPolicy = a.RetryPolicy,
            CronSchedule = a.CronSchedule,
            Header = a.Header,
            Memo = a.Memo,
            SearchAttributes = a.SearchAttributes,
            Priority = a.Priority,
        };
        Append(initiated);
        AddLink(LinkKind.Child, initiated.EventId, ns, nsId, new WorkflowExecution { WorkflowId = a.WorkflowId }, a.Control, now);
        var link = _links[initiated.EventId];
        link.WorkflowType = a.WorkflowType.Name;
        link.ParentClosePolicy = (int)policy;
    }

    /// <summary>
    /// Child başlatmanın sonucu: başladıysa ChildWorkflowExecutionStarted (child kapanana kadar kayıt kalır), başlatılamadıysa
    /// StartChildWorkflowExecutionFailed (Temporal: WorkflowAlreadyExists).
    /// </summary>
    private FlowOpResult RecordChildStartOutcome(LinkInfo link, DeliverOutcome outcome, string? runId, DateTimeOffset now, Header? header = null)
    {
        long id = link.InitiatedEventId;
        if (link.StartedRunId.Length > 0)
        {
            return FlowOpResult.Stale; // başlama zaten yazıldı: her sonuç bir tekrardır
        }
        if (outcome == DeliverOutcome.Delivered)
        {
            if (string.IsNullOrEmpty(runId))
            {
                return FlowOpResult.Invalid;
            }
            link.StartedRunId = runId;
            link.Execution.RunId = runId;
            Pending.UpsertLinks.Add(id);
            AddExternal(now, ChildStartedEvent(link, header, now));
            return FlowOpResult.Ok;
        }
        RemoveLink(id);
        var failed = NewEvent(EventType.StartChildWorkflowExecutionFailed, now);
        failed.StartChildWorkflowExecutionFailedEventAttributes = new StartChildWorkflowExecutionFailedEventAttributes
        {
            Namespace = link.Namespace,
            NamespaceId = link.NamespaceId,
            WorkflowId = link.Execution.WorkflowId,
            WorkflowType = new WorkflowType { Name = link.WorkflowType },
            Cause = outcome == DeliverOutcome.AlreadyStarted
                ? StartChildWorkflowExecutionFailedCause.WorkflowAlreadyExists
                : StartChildWorkflowExecutionFailedCause.NamespaceNotFound,
            Control = link.Control,
            InitiatedEventId = id, // Temporal: workflow_task_completed_event_id boş yazılır
        };
        AddExternal(now, failed);
        return FlowOpResult.Ok;
    }

    private HistoryEvent ChildStartedEvent(LinkInfo link, Header? header, DateTimeOffset now)
    {
        var started = NewEvent(EventType.ChildWorkflowExecutionStarted, now);
        started.ChildWorkflowExecutionStartedEventAttributes = new ChildWorkflowExecutionStartedEventAttributes
        {
            Namespace = link.Namespace,
            NamespaceId = link.NamespaceId,
            InitiatedEventId = link.InitiatedEventId,
            WorkflowExecution = link.Execution.Clone(),
            WorkflowType = new WorkflowType { Name = link.WorkflowType },
            Header = header,
        };
        return started;
    }
#pragma warning restore CS0612

    /// <summary>Başlatma sonucu (header, Started olayına yazılır).</summary>
    public FlowOpResult RecordChildStarted(long initiatedEventId, string runId, Header? header, DateTimeOffset now)
    {
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        return _links.TryGetValue(initiatedEventId, out var link) && link.Kind == LinkKind.Child
            ? RecordChildStartOutcome(link, DeliverOutcome.Delivered, runId, now, header)
            : FlowOpResult.Stale;
    }

    /// <summary>
    /// Child zinciri kapandı (Temporal: RecordChildExecutionCompleted): ChildWorkflowExecution{Completed, Failed, Canceled,
    /// TimedOut, Terminated} yazılır ve kayıt silinir. Başlama sonucu henüz yazılmadıysa önce Started yazılır. Kayıt yoksa,
    /// başka bir child'a aitse ya da zincirin ilk run'ı uyuşmuyorsa <see cref="FlowOpResult.Stale"/>.
    /// </summary>
    public FlowOpResult RecordChildClosed(long initiatedEventId, WorkflowExecution child, string childFirstRunId, HistoryEvent closeEvent, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(child);
        ArgumentNullException.ThrowIfNull(closeEvent);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!_links.TryGetValue(initiatedEventId, out var link) || link.Kind != LinkKind.Child || link.Execution.WorkflowId != child.WorkflowId
            || (link.StartedRunId.Length > 0 && childFirstRunId.Length > 0 && link.StartedRunId != childFirstRunId))
        {
            return FlowOpResult.Stale;
        }
        var closed = NewEvent(EventType.Unspecified, now);
        long startedId = link.StartedEventId;
        switch (closeEvent.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionCompletedEventAttributes:
                closed.EventType = EventType.ChildWorkflowExecutionCompleted;
                closed.ChildWorkflowExecutionCompletedEventAttributes = new ChildWorkflowExecutionCompletedEventAttributes
                {
                    Result = closeEvent.WorkflowExecutionCompletedEventAttributes.Result,
                    Namespace = link.Namespace, NamespaceId = link.NamespaceId, WorkflowExecution = child,
                    WorkflowType = new WorkflowType { Name = link.WorkflowType }, InitiatedEventId = initiatedEventId, StartedEventId = startedId,
                };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionFailedEventAttributes:
                closed.EventType = EventType.ChildWorkflowExecutionFailed;
                closed.ChildWorkflowExecutionFailedEventAttributes = new ChildWorkflowExecutionFailedEventAttributes
                {
                    Failure = closeEvent.WorkflowExecutionFailedEventAttributes.Failure,
                    RetryState = closeEvent.WorkflowExecutionFailedEventAttributes.RetryState,
                    Namespace = link.Namespace, NamespaceId = link.NamespaceId, WorkflowExecution = child,
                    WorkflowType = new WorkflowType { Name = link.WorkflowType }, InitiatedEventId = initiatedEventId, StartedEventId = startedId,
                };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionCanceledEventAttributes:
                closed.EventType = EventType.ChildWorkflowExecutionCanceled;
                closed.ChildWorkflowExecutionCanceledEventAttributes = new ChildWorkflowExecutionCanceledEventAttributes
                {
                    Details = closeEvent.WorkflowExecutionCanceledEventAttributes.Details,
                    Namespace = link.Namespace, NamespaceId = link.NamespaceId, WorkflowExecution = child,
                    WorkflowType = new WorkflowType { Name = link.WorkflowType }, InitiatedEventId = initiatedEventId, StartedEventId = startedId,
                };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionTimedOutEventAttributes:
                closed.EventType = EventType.ChildWorkflowExecutionTimedOut;
                closed.ChildWorkflowExecutionTimedOutEventAttributes = new ChildWorkflowExecutionTimedOutEventAttributes
                {
                    RetryState = closeEvent.WorkflowExecutionTimedOutEventAttributes.RetryState,
                    Namespace = link.Namespace, NamespaceId = link.NamespaceId, WorkflowExecution = child,
                    WorkflowType = new WorkflowType { Name = link.WorkflowType }, InitiatedEventId = initiatedEventId, StartedEventId = startedId,
                };
                break;
            case HistoryEvent.AttributesOneofCase.WorkflowExecutionTerminatedEventAttributes:
                closed.EventType = EventType.ChildWorkflowExecutionTerminated;
                closed.ChildWorkflowExecutionTerminatedEventAttributes = new ChildWorkflowExecutionTerminatedEventAttributes
                {
                    Namespace = link.Namespace, NamespaceId = link.NamespaceId, WorkflowExecution = child,
                    WorkflowType = new WorkflowType { Name = link.WorkflowType }, InitiatedEventId = initiatedEventId, StartedEventId = startedId,
                };
                break;
            default:
                return FlowOpResult.Invalid; // continue-as-new kapanışı bildirilmez (zincir sürer)
        }
        HistoryEvent? started = null;
        if (link.StartedRunId.Length == 0)
        {
            link.StartedRunId = childFirstRunId.Length > 0 ? childFirstRunId : child.RunId;
            link.Execution.RunId = link.StartedRunId;
            started = ChildStartedEvent(link, header: null, now);
        }
        RemoveLink(initiatedEventId);
        if (started is null)
        {
            AddExternal(now, closed);
        }
        else
        {
            AddExternal(now, started, closed);
        }
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Run kapandı (Temporal: CloseExecution task'ı): zincir bitiyorsa ebeveyne bildirim ve başlamış child'lara kapanış politikası
    /// (Abandon dışındakiler) bekleyen kayıt olarak eklenir. Continue-as-new, retry ve cron'da ebeveyne bildirim ardılın kapanışında yapılır.
    /// </summary>
    private void AddCloseLink()
    {
        // Reset'in sonlandırdığı run bildirmez: yeni run aynı child olarak sürer (Temporal: IsTerminatedByResetter).
        bool notifyParent = !string.IsNullOrEmpty(Info.ParentFlowId) && _successor?.Request.Continuation is null && !_terminatedByReset;
        bool notifyWatcher = Info.CloseWatcher is not null && _successor?.Request.Continuation is null && !_terminatedByReset;
        // Başlaması henüz yazılmamış child'lar da: başlatma teslim edilmiş olabilir (child'ın ilk turn'ü başlatmayla açılır).
        // Reset'in tabanı olarak sonlanan run, yeni run'ın devraldığı (reset noktasından önce başlatılmış) child'lara politika
        // uygulamaz (Temporal: shouldSkipParentClosePolicy). Sonrakiler yetim kalmasın diye politikayı alır (Temporal bunları
        // ChildrenInitializedPostResetPoint ile sonlandırıp yeniden başlatmayı amaçlar; o kayıt doldurulmuyor, yetim kalırlar).
        bool policies = false;
        foreach (var link in _links.Values)
        {
            policies |= link.Kind == LinkKind.Child && link.ParentClosePolicy != (int)ParentClosePolicy.Abandon
                && link.InitiatedEventId >= _spareChildrenBefore;
        }
        if (!notifyParent && !notifyWatcher && !policies)
        {
            return;
        }
        long closeEventId = NextEventId - 1;
        _links[closeEventId] = new LinkInfo
        {
            InitiatedEventId = closeEventId,
            Kind = LinkKind.Close,
            NotifyParent = notifyParent,
            NotifyWatcher = notifyWatcher,
            SpareChildrenBeforeEventId = _spareChildrenBefore,
            RequestId = string.Create(CultureInfo.InvariantCulture, $"{Info.RunId}:{closeEventId}"),
            InitiatedEventBatchId = PendingView.NewEvents.Count > 0 ? _batchFirstEventId : closeEventId,
        };
        Pending.UpsertLinks.Add(closeEventId);
        Pending.DeleteLinks.Remove(closeEventId);
        AddRelayTask(closeEventId, Info.CloseTime?.ToDateTimeOffset() ?? DateTimeOffset.UtcNow);
    }

    private void AddRelayTask(long initiatedEventId, DateTimeOffset now) => Pending.Tasks.Add(new PendingTask(CellQueueKind.Relay, now, new RelayRecord
    {
        RealmId = Info.RealmId,
        FlowId = Info.FlowId,
        RunId = Info.RunId,
        InitiatedEventId = initiatedEventId,
    }));

    /// <summary>
    /// Hedefe şu an ulaşılamıyor (sahip bilinmiyor, cell devrediliyor, düğüm yanıt vermiyor, hedefin gelen kutusu dolu):
    /// iş relay kuyruğundan çıkar ve geri çekilmeyle yeniden kuyruğa alınır. Böylece tek bir ulaşılamayan hedef,
    /// cell'in öbür teslimlerini bekletmez (Temporal bunu bellekte yeniden zamanlamayla yapar).
    /// </summary>
    public FlowOpResult DeferLink(long initiatedEventId, DateTimeOffset now)
    {
        if (!_links.TryGetValue(initiatedEventId, out var link))
        {
            return IsRunning ? FlowOpResult.Stale : FlowOpResult.Closed;
        }
        if (!IsRunning && link.Kind != LinkKind.Close)
        {
            return FlowOpResult.Closed; // kapanış işleri dışındakiler kapanışla düşer
        }
        link.Attempt++;
        Pending.UpsertLinks.Add(initiatedEventId);
        AddAlarmTask(now + RelayBackoff(link.Attempt), NewAlarmRecord(r => r.RelayRetry = new RelayRetry
        {
            InitiatedEventId = initiatedEventId,
            Attempt = link.Attempt,
        }));
        return FlowOpResult.Ok;
    }

    /// <summary>Ertelenen teslimin sırası geldi: iş relay kuyruğuna yeniden girer (bekleyen kayıt ve deneme eşleşmeli).</summary>
    private FlowOpResult RequeueLink(RelayRetry retry, DateTimeOffset now)
    {
        if (!_links.TryGetValue(retry.InitiatedEventId, out var link) || link.Attempt != retry.Attempt)
        {
            return FlowOpResult.Stale;
        }
        if (!IsRunning && link.Kind != LinkKind.Close)
        {
            return FlowOpResult.Closed;
        }
        AddRelayTask(retry.InitiatedEventId, now);
        return FlowOpResult.Ok;
    }

    /// <summary>Teslim ertelemesi: 1 sn'den başlayıp ikiye katlanır, en çok 1 dk.</summary>
    public static TimeSpan RelayBackoff(int attempt) =>
        TimeSpan.FromSeconds(attempt >= 7 ? 60 : Math.Min(60, 1 << Math.Max(0, attempt - 1)));

    // ------------------------------------------------------------------ iç işler: steps

    private bool TryGetStartedStep(long scheduledEventId, int attempt, out StepInfo step, out FlowOpResult rejection)
    {
        rejection = FlowOpResult.Ok;
        step = null!;
        if (!IsRunning)
        {
            rejection = FlowOpResult.Closed;
            return false;
        }
        if (!_steps.TryGetValue(scheduledEventId, out var found) || found.StartedTime is null || (attempt != 0 && found.Attempt != attempt))
        {
            rejection = FlowOpResult.Stale; // bitti, başlamadı ya da önceki denemenin geç gelen yanıtı
            return false;
        }
        step = found;
        return true;
    }

    /// <summary>Step'i bitirir: (başladıysa) ActivityTaskStarted + sonuç olayı birlikte, journal'a ya da gelen kutusuna.</summary>
    /// <param name="timer">Zaman aşımında ateşlenen zamanlayıcı (Temporal: timeout_type etiketi; olaydaki tür yeniden yazılmış olabilir).</param>
    private void FinishStep(StepInfo step, HistoryEvent outcome, DateTimeOffset now, TimeoutType timer = TimeoutType.Unspecified)
    {
        var result = outcome.EventType switch
        {
            EventType.ActivityTaskCompleted => ActivityResult.Succeeded,
            EventType.ActivityTaskCanceled => ActivityResult.Canceled,
            EventType.ActivityTaskTimedOut => ActivityResult.TimedOut,
            _ => ActivityResult.Failed,
        };
        ObserveStep(FlowObservationKind.ActivityClosed, step, result, timer, now);
        if (IsStandaloneActivity)
        {
            Info.ActivityStep = step.Clone();
        }

        _steps.Remove(step.ScheduledEventId);
        Pending.UpsertSteps.Remove(step.ScheduledEventId);
        Pending.DeleteSteps.Add(step.ScheduledEventId);
        if (step.Paused)
        {
            RefreshPauseInfoAttribute(); // duraklatılmış activity bekleyenlerden çıktı (Temporal değeri bayat bırakır)
        }

        if (step.StartedTime is not null)
        {
            var started = NewEvent(EventType.ActivityTaskStarted, step.StartedTime.ToDateTimeOffset());
            started.ActivityTaskStartedEventAttributes = new ActivityTaskStartedEventAttributes
            {
                ScheduledEventId = step.ScheduledEventId,
                Identity = step.Identity,
                RequestId = step.RequestId,
                Attempt = step.Attempt,
                LastFailure = step.LastFailure,
            };
            FinishStepEvents(now, started, outcome);
        }
        else
        {
            _unstartedSteps--;
            FinishStepEvents(now, outcome);
        }
    }

    // ------------------------------------------------------------------ iç işler: gelen kutusu ve olaylar

    private bool HasBufferedEvents => _inbox.Count > 0 || PendingView.NewInbox.Count > 0;

    /// <summary>Dış kaynaklı olaylar: turn çalışıyorsa gelen kutusuna; değilse journal'a ve gerekiyorsa turn zamanlanır.</summary>
    private void AddExternal(DateTimeOffset now, params HistoryEvent[] events)
    {
        if (_reapplying)
        {
            Append(events); // reset'in yeniden uygulaması: turn sonunda bir kez zamanlanır
            return;
        }
        if (TurnInFlight)
        {
            Pending.NewInbox.AddRange(events);
        }
        else
        {
            Append(events);
            // İlk turn geri çekilmedeyse olaylar journal'da bekler; turn gecikme bitince açılır. Standalone activity'de turn yok.
            if (!TurnPending && Info.FirstTurnTime is null && HasTurns && !IsPaused) // duraklatılmış run'da turn duraklatma kalkınca
            {
                if (HeldBy is not null)
                {
                    DeferTurnWhileHeld(now);
                }
                else
                {
                    ScheduleTurn(now, attempt: 1);
                }
            }
        }
        UpdateWaitReasons(now);
    }

    /// <summary>Gelen kutusunu (kalıcı + bu işlemde eklenen) journal'a boşaltır. Boşaltılacak bir şey varsa true.</summary>
    private bool FlushInbox()
    {
        if (!HasBufferedEvents)
        {
            return false;
        }
        if (_inbox.Count > 0)
        {
            _clearInbox = true;
        }
        var buffered = new HistoryEvent[_inbox.Count + PendingView.NewInbox.Count];
        _inbox.CopyTo(buffered, 0);
        PendingView.NewInbox.CopyTo(buffered, _inbox.Count);
        _inbox.Clear();
        _pending?.NewInbox.Clear();
        Append(buffered);
        return true;
    }

    /// <summary>Gelen kutusundaki bir TimerFired olayını çıkarır (turn'ün iptal ettiği, turn sırasında ateşlenmiş timer).</summary>
    private HistoryEvent? TakeBufferedTimerFired(string timerId)
    {
        static int Find(List<HistoryEvent> list, string id) =>
            list.FindIndex(e => e.AttributesCase == HistoryEvent.AttributesOneofCase.TimerFiredEventAttributes
                && e.TimerFiredEventAttributes.TimerId == id);

        int i = Find(PendingView.NewInbox, timerId);
        if (i >= 0)
        {
            var e = PendingView.NewInbox[i];
            Pending.NewInbox.RemoveAt(i);
            return e;
        }
        i = Find(_inbox, timerId);
        if (i >= 0)
        {
            var e = _inbox[i];
            _inbox.RemoveAt(i);
            _clearInbox = true; // kalıcı gelen kutusu yeniden yazılmalı
            return e;
        }
        return null;
    }

    /// <summary>
    /// Olaylara sıradaki ID'leri verir ve journal listesine ekler. Step sonuç olaylarının StartedEventId'si, hemen
    /// önlerindeki aynı step'in ActivityTaskStarted olayının ID'siyle doldurulur (ikisi her zaman birlikte eklenir).
    /// </summary>
    private void Append(params HistoryEvent[] events)
    {
        Materialize(); // spekülatif turn varsa olayları ayrılmış kimlikleriyle önce yazılır
        if (PendingView.NewEvents.Count == 0)
        {
            _batchFirstEventId = NextEventId;
        }
        HistoryEvent? previous = null;
        Dictionary<long, long>? childStarted = null; // bu çağrıda yazılan ChildWorkflowExecutionStarted olayları
        foreach (var e in events)
        {
            e.EventId = NextEventId++;
            RecordAttachedRequest(e);
            if (_commandDecoration is { } command && IsCommandEvent(e.EventType))
            {
                e.UserMetadata = command.UserMetadata;
                e.EventGroupMarkers.AddRange(command.EventGroupMarkers);
                _commandDecoration = null;
            }
            if (previous is { AttributesCase: HistoryEvent.AttributesOneofCase.ActivityTaskStartedEventAttributes })
            {
                LinkToStarted(e, previous.ActivityTaskStartedEventAttributes.ScheduledEventId, previous.EventId);
            }
            LinkChildStarted(e, ref childStarted);
            Info.HistorySizeBytes += e.CalculateSize(); // bağlantıdan sonra: yazılacak boyut
            Pending.NewEvents.Add(e);
            previous = e;
        }
    }

    /// <summary>
    /// Child olaylarının ID bağları (Temporal: updatePendingEventIDs): Started olayının ID'si ancak journal'a yazılırken
    /// verilir (gelen kutusunda beklemiş olabilir); bekleyen kayda ve aynı yazıdaki kapanış olayının started_event_id'sine işlenir.
    /// </summary>
    private void LinkChildStarted(HistoryEvent e, ref Dictionary<long, long>? started)
    {
        if (e.ChildWorkflowExecutionStartedEventAttributes is { } s)
        {
            (started ??= [])[s.InitiatedEventId] = e.EventId;
            if (_links.TryGetValue(s.InitiatedEventId, out var child) && child.Kind == LinkKind.Child)
            {
                child.StartedEventId = e.EventId;
                Pending.UpsertLinks.Add(s.InitiatedEventId);
            }
            return;
        }
        static long Fill(long initiated, long current, Dictionary<long, long>? map) =>
            current == 0 && map is not null && map.TryGetValue(initiated, out long id) ? id : current;
        switch (e.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionCompletedEventAttributes:
                var c = e.ChildWorkflowExecutionCompletedEventAttributes;
                c.StartedEventId = Fill(c.InitiatedEventId, c.StartedEventId, started);
                break;
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionFailedEventAttributes:
                var f = e.ChildWorkflowExecutionFailedEventAttributes;
                f.StartedEventId = Fill(f.InitiatedEventId, f.StartedEventId, started);
                break;
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionCanceledEventAttributes:
                var x = e.ChildWorkflowExecutionCanceledEventAttributes;
                x.StartedEventId = Fill(x.InitiatedEventId, x.StartedEventId, started);
                break;
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionTimedOutEventAttributes:
                var t = e.ChildWorkflowExecutionTimedOutEventAttributes;
                t.StartedEventId = Fill(t.InitiatedEventId, t.StartedEventId, started);
                break;
            case HistoryEvent.AttributesOneofCase.ChildWorkflowExecutionTerminatedEventAttributes:
                var r = e.ChildWorkflowExecutionTerminatedEventAttributes;
                r.StartedEventId = Fill(r.InitiatedEventId, r.StartedEventId, started);
                break;
        }
    }

    private static void LinkToStarted(HistoryEvent e, long scheduledEventId, long startedEventId)
    {
        switch (e.AttributesCase)
        {
            case HistoryEvent.AttributesOneofCase.ActivityTaskCompletedEventAttributes
                when e.ActivityTaskCompletedEventAttributes.ScheduledEventId == scheduledEventId:
                e.ActivityTaskCompletedEventAttributes.StartedEventId = startedEventId;
                break;
            case HistoryEvent.AttributesOneofCase.ActivityTaskFailedEventAttributes
                when e.ActivityTaskFailedEventAttributes.ScheduledEventId == scheduledEventId:
                e.ActivityTaskFailedEventAttributes.StartedEventId = startedEventId;
                break;
            case HistoryEvent.AttributesOneofCase.ActivityTaskTimedOutEventAttributes
                when e.ActivityTaskTimedOutEventAttributes.ScheduledEventId == scheduledEventId:
                e.ActivityTaskTimedOutEventAttributes.StartedEventId = startedEventId;
                break;
            case HistoryEvent.AttributesOneofCase.ActivityTaskCanceledEventAttributes
                when e.ActivityTaskCanceledEventAttributes.ScheduledEventId == scheduledEventId:
                e.ActivityTaskCanceledEventAttributes.StartedEventId = startedEventId;
                break;
        }
    }

    // ------------------------------------------------------------------ iç işler: turn

    /// <summary>
    /// Yeni turn. Tekrarlanan başarısızlıklardan sonra (<see cref="TurnBackoffFromAttempt"/>) hemen dağıtılmaz; geri
    /// çekilme alarmı kurulur ve süre dolunca dağıtılır (bozuk bir worker'ın sıcak döngüsü ve sınırsız journal büyümesi yok).
    /// </summary>
    private void ScheduleTurn(DateTimeOffset now, int attempt, DateTimeOffset? originalScheduledTime = null, bool dispatch = true)
    {
        if (IsPaused)
        {
            return; // Temporal: duraklatılmış workflow'a workflow task zamanlanmaz; duraklatma kalkınca açılır
        }
        bool sticky = IsSticky;
        var scheduled = NewEvent(EventType.WorkflowTaskScheduled, now);
        scheduled.WorkflowTaskScheduledEventAttributes = new WorkflowTaskScheduledEventAttributes
        {
            TaskQueue = sticky
                ? new TaskQueue { Name = Info.StickyTaskQueue, Kind = TaskQueueKind.Sticky, NormalName = Info.TaskQueue }
                : new TaskQueue { Name = Info.TaskQueue, Kind = TaskQueueKind.Normal },
            StartToCloseTimeout = Info.TurnTimeout,
            Attempt = attempt,
        };
        Append(scheduled);
        var turn = new TurnInfo
        {
            ScheduledEventId = scheduled.EventId,
            Attempt = attempt,
            ScheduledTime = Timestamp.FromDateTimeOffset(now),
            StartToCloseTimeout = Info.TurnTimeout,
            TaskQueue = sticky ? Info.StickyTaskQueue : Info.TaskQueue,
            Sticky = sticky,
            OriginalScheduledTime = Timestamp.FromDateTimeOffset(originalScheduledTime ?? now),
        };
        Info.Turn = turn;
        if (!dispatch)
        {
            return; // aynı yazıda başlatılacak (StartTurnInline): ne dağıtım ne başlama süresi
        }
        if (sticky)
        {
            // Sticky worker süresinde başlatmazsa turn normal kuyruğa geçer (Temporal: ScheduleToStart zaman aşımı).
            AddAlarmTask(now + Info.StickyScheduleToStart.ToTimeSpan(), NewAlarmRecord(r => r.TurnTimeout = new TurnTimeout
            {
                ScheduledEventId = turn.ScheduledEventId,
                Attempt = attempt,
                TimeoutType = (int)TimeoutType.ScheduleToStart,
            }));
        }

        if (attempt >= TurnBackoffFromAttempt)
        {
            var retryAt = now + TurnBackoff(attempt);
            turn.RetryAt = Timestamp.FromDateTimeOffset(retryAt);
            AddAlarmTask(retryAt, NewAlarmRecord(r => r.TurnRetry = new TurnRetry { ScheduledEventId = turn.ScheduledEventId, Attempt = attempt }));
        }
        else
        {
            AddTurnDispatch(turn, now);
        }
    }

    /// <summary>Aynı yazıda başlatılan turn'ün istek kimliği (Temporal ile aynı).</summary>
    internal const string InlineTurnRequestId = "request-from-RespondWorkflowTaskCompleted";

    /// <summary>Eager activity istek kimliği (Temporal her biri için yeni kimlik üretir; tekrar denetimi step başına).</summary>
    internal const string EagerStepRequestId = "eager-from-RespondWorkflowTaskCompleted";

    /// <summary>Son <see cref="CompleteTurn"/> yeni turn'ü aynı yazıda başlattı (runner'a cevapta dönecek).</summary>
    public bool LastTurnStartedInline { get; private set; }

    /// <summary>Son <see cref="CompleteTurn"/>'ün aynı yazıda başlattığı eager step'ler (runner'a cevapta dönecek).</summary>
    public IReadOnlyList<StepInfo> LastEagerSteps { get; private set; } = [];

    private bool _eagerTurn;
    private List<long>? _eagerCandidates;

    /// <summary>
    /// Yeni zamanlanan turn'ü tamamlayan runner adına başlatır (Temporal: AddWorkflowTaskStartedEvent,
    /// "request-from-RespondWorkflowTaskCompleted"). Sticky turn kendi kuyruğunda kalır.
    /// </summary>
    private void StartTurnInline(string identity, DateTimeOffset now)
    {
        var turn = Info.Turn!;
        if (RecordTurnStarted(turn.ScheduledEventId, InlineTurnRequestId, identity, now, turn.Sticky ? turn.TaskQueue : null) != FlowOpResult.Ok)
        {
            AddTurnDispatch(turn, now); // olmamalı; olursa turn kuyruktan gider
            return;
        }
        LastTurnStartedInline = true;
    }

    /// <summary>1 sn, 2 sn, 4 sn, ... en fazla 10 dk.</summary>
    public static TimeSpan TurnBackoff(int attempt)
    {
        int exponent = Math.Clamp(attempt - TurnBackoffFromAttempt, 0, 20);
        var backoff = TimeSpan.FromSeconds(1L << exponent);
        return backoff < MaxTurnBackoff ? backoff : MaxTurnBackoff;
    }

    private void AddTurnDispatch(TurnInfo turn, DateTimeOffset now)
    {
        if (IsPaused)
        {
            return; // duraklatma kalkınca dağıtılır (UnpauseWorkflow)
        }
        AddDispatchTask(now, new DispatchRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            TaskQueue = turn.TaskQueue,
            Sticky = turn.Sticky,
            NormalTaskQueue = Info.TaskQueue,
            Turn = new TurnDispatch { ScheduledEventId = turn.ScheduledEventId, Attempt = turn.Attempt },
            Priority = Info.Priority,
        });
    }

    private FlowOpResult Reject(TurnInfo turn, TurnRejection rejection, string identity, DateTimeOffset now)
    {
        FailTurn(turn, rejection.Cause, new Failure { Message = rejection.Message }, identity, now);
        LastRejection = rejection;
        return FlowOpResult.Rejected;
    }

    /// <summary>Jetondaki başlatma zamanı turn'ünkiyle aynı (verilmemişse denetlenmez; eski jetonlar).</summary>
    private static bool SameStart(TurnInfo turn, DateTimeOffset? startedTime) =>
        startedTime is not { } t || (turn.StartedTime is { } s && s.ToDateTimeOffset().UtcTicks == t.UtcTicks);

    private void FailTurn(TurnInfo turn, WorkflowTaskFailedCause cause, Failure failure, string identity, DateTimeOffset now)
    {
        Materialize(withTasks: false); // turn bu yazıda biter
        var failed = NewEvent(EventType.WorkflowTaskFailed, now);
        failed.WorkflowTaskFailedEventAttributes = new WorkflowTaskFailedEventAttributes
        {
            ScheduledEventId = turn.ScheduledEventId,
            StartedEventId = turn.StartedEventId,
            Cause = cause,
            Failure = failure,
            Identity = identity,
        };
        Append(failed);
        RescheduleAfterFailure(turn, now);
    }

    /// <summary>
    /// Başarısız ya da zaman aşımına uğramış turn'den sonra: gelen kutusu boşaltılır, yeni deneme zamanlanır. Sticky
    /// açıksa kapanır ve deneme sayılmaz (Temporal: sticky worker'ın hatası, normal kuyrukta yeniden 1. deneme).
    /// </summary>
    private void RescheduleAfterFailure(TurnInfo turn, DateTimeOffset now, bool countAttempt = true)
    {
        int attempt = IsSticky || !countAttempt ? 1 : turn.Attempt + 1;
        ClearSticky();
        Info.Turn = null;
        FlushInbox();
        ScheduleTurn(now, attempt);
        UpdateWaitReasons(now);
    }

    // ------------------------------------------------------------------ iç işler: komutlar

    private static bool IsCloseCommand(Command c) =>
        c.CommandType is CommandType.CompleteWorkflowExecution or CommandType.FailWorkflowExecution or CommandType.CancelWorkflowExecution
            or CommandType.ContinueAsNewWorkflowExecution;

    /// <summary>Sıfır ya da negatif süre "ayarlanmamış" sayılır (SDK'lar ayarsız süreyi 0 gönderir).</summary>
    private static TimeSpan? Positive(Duration? d)
    {
        if (d is null)
        {
            return null;
        }
        var t = d.ToTimeSpan();
        return t > TimeSpan.Zero ? t : null;
    }

    // Ham alanlarla: Duration.ToTimeSpan() çok büyük değerlerde kendisi istisna atar.
    private static bool IsNegative(Duration? d) => d is not null && (d.Seconds < 0 || d.Nanos < 0 || d.Nanos > 999_999_999); // normalize olmayan da reddedilir

    private bool IsTooLong(Duration? d) => d is not null && d.Seconds > (long)_limits.MaxDuration.TotalSeconds;

    private bool IsOutOfRange(Duration? d) => IsNegative(d) || IsTooLong(d);

    /// <summary>
    /// Komutları sırayla doğrular: aynı turn içindeki önceki komutların etkisi de hesaba katılır (ör. aynı turn'de kurulan
    /// bir timer'ın iptali geçerlidir, aynı activity ID'sinin iki kez zamanlanması geçersizdir). Kapatma komutu son olmalı.
    /// </summary>
    private TurnRejection? ValidateCommands(TurnInfo turn, TurnCompletion completion, out int canceledBufferedTimers)
    {
        var commands = completion.Commands;
        canceledBufferedTimers = 0;
        if (commands.Count == 0)
        {
            return null;
        }
        var activities = new HashSet<string>(StringComparer.Ordinal);
        foreach (var s in _steps.Values)
        {
            activities.Add(s.ActivityId);
        }
        var timers = new HashSet<string>(_alarms.Keys, StringComparer.Ordinal);
        HashSet<string>? firedBuffered = null;
        foreach (var e in _inbox.Concat(PendingView.NewInbox))
        {
            if (e.AttributesCase == HistoryEvent.AttributesOneofCase.TimerFiredEventAttributes)
            {
                (firedBuffered ??= new(StringComparer.Ordinal)).Add(e.TimerFiredEventAttributes.TimerId);
            }
        }
        var cancelRequested = new HashSet<long>();
        var childrenInBatch = new HashSet<string>(StringComparer.Ordinal);

        for (int i = 0; i < commands.Count; i++)
        {
            var command = commands[i];
            if (IsCloseCommand(command) && i != commands.Count - 1)
            {
                var cause = command.CommandType switch
                {
                    CommandType.CompleteWorkflowExecution => WorkflowTaskFailedCause.BadCompleteWorkflowExecutionAttributes,
                    CommandType.FailWorkflowExecution => WorkflowTaskFailedCause.BadFailWorkflowExecutionAttributes,
                    CommandType.ContinueAsNewWorkflowExecution => WorkflowTaskFailedCause.BadContinueAsNewAttributes,
                    _ => WorkflowTaskFailedCause.BadCancelWorkflowExecutionAttributes,
                };
                return new TurnRejection(cause, $"{command.CommandType} must be the last command.");
            }
            int firedBefore = firedBuffered?.Count ?? 0;
            if (ValidateCommand(command, activities, timers, firedBuffered, cancelRequested, childrenInBatch,
                (id, type) => ScheduledEarlierInTurn(turn, completion, command, id, type)) is { } error)
            {
                return error;
            }
            canceledBufferedTimers += firedBefore - (firedBuffered?.Count ?? 0);
        }
        if (activities.Count > _limits.MaxPendingSteps)
        {
            return new TurnRejection(WorkflowTaskFailedCause.PendingActivitiesLimitExceeded, $"More than {_limits.MaxPendingSteps} pending activities.");
        }
        if (timers.Count > _limits.MaxPendingTimers)
        {
            return new TurnRejection(WorkflowTaskFailedCause.BadStartTimerAttributes, $"More than {_limits.MaxPendingTimers} pending timers.");
        }
        if (PendingLinks(LinkKind.Signal) + commands.Count(c => c.CommandType == CommandType.SignalExternalWorkflowExecution) > _limits.MaxPendingExternalSignals)
        {
            return new TurnRejection(WorkflowTaskFailedCause.PendingSignalsLimitExceeded, $"More than {_limits.MaxPendingExternalSignals} pending external signals.");
        }
        if (PendingLinks(LinkKind.Cancel) + commands.Count(c => c.CommandType == CommandType.RequestCancelExternalWorkflowExecution) > _limits.MaxPendingExternalCancels)
        {
            return new TurnRejection(WorkflowTaskFailedCause.PendingRequestCancelLimitExceeded,
                $"More than {_limits.MaxPendingExternalCancels} pending external cancel requests.");
        }
        if (PendingLinks(LinkKind.Child) + commands.Count(c => c.CommandType == CommandType.StartChildWorkflowExecution) > _limits.MaxPendingChildren)
        {
            return new TurnRejection(WorkflowTaskFailedCause.PendingChildWorkflowsLimitExceeded, $"More than {_limits.MaxPendingChildren} pending child workflows.");
        }
        if (_turnNexusEndpoints is not null && (_nexus?.Count ?? 0) + commands.Count(c => c.CommandType == CommandType.ScheduleNexusOperation) > _limits.MaxPendingNexusOperations)
        {
            return new TurnRejection(WorkflowTaskFailedCause.PendingNexusOperationsLimitExceeded,
                $"workflow has reached the pending nexus operation limit of {_limits.MaxPendingNexusOperations} for this namespace");
        }
        return null;
    }

    /// <summary>
    /// <paramref name="id"/>, bu turn'de <paramref name="before"/> komutundan önceki bir <paramref name="type"/> komutunun yazacağı
    /// olayın kimliği mi? Worker kimliği aynı kuralla tahmin eder: WorkflowTaskCompleted, ardından her komuta bir olay.
    /// </summary>
    private static bool ScheduledEarlierInTurn(TurnInfo turn, TurnCompletion completion, Command before, long id, CommandType type)
    {
        long next = turn.StartedEventId + 2;
        foreach (var command in completion.Commands)
        {
            if (ReferenceEquals(command, before) || next > id)
            {
                return false;
            }
            if (command.CommandType == CommandType.ProtocolMessage)
            {
                string? messageId = command.ProtocolMessageCommandAttributes?.MessageId;
                if (completion.Messages.FirstOrDefault(m => m.Id == messageId)?.Body?.Is(Temporalio.Api.Update.V1.Rejection.Descriptor) == true)
                {
                    continue; // ret olay yazmaz
                }
            }
            else if (next == id && command.CommandType == type)
            {
                return true;
            }
            next++;
        }
        return false;
    }

    private int PendingLinks(LinkKind kind)
    {
        int count = 0;
        foreach (var link in _links.Values)
        {
            if (link.Kind == kind)
            {
                count++;
            }
        }
        return count;
    }

    private TurnRejection? ValidateCommand(Command command, HashSet<string> activities, HashSet<string> timers,
        HashSet<string>? firedBuffered, HashSet<long> cancelRequested, HashSet<string> childrenInBatch,
        Func<long, CommandType, bool> scheduledEarlierInTurn)
    {
        switch (command.CommandType)
        {
            case CommandType.ScheduleActivityTask:
                var a = command.ScheduleActivityTaskCommandAttributes;
                if (a is null || string.IsNullOrEmpty(a.ActivityId) || a.ActivityType is null || string.IsNullOrEmpty(a.ActivityType.Name))
                {
                    return new(WorkflowTaskFailedCause.BadScheduleActivityAttributes, "ActivityId and ActivityType are required.");
                }
                if (IsOutOfRange(a.ScheduleToCloseTimeout) || IsOutOfRange(a.ScheduleToStartTimeout) || IsOutOfRange(a.StartToCloseTimeout) || IsOutOfRange(a.HeartbeatTimeout))
                {
                    return new(WorkflowTaskFailedCause.BadScheduleActivityAttributes, "Activity timeouts must be between zero and the maximum duration.");
                }
                if (Positive(a.StartToCloseTimeout) is null && Positive(a.ScheduleToCloseTimeout) is null)
                {
                    return new(WorkflowTaskFailedCause.BadScheduleActivityAttributes, "StartToClose or ScheduleToClose timeout is required.");
                }
                if (InvalidRetryPolicy(a.RetryPolicy) is { } badRetry)
                {
                    return new(WorkflowTaskFailedCause.BadScheduleActivityAttributes, badRetry);
                }
                if (TooLarge(a.Input) || TooLarge(a.Header))
                {
                    return new(WorkflowTaskFailedCause.BadScheduleActivityAttributes, "ScheduleActivityTaskCommandAttributes.Input exceeds size limit.", Terminates: true);
                }
                if (Priorities.Validate(a.Priority) is { } badPriority)
                {
                    return new(WorkflowTaskFailedCause.BadScheduleActivityAttributes, $"invalid priorities: {badPriority}");
                }
                return activities.Add(a.ActivityId)
                    ? null
                    : new(WorkflowTaskFailedCause.ScheduleActivityDuplicateId, $"Activity '{a.ActivityId}' is already pending.");

            case CommandType.RequestCancelActivityTask:
                var r = command.RequestCancelActivityTaskCommandAttributes;
                if (r is null)
                {
                    return new(WorkflowTaskFailedCause.BadRequestCancelActivityAttributes, "Attributes are required.");
                }
                if (!_steps.TryGetValue(r.ScheduledEventId, out var target))
                {
                    // Sonucu gelen kutusunda bekleyen bir step: iptal etkisiz (sonuç olayı turn'den sonra yazılır).
                    // Aynı turn'de zamanlanan step de iptal edilebilir (Go SDK iki komutu birlikte gönderir).
                    return HasBufferedResult(r.ScheduledEventId)
                        || (scheduledEarlierInTurn(r.ScheduledEventId, CommandType.ScheduleActivityTask) && cancelRequested.Add(r.ScheduledEventId))
                        ? null
                        : new(WorkflowTaskFailedCause.BadRequestCancelActivityAttributes, $"Activity {r.ScheduledEventId} is not pending.");
                }
                return target.CancelRequestedEventId == 0 && cancelRequested.Add(r.ScheduledEventId)
                    ? null
                    : new(WorkflowTaskFailedCause.BadRequestCancelActivityAttributes, $"Cancel of activity {r.ScheduledEventId} is already requested.");

            case CommandType.StartTimer:
                var t = command.StartTimerCommandAttributes;
                // Sıfır süreli timer geçerlidir (Temporal: hemen ateşlenir; SDK'ların sleep(0)'ı).
                if (t is null || string.IsNullOrEmpty(t.TimerId) || t.StartToFireTimeout is null || IsOutOfRange(t.StartToFireTimeout)
                    || t.StartToFireTimeout.ToTimeSpan() < TimeSpan.Zero)
                {
                    return new(WorkflowTaskFailedCause.BadStartTimerAttributes, "TimerId and a non-negative StartToFireTimeout within the maximum duration are required.");
                }
                return timers.Add(t.TimerId)
                    ? null
                    : new(WorkflowTaskFailedCause.StartTimerDuplicateId, $"Timer '{t.TimerId}' is already pending.");

            case CommandType.CancelTimer:
                var c = command.CancelTimerCommandAttributes;
                return c is not null && (timers.Remove(c.TimerId) || (firedBuffered?.Remove(c.TimerId) ?? false))
                    ? null
                    : new(WorkflowTaskFailedCause.BadCancelTimerAttributes, "Unknown timer.");

            case CommandType.RecordMarker:
                var marker = command.RecordMarkerCommandAttributes;
                if (string.IsNullOrEmpty(marker?.MarkerName))
                {
                    return new(WorkflowTaskFailedCause.BadRecordMarkerAttributes, "MarkerName is not set on RecordMarkerCommand.");
                }
                if (Utf8Bytes(marker.MarkerName) > _limits.MaxIdBytes)
                {
                    return new(WorkflowTaskFailedCause.BadRecordMarkerAttributes, "MarkerName exceeds length limit.");
                }
                // Temporal gibi yalnızca ayrıntılar ölçülür (header ve hata değil: local activity hatası yığın izi taşır).
                return marker.Details.Values.Sum(p => (long)p.CalculateSize()) > _limits.MaxPayloadBytes
                    ? new(WorkflowTaskFailedCause.BadRecordMarkerAttributes, "RecordMarkerCommandAttributes.Details exceeds size limit.", Terminates: true)
                    : null;

            case CommandType.CompleteWorkflowExecution:
                return TooLarge(command.CompleteWorkflowExecutionCommandAttributes?.Result)
                    ? new(WorkflowTaskFailedCause.BadCompleteWorkflowExecutionAttributes, "CompleteWorkflowExecutionCommandAttributes.Result exceeds size limit.", Terminates: true)
                    : null;

            case CommandType.FailWorkflowExecution:
                return TooLarge(command.FailWorkflowExecutionCommandAttributes?.Failure)
                    ? new(WorkflowTaskFailedCause.BadFailWorkflowExecutionAttributes, "FailWorkflowExecutionCommandAttributes.Failure exceeds size limit.", Terminates: true)
                    : null;

            case CommandType.ContinueAsNewWorkflowExecution:
                return ValidateContinueAsNew(command.ContinueAsNewWorkflowExecutionCommandAttributes);

            case CommandType.CancelWorkflowExecution:
                return TooLarge(command.CancelWorkflowExecutionCommandAttributes?.Details)
                    ? new(WorkflowTaskFailedCause.BadCancelWorkflowExecutionAttributes, "CancelWorkflowExecutionCommandAttributes.Details exceeds size limit.", Terminates: true)
                    : null;

#pragma warning disable CS0612 // namespace alanı Temporal'da kullanımdan kalktı; SDK'lar hâlâ gönderir
            case CommandType.SignalExternalWorkflowExecution:
                const WorkflowTaskFailedCause badSignal = WorkflowTaskFailedCause.BadSignalWorkflowExecutionAttributes;
                var se = command.SignalExternalWorkflowExecutionCommandAttributes;
                if (se is null)
                {
                    return new(badSignal, "SignalExternalWorkflowExecutionCommandAttributes is not set on SignalExternalWorkflowExecutionCommand.");
                }
                if (se.Execution is null)
                {
                    return new(badSignal, "Execution is not set on SignalExternalWorkflowExecutionCommand.");
                }
                if (InvalidTarget(se.Namespace, se.Execution.WorkflowId, se.Execution.RunId, "SignalExternalWorkflowExecutionCommand") is { } signalTarget)
                {
                    return new(badSignal, signalTarget);
                }
                if (string.IsNullOrEmpty(se.SignalName))
                {
                    return new(badSignal, "SignalName is not set on SignalExternalWorkflowExecutionCommand.");
                }
                return TooLarge(se.Input) || TooLarge(se.Header)
                    ? new(badSignal, "SignalExternalWorkflowExecutionCommandAttributes.Input or Header exceeds size limit.", Terminates: true)
                    : null;

            case CommandType.RequestCancelExternalWorkflowExecution:
                const WorkflowTaskFailedCause badCancel = WorkflowTaskFailedCause.BadRequestCancelExternalWorkflowExecutionAttributes;
                var ce = command.RequestCancelExternalWorkflowExecutionCommandAttributes;
                if (ce is null)
                {
                    return new(badCancel, "RequestCancelExternalWorkflowExecutionCommandAttributes is not set on RequestCancelExternalWorkflowExecutionCommand.");
                }
                if (InvalidTarget(ce.Namespace, ce.WorkflowId, ce.RunId, "RequestCancelExternalWorkflowExecutionCommand") is { } cancelTarget)
                {
                    return new(badCancel, cancelTarget);
                }
                if (childrenInBatch.Contains(ce.WorkflowId))
                {
                    return new(badCancel, "Start and RequestCancel for child workflow is not allowed in same workflow task."); // Temporal
                }
                return System.Text.Encoding.UTF8.GetByteCount(ce.Reason) > _limits.MaxReasonBytes
                    ? new(badCancel, "RequestCancelExternalWorkflowExecutionCommandAttributes.Reason exceeds size limit.")
                    : null;

            case CommandType.StartChildWorkflowExecution:
                return ValidateStartChild(command.StartChildWorkflowExecutionCommandAttributes, childrenInBatch);
#pragma warning restore CS0612

            case CommandType.ProtocolMessage:
                return string.IsNullOrEmpty(command.ProtocolMessageCommandAttributes?.MessageId)
                    ? new(WorkflowTaskFailedCause.BadUpdateWorkflowExecutionMessage, "ProtocolMessageCommandAttributes.MessageId is not set.")
                    : null; // mesajın varlığı ve içeriği ValidateMessages'ta

            case CommandType.UpsertWorkflowSearchAttributes:
                // Öznitelikler olaya ve kayda takma adla yazılır; görünürlük sütunlarına çeviri catalog görevinde.
                var sa = command.UpsertWorkflowSearchAttributesCommandAttributes?.SearchAttributes;
                if (sa is null || sa.IndexedFields.Count == 0)
                {
                    return new(WorkflowTaskFailedCause.BadSearchAttributes, "IndexedFields is empty on command.");
                }
                // Run'da duran ama artık kayıtlı olmayan adlar (ör. RemoveSearchAttributes sonrası) silinebilir.
                var existing = Info.SearchAttributes;
                if (InvalidSearchAttributes(sa, sameRealm: true, name => existing?.IndexedFields.ContainsKey(name) == true) is { } badUpsert)
                {
                    return new(WorkflowTaskFailedCause.BadSearchAttributes, badUpsert.Message, Terminates: badUpsert.SizeLimit);
                }
                // Temporal: birleşmiş halin toplam boyutu da sınırlı; aşım workflow'u sonlandırır.
                return SearchAttributeSchema.TotalSizeError(Merged(existing, sa), SearchAttributeLimits.Default) is { } tooLarge
                    ? new(WorkflowTaskFailedCause.BadSearchAttributes, tooLarge.Message, Terminates: true)
                    : null;

            case CommandType.ModifyWorkflowProperties:
                var memo = command.ModifyWorkflowPropertiesCommandAttributes?.UpsertedMemo;
                if (memo is null || memo.Fields.Count == 0)
                {
                    return new(WorkflowTaskFailedCause.BadModifyWorkflowPropertiesAttributes, "UpsertedMemo is not set on command.");
                }
                return memo.CalculateSize() + (Info.Memo?.CalculateSize() ?? 0) > _limits.MaxPayloadBytes
                    ? new(WorkflowTaskFailedCause.BadModifyWorkflowPropertiesAttributes, "Memo exceeds size limit.")
                    : null;

            case CommandType.ScheduleNexusOperation:
                return ValidateNexusOperation(command.ScheduleNexusOperationCommandAttributes);

            case CommandType.RequestCancelNexusOperation:
                return ValidateNexusCancellation(command.RequestCancelNexusOperationCommandAttributes, cancelRequested, scheduledEarlierInTurn);

            default:
                // Kapsam dışındaki komutlar: ayrı neden (FeatureDisabled) ve açık mesaj; SDK bunu uyarıyla loglar,
                // "UnhandledCommand" gibi sessiz yeniden çalışma yoluna girmez.
                return new(WorkflowTaskFailedCause.FeatureDisabled, $"Command {command.CommandType} is not supported by this Seyir server yet.");
        }
    }

    private SearchAttributeSchema? _turnSchema;

    /// <summary>
    /// Komuttaki search attribute'lar (Temporal: searchattribute.Validator). Başka realm'e giden child'ınkiler ve şema
    /// verilmemişse yalnızca boyut denetlenir.
    /// </summary>
    private SearchAttributeError? InvalidSearchAttributes(SearchAttributes? attributes, bool sameRealm, Func<string, bool>? deletable = null)
    {
        if (attributes is null || attributes.IndexedFields.Count == 0)
        {
            return null;
        }
        return sameRealm && _turnSchema is { } schema
            ? schema.Validate(attributes, SearchAttributeLimits.Default, deletable)
            : SearchAttributeSchema.TotalSizeError(attributes, SearchAttributeLimits.Default);
    }

    /// <summary>Upsert uygulanmış hali (Temporal: payload.MergeMapOfPayload).</summary>
    private static SearchAttributes Merged(SearchAttributes? current, SearchAttributes upsert)
    {
        var merged = current?.Clone() ?? new SearchAttributes();
        foreach (var (name, value) in upsert.IndexedFields)
        {
            if (SearchAttributeSchema.IsEmptyValue(value))
            {
                merged.IndexedFields.Remove(name);
            }
            else
            {
                merged.IndexedFields[name] = value;
            }
        }
        return merged;
    }

    /// <summary>Boş değerleri atar (Temporal: FilterNilSearchAttributes); hiç değer kalmazsa null.</summary>
    internal static SearchAttributes? WithoutEmpty(SearchAttributes? attributes)
    {
        if (attributes is null || attributes.IndexedFields.Count == 0)
        {
            return null;
        }
        var result = new SearchAttributes();
        foreach (var (name, value) in attributes.IndexedFields)
        {
            if (!SearchAttributeSchema.IsEmptyValue(value))
            {
                result.IndexedFields[name] = value;
            }
        }
        return result.IndexedFields.Count == 0 ? null : result;
    }

    /// <summary>Arama özniteliklerini birleştirir (Temporal: boş değer, boş liste dahil, alanı siler).</summary>
    private void MergeSearchAttributes(SearchAttributes upsert)
    {
        _catalogChanged = true;
        Info.SearchAttributes ??= new SearchAttributes();
        foreach (var (name, value) in upsert.IndexedFields)
        {
            if (SearchAttributeSchema.IsEmptyValue(value))
            {
                Info.SearchAttributes.IndexedFields.Remove(name);
            }
            else
            {
                Info.SearchAttributes.IndexedFields[name] = value;
            }
        }
    }

    /// <summary>Memo'yu birleştirir (Temporal: boş değer alanı siler).</summary>
    private void MergeMemo(Memo upsert)
    {
        _catalogChanged = true;
        Info.Memo ??= new Memo();
        foreach (var (name, value) in upsert.Fields)
        {
            if (IsEmptyPayload(value))
            {
                Info.Memo.Fields.Remove(name);
            }
            else
            {
                Info.Memo.Fields[name] = value;
            }
        }
    }

    /// <summary>Temporal'ın "nil" değeri: veri yok ya da JSON null.</summary>
    private static bool IsEmptyPayload(Payload value) =>
        value.Data.IsEmpty || value.Data.Span.SequenceEqual("null"u8);

    /// <summary>Dış komutun hedefi geçerli mi (Temporal: CommandAttrValidator): workflow ID gerekli, adlar sınırlı, run ID UUID.</summary>
    private string? InvalidTarget(string ns, string workflowId, string runId, string command)
    {
        if (!_limits.AllowCrossRealmCommands && ns.Length > 0 && TargetRealm(ns).Id != Info.RealmId)
        {
            return "cross namespace commands are not allowed"; // Temporal ile aynı
        }
        if (string.IsNullOrEmpty(workflowId))
        {
            return $"WorkflowId is not set on {command}.";
        }
        if (IsSystemFlowId(workflowId))
        {
            return $"WorkflowId on {command} is reserved.";
        }
        if (System.Text.Encoding.UTF8.GetByteCount(ns) > _limits.MaxIdBytes)
        {
            return $"Namespace on {command} exceeds length limit.";
        }
        if (System.Text.Encoding.UTF8.GetByteCount(workflowId) > _limits.MaxIdBytes)
        {
            return $"WorkflowId on {command} exceeds length limit.";
        }
        return runId.Length > 0 && !Guid.TryParse(runId, CultureInfo.InvariantCulture, out _)
            ? $"Invalid RunId set on {command}."
            : null;
    }

    private bool HasBufferedResult(long scheduledEventId)
    {
        foreach (var e in _inbox.Concat(PendingView.NewInbox))
        {
            long id = e.AttributesCase switch
            {
                HistoryEvent.AttributesOneofCase.ActivityTaskCompletedEventAttributes => e.ActivityTaskCompletedEventAttributes.ScheduledEventId,
                HistoryEvent.AttributesOneofCase.ActivityTaskFailedEventAttributes => e.ActivityTaskFailedEventAttributes.ScheduledEventId,
                HistoryEvent.AttributesOneofCase.ActivityTaskTimedOutEventAttributes => e.ActivityTaskTimedOutEventAttributes.ScheduledEventId,
                HistoryEvent.AttributesOneofCase.ActivityTaskCanceledEventAttributes => e.ActivityTaskCanceledEventAttributes.ScheduledEventId,
                _ => -1,
            };
            if (id == scheduledEventId)
            {
                return true;
            }
        }
        return false;
    }

    private void ApplyCommand(Command command, long completedEventId, DateTimeOffset now)
    {
        // Komutun özeti/ayrıntısı ve olay grupları (Temporal: user_metadata, event_group_markers) komutun yazdığı ilk olaya.
        _commandDecoration = command.UserMetadata is not null || command.EventGroupMarkers.Count > 0 ? command : null;
        try
        {
            ApplyCommandCore(command, completedEventId, now);
        }
        finally
        {
            _commandDecoration = null;
        }
    }

    private Command? _commandDecoration;

    private static bool IsCommandEvent(EventType type) => type is EventType.ActivityTaskScheduled or EventType.ActivityTaskCancelRequested
        or EventType.TimerStarted or EventType.TimerCanceled or EventType.MarkerRecorded or EventType.StartChildWorkflowExecutionInitiated
        or EventType.SignalExternalWorkflowExecutionInitiated or EventType.RequestCancelExternalWorkflowExecutionInitiated
        or EventType.UpsertWorkflowSearchAttributes or EventType.WorkflowPropertiesModified or EventType.WorkflowExecutionCompleted
        or EventType.WorkflowExecutionFailed or EventType.WorkflowExecutionCanceled or EventType.WorkflowExecutionContinuedAsNew
        or EventType.NexusOperationScheduled or EventType.NexusOperationCancelRequested;

    private void ApplyCommandCore(Command command, long completedEventId, DateTimeOffset now)
    {
        switch (command.CommandType)
        {
            case CommandType.ScheduleActivityTask:
                ScheduleStep(command.ScheduleActivityTaskCommandAttributes, completedEventId, now);
                break;
            case CommandType.RequestCancelActivityTask:
                RequestCancelStep(command.RequestCancelActivityTaskCommandAttributes.ScheduledEventId, completedEventId, now);
                break;
            case CommandType.ScheduleNexusOperation:
                ScheduleNexusOperation(command.ScheduleNexusOperationCommandAttributes, completedEventId, now);
                break;
            case CommandType.RequestCancelNexusOperation:
                RequestNexusCancellation(command.RequestCancelNexusOperationCommandAttributes.ScheduledEventId, completedEventId, now);
                break;
            case CommandType.StartTimer:
                StartTimer(command.StartTimerCommandAttributes, completedEventId, now);
                break;
            case CommandType.CancelTimer:
                CancelTimer(command.CancelTimerCommandAttributes.TimerId, completedEventId, now);
                break;
            case CommandType.RecordMarker:
                var m = command.RecordMarkerCommandAttributes;
                var marker = NewEvent(EventType.MarkerRecorded, now);
                marker.MarkerRecordedEventAttributes = new MarkerRecordedEventAttributes
                {
                    MarkerName = m.MarkerName,
                    Header = m.Header,
                    Failure = m.Failure,
                    WorkflowTaskCompletedEventId = completedEventId,
                };
                marker.MarkerRecordedEventAttributes.Details.Add(m.Details);
                Append(marker);
                break;
            case CommandType.UpsertWorkflowSearchAttributes:
                var upsert = command.UpsertWorkflowSearchAttributesCommandAttributes.SearchAttributes;
                var upserted = NewEvent(EventType.UpsertWorkflowSearchAttributes, now);
                upserted.UpsertWorkflowSearchAttributesEventAttributes = new UpsertWorkflowSearchAttributesEventAttributes
                {
                    WorkflowTaskCompletedEventId = completedEventId,
                    SearchAttributes = upsert,
                };
                Append(upserted);
                MergeSearchAttributes(upsert);
                break;
            case CommandType.ModifyWorkflowProperties:
                var memoChange = command.ModifyWorkflowPropertiesCommandAttributes.UpsertedMemo;
                var modified = NewEvent(EventType.WorkflowPropertiesModified, now);
                modified.WorkflowPropertiesModifiedEventAttributes = new WorkflowPropertiesModifiedEventAttributes
                {
                    WorkflowTaskCompletedEventId = completedEventId,
                    UpsertedMemo = memoChange,
                };
                Append(modified);
                MergeMemo(memoChange);
                break;
            case CommandType.CompleteWorkflowExecution:
                var result = command.CompleteWorkflowExecutionCommandAttributes?.Result;
                var afterCompletion = CronSuccessor(now, continuedFailure: null, result);
                var done = NewEvent(EventType.WorkflowExecutionCompleted, now);
                done.WorkflowExecutionCompletedEventAttributes = new WorkflowExecutionCompletedEventAttributes
                {
                    Result = result,
                    WorkflowTaskCompletedEventId = completedEventId,
                    NewExecutionRunId = afterCompletion?.RunId.ToString() ?? "",
                };
                Append(done);
                Close(WorkflowExecutionStatus.Completed, now);
                _successor = afterCompletion;
                break;
            case CommandType.FailWorkflowExecution:
                var failure = command.FailWorkflowExecutionCommandAttributes?.Failure ?? new Failure();
                var (retryState, afterFailure) = SuccessorAfterFailure(failure, now);
                var failed = NewEvent(EventType.WorkflowExecutionFailed, now);
                failed.WorkflowExecutionFailedEventAttributes = new WorkflowExecutionFailedEventAttributes
                {
                    Failure = command.FailWorkflowExecutionCommandAttributes?.Failure,
                    RetryState = retryState,
                    WorkflowTaskCompletedEventId = completedEventId,
                    NewExecutionRunId = afterFailure?.RunId.ToString() ?? "",
                };
                Append(failed);
                Close(WorkflowExecutionStatus.Failed, now);
                _successor = afterFailure;
                break;
            case CommandType.ContinueAsNewWorkflowExecution:
                ContinueAsNew(command.ContinueAsNewWorkflowExecutionCommandAttributes, completedEventId, now);
                break;
            case CommandType.SignalExternalWorkflowExecution:
                SignalExternal(command.SignalExternalWorkflowExecutionCommandAttributes, completedEventId, now);
                break;
            case CommandType.RequestCancelExternalWorkflowExecution:
                CancelExternal(command.RequestCancelExternalWorkflowExecutionCommandAttributes, completedEventId, now);
                break;
            case CommandType.StartChildWorkflowExecution:
                StartChild(command.StartChildWorkflowExecutionCommandAttributes, completedEventId, now);
                break;
            case CommandType.CancelWorkflowExecution:
                var canceled = NewEvent(EventType.WorkflowExecutionCanceled, now);
                canceled.WorkflowExecutionCanceledEventAttributes = new WorkflowExecutionCanceledEventAttributes
                {
                    Details = command.CancelWorkflowExecutionCommandAttributes?.Details,
                    WorkflowTaskCompletedEventId = completedEventId,
                };
                Append(canceled);
                Close(WorkflowExecutionStatus.Canceled, now);
                break;
        }
    }

    /// <summary>
    /// Temporal: tip, task queue ve süreler boşsa önceki run'dan alınır; retry politikası ve cron henüz yok (Faz 3c).
    /// Payload alanları boyut sınırına tabidir; aşan payload çalıştırmayı sonlandırır.
    /// </summary>
    private TurnRejection? ValidateContinueAsNew(ContinueAsNewWorkflowExecutionCommandAttributes? a)
    {
        const WorkflowTaskFailedCause bad = WorkflowTaskFailedCause.BadContinueAsNewAttributes;
        if (a is null)
        {
            return new(bad, "ContinueAsNewWorkflowExecutionCommandAttributes are required.");
        }
        if (IsOutOfRange(a.WorkflowRunTimeout) || IsOutOfRange(a.WorkflowTaskTimeout) || IsOutOfRange(a.BackoffStartInterval))
        {
            return new(bad, "ContinueAsNew timeouts must be between zero and the maximum duration.");
        }
        if (a.TaskQueue is { Name: { Length: > 0 } queue } && queue.StartsWith(ReservedTaskQueuePrefix, StringComparison.Ordinal))
        {
            return new(bad, "TaskQueue name is reserved.");
        }
        if (InvalidRetryPolicy(a.RetryPolicy) is { } badRetry)
        {
            return new(bad, badRetry);
        }
        if (!string.IsNullOrEmpty(a.CronSchedule) && CronValidation.Validate(a.CronSchedule, DateTimeOffset.UtcNow) is { } cronError)
        {
            return new(bad, cronError);
        }
        if (InvalidSearchAttributes(a.SearchAttributes, sameRealm: true) is { } badAttributes)
        {
            // Temporal: boyut aşımı workflow'u sonlandırır (BadContinueAsNewAttributes).
            return badAttributes.SizeLimit
                ? new(bad, badAttributes.Message, Terminates: true)
                : new(WorkflowTaskFailedCause.BadSearchAttributes, badAttributes.Message);
        }
        // Alanlar tek tek ve toplamda sınırlı: ContinuedAsNew ve ardılın Started olayı bunların hepsini taşır, tek
        // journal düğümüne sığmalı (aksi halde turn ne tamamlanır ne reddedilir).
        long total = SizeOf(a.Input) + SizeOf(a.Header) + SizeOf(a.Memo ?? Info.Memo) + SizeOf(a.LastCompletionResult) + SizeOf(a.Failure);
        return TooLarge(a.Input) || TooLarge(a.Header) || TooLarge(a.Memo) || TooLarge(a.LastCompletionResult) || TooLarge(a.Failure)
               || total > 2L * _limits.MaxPayloadBytes
            ? new(bad, "ContinueAsNewWorkflowExecutionCommandAttributes payload exceeds size limit.", Terminates: true)
            : null;
    }

    /// <summary>
    /// Run kapanır (ContinuedAsNew) ve ardılı aynı yazıda doğar: aynı flow ID, aynı zincir (ilk run ve bitiş anı),
    /// deneme 1. Gelen kutusu kapanışta boştur (kapanış komutu gelen kutusu doluyken reddedilir).
    /// </summary>
    private void ContinueAsNew(ContinueAsNewWorkflowExecutionCommandAttributes a, long completedEventId, DateTimeOffset now)
    {
        var nextRunId = Guid.CreateVersion7(); // Temporal gibi zamana göre sıralı run kimliği
        string workflowType = string.IsNullOrEmpty(a.WorkflowType?.Name) ? Info.WorkflowType : a.WorkflowType.Name;
        string taskQueue = string.IsNullOrEmpty(a.TaskQueue?.Name) ? Info.TaskQueue : a.TaskQueue.Name;
        var runTimeout = Positive(a.WorkflowRunTimeout) is { } run ? Duration.FromTimeSpan(run) : Info.RunTimeout;
        var turnTimeout = Positive(a.WorkflowTaskTimeout) is { } turn ? Duration.FromTimeSpan(turn) : Info.TurnTimeout;
        var backoff = Positive(a.BackoffStartInterval);
        var memo = a.Memo ?? Info.Memo;
        // Temporal: yeni run'ın search attribute'ları yalnızca komuttakiler (SDK'lar devralınacakları komuta koyar).
        var searchAttributes = WithoutEmpty(a.SearchAttributes);

        var continued = NewEvent(EventType.WorkflowExecutionContinuedAsNew, now);
        continued.WorkflowExecutionContinuedAsNewEventAttributes = new WorkflowExecutionContinuedAsNewEventAttributes
        {
            NewExecutionRunId = nextRunId.ToString(),
            WorkflowType = new WorkflowType { Name = workflowType },
            TaskQueue = new TaskQueue { Name = taskQueue, Kind = TaskQueueKind.Normal },
            Input = a.Input,
            WorkflowRunTimeout = runTimeout,
            WorkflowTaskTimeout = turnTimeout,
            WorkflowTaskCompletedEventId = completedEventId,
            BackoffStartInterval = ToDuration(backoff),
            Initiator = ContinueAsNewInitiator.Workflow,
            LastCompletionResult = a.LastCompletionResult,
            Header = a.Header,
            Memo = memo,
            SearchAttributes = searchAttributes,
        };
        Append(continued);
        Close(WorkflowExecutionStatus.ContinuedAsNew, now);

        var realm = new RealmId(Guid.ParseExact(Info.RealmId, "N"));
        _successor = new FlowSuccessor(new FlowStartRequest(realm, Info.FlowId, Guid.CreateVersion7().ToString(), workflowType, taskQueue,
            a.Input, runTimeout?.ToTimeSpan(), turnTimeout.ToTimeSpan(), Identity: "", a.Header)
        {
            ExecutionTimeout = Info.ExecutionTimeout?.ToTimeSpan(),
            FirstTurnDelay = MinRunBackoff(backoff, now),
            Memo = memo,
            SearchAttributes = searchAttributes,
            // Temporal SDK'ları bunları komuta koyar; boşsa zincirinkiler sürer (cron'lu workflow'un continue-as-new'i cron'u kaybetmesin).
            RetryPolicy = a.RetryPolicy ?? Info.RetryPolicy,
            CronSchedule = string.IsNullOrEmpty(a.CronSchedule) ? Info.CronSchedule : a.CronSchedule,
            RealmName = Info.RealmName,
            Parent = ParentOf(Info),
            Watcher = Info.CloseWatcher,
            Callbacks = CallbacksToCarry(),
            NexusContext = Info.NexusSerializationContext,
            Priority = Info.Priority,
            Continuation = new FlowContinuation(Guid.Parse(Info.RunId, CultureInfo.InvariantCulture), Guid.Parse(FirstRunId, CultureInfo.InvariantCulture),
                Info.ExecutionExpirationTime?.ToDateTimeOffset(), ContinueAsNewInitiator.Workflow, Attempt: 1, a.Failure, a.LastCompletionResult, ChainStart),
        }, nextRunId);
    }

    /// <summary>
    /// Zaman aşımları Temporal gibi normalize edilir ve olaya normalize hâliyle yazılır (poll yanıtındaki süreler oradan
    /// üretilir): StartToClose ve ScheduleToStart yoksa ScheduleToClose'a eşitlenir ve onu aşamaz; ayarlanmamış süreler
    /// olayda yer almaz.
    /// </summary>
    private void ScheduleStep(ScheduleActivityTaskCommandAttributes a, long completedEventId, DateTimeOffset now, TimeSpan startDelay = default)
    {
        var scheduleToClose = Positive(a.ScheduleToCloseTimeout);
        var startToClose = Positive(a.StartToCloseTimeout) ?? scheduleToClose;
        var scheduleToStart = Positive(a.ScheduleToStartTimeout) ?? scheduleToClose;
        if (scheduleToClose is { } total)
        {
            startToClose = startToClose is { } s && s < total ? s : total;
            scheduleToStart = scheduleToStart is { } q && q < total ? q : total;
        }
        var heartbeat = Positive(a.HeartbeatTimeout);
        if (heartbeat > startToClose)
        {
            heartbeat = startToClose; // Temporal: heartbeat süresi StartToClose'u aşamaz
        }

        string taskQueue = string.IsNullOrEmpty(a.TaskQueue?.Name) ? Info.TaskQueue : a.TaskQueue.Name;
        var attrs = new ActivityTaskScheduledEventAttributes
        {
            ActivityId = a.ActivityId,
            ActivityType = a.ActivityType,
            TaskQueue = new TaskQueue { Name = taskQueue, Kind = TaskQueueKind.Normal },
            Header = a.Header,
            Input = a.Input,
            ScheduleToCloseTimeout = ToDuration(scheduleToClose),
            ScheduleToStartTimeout = ToDuration(scheduleToStart),
            StartToCloseTimeout = ToDuration(startToClose),
            HeartbeatTimeout = ToDuration(heartbeat),
            WorkflowTaskCompletedEventId = completedEventId,
            RetryPolicy = NormalizeRetryPolicy(a.RetryPolicy),
            Priority = a.Priority,
        };
        var scheduled = NewEvent(EventType.ActivityTaskScheduled, now);
        scheduled.ActivityTaskScheduledEventAttributes = attrs;
        Append(scheduled);

        var step = NewStep(scheduled.EventId, attrs, now);
        MarkInputChanged(step.ScheduledEventId);
        _steps[step.ScheduledEventId] = step;
        _unstartedSteps++;
        Pending.UpsertSteps.Add(step.ScheduledEventId);
        if (startDelay > TimeSpan.Zero)
        {
            step.StartDelay = Duration.FromTimeSpan(startDelay);
            // Standalone activity'nin başlangıç gecikmesi: ilk deneme gecikme sonunda dağıtılır (ScheduleToClose zamanlamadan).
            if (Positive(attrs.ScheduleToCloseTimeout) is { } toClose)
            {
                AddStepTimeout(step, TimeoutType.ScheduleToClose, now + toClose, attempt: 0);
            }
            RedispatchStep(step, now, startDelay);
        }
        else if (_eagerTurn && a.RequestEagerExecution && taskQueue == Info.TaskQueue)
        {
            // Eager: turn'ün sonunda aynı yazıda başlatılır (StartEagerSteps); dağıtım ve ScheduleToStart süresi gerekmez.
            // Temporal da yalnızca workflow'un kendi task queue'sundaki activity'yi eager başlatır.
            (_eagerCandidates ??= []).Add(step.ScheduledEventId);
            if (Positive(attrs.ScheduleToCloseTimeout) is { } toClose)
            {
                AddStepTimeout(step, TimeoutType.ScheduleToClose, now + toClose, attempt: 0);
            }
        }
        else
        {
            AddStepTasks(step, now);
        }
    }

    /// <summary>
    /// Turn'ün eager istenen step'lerini başlatır (Temporal: komutlar işlendikten sonra AddActivityTaskStartedEvent).
    /// Flow aynı turn'de kapandıysa başlatılmaz. Başlatılamayan step kuyruktan gider.
    /// </summary>
    private void StartEagerSteps(string identity, DateTimeOffset now)
    {
        if (_eagerCandidates is not { Count: > 0 } candidates)
        {
            return;
        }
        _eagerCandidates = null;
        if (!IsRunning)
        {
            return; // kapanış step'leri zaten bırakır
        }
        List<StepInfo>? started = null;
        foreach (long id in candidates)
        {
            if (!_steps.TryGetValue(id, out var step) || step.StartedTime is not null)
            {
                continue; // aynı turn'de iptal edildi
            }
            if (RecordStepStarted(id, EagerStepRequestId, identity, now) == FlowOpResult.Ok && step.StartedTime is not null)
            {
                (started ??= []).Add(step.Clone());
            }
            else
            {
                if (!step.Paused)
                {
                    AddStepDispatch(step, now); // olmamalı; olursa kuyruktan gider (ScheduleToClose süresi zaten kuruldu)
                }
            }
        }
        LastEagerSteps = started ?? [];
    }

    /// <summary>Step'in zamanlama öznitelikleri (input) yeni ya da değişti: sonraki yazıda ayrı parçası da yazılır.</summary>
    private void MarkInputChanged(long scheduledEventId) => (_changedInputs ??= []).Add(scheduledEventId);

    /// <summary>Zamanlanan step'in kaydı (canlı yol ve reset'in yeniden kurması ortak kullanır).</summary>
    private static StepInfo NewStep(long scheduledEventId, ActivityTaskScheduledEventAttributes attrs, DateTimeOffset now) => new()
    {
        ScheduledEventId = scheduledEventId,
        ActivityId = attrs.ActivityId,
        ScheduledTime = Timestamp.FromDateTimeOffset(now),
        AttemptScheduledTime = Timestamp.FromDateTimeOffset(now),
        Attempt = 1,
        Scheduled = attrs,
    };

    /// <summary>Yeni (başlamamış, ilk denemedeki) step'in işleri: dağıtım ve zamanlama süreleri.</summary>
    private void AddStepTasks(StepInfo step, DateTimeOffset now)
    {
        AddStepDispatch(step, now);
        if (Positive(step.Scheduled.ScheduleToCloseTimeout) is { } toClose)
        {
            AddStepTimeout(step, TimeoutType.ScheduleToClose, now + toClose, attempt: 0); // bütün denemeler
        }
    }

    /// <summary>Başlamamış step'in dağıtımı ve ScheduleToStart süresi.</summary>
    private void AddStepDispatch(StepInfo step, DateTimeOffset now)
    {
        AddStepDispatchTask(step, now);
        if (Positive(step.Scheduled.ScheduleToStartTimeout) is { } toStart)
        {
            AddStepTimeout(step, TimeoutType.ScheduleToStart, now + toStart);
        }
    }

    /// <summary>
    /// Step'in dispatch kaydı. Workflow duraklatılmışsa yazılmaz: <c>UnpauseWorkflow</c> başlamamış denemeleri yeniden
    /// verir (süreleri yeniden kurmadan).
    /// </summary>
    private void AddStepDispatchTask(StepInfo step, DateTimeOffset now)
    {
        if (IsPaused)
        {
            return;
        }
        AddDispatchTask(now, new DispatchRecord
        {
            RealmId = Info.RealmId,
            FlowId = Info.FlowId,
            RunId = Info.RunId,
            TaskQueue = step.Scheduled.TaskQueue.Name,
            Step = new StepDispatch { ScheduledEventId = step.ScheduledEventId, Attempt = step.Attempt },
            // Temporal: dağıtım anında run'ın güncel önceliğiyle birleştirilir.
            Priority = Priorities.Merge(Info.Priority, step.Scheduled.Priority),
        });
    }

    /// <summary>
    /// Temporal'ın varsayılan activity retry politikası (DefaultActivityRetryPolicy) eksik alanlara uygulanır ve olaya
    /// normalize hâliyle yazılır: ilk aralık 1 sn, katsayı 2, en uzun aralık 100 × ilk aralık, deneme sınırı yok (0).
    /// </summary>
    private static RetryPolicy NormalizeRetryPolicy(RetryPolicy? requested)
    {
        var policy = requested?.Clone() ?? new RetryPolicy();
        if (Positive(policy.InitialInterval) is not { } initial)
        {
            initial = TimeSpan.FromSeconds(1);
            policy.InitialInterval = Duration.FromTimeSpan(initial);
        }
        if (policy.BackoffCoefficient == 0)
        {
            policy.BackoffCoefficient = 2.0;
        }
        if (Positive(policy.MaximumInterval) is null)
        {
            policy.MaximumInterval = Duration.FromTimeSpan(initial * 100);
        }
        return policy;
    }

    /// <summary>Geçersiz retry politikası (Temporal: BadScheduleActivityAttributes / BadRetryPolicy).</summary>
    private string? InvalidRetryPolicy(RetryPolicy? p) => ValidateRetryPolicy(p, _limits);

    /// <summary>Retry politikasının en büyük boyutu (FlowInfo'ya ve her Started olayına yazılır).</summary>
    private const int MaxRetryPolicyBytes = 64 * 1024;

    /// <summary>Retry politikasının Temporal'daki doğrulaması (başlatma isteği için de); geçerliyse null.</summary>
    public static string? ValidateRetryPolicy(RetryPolicy? p, FlowMachineLimits limits)
    {
        ArgumentNullException.ThrowIfNull(limits);
        bool IsOutOfRange(Duration? d) => IsNegative(d) || (d is not null && d.Seconds > (long)limits.MaxDuration.TotalSeconds);
        if (p is null)
        {
            return null;
        }
        if (IsOutOfRange(p.InitialInterval) || IsOutOfRange(p.MaximumInterval))
        {
            return "RetryPolicy intervals must be between zero and the maximum duration.";
        }
        if (p.BackoffCoefficient != 0 && (p.BackoffCoefficient < 1 || !double.IsFinite(p.BackoffCoefficient)))
        {
            return "RetryPolicy.BackoffCoefficient must be at least 1.";
        }
        if (p.MaximumAttempts < 0)
        {
            return "RetryPolicy.MaximumAttempts cannot be negative.";
        }
        if (p.CalculateSize() > MaxRetryPolicyBytes)
        {
            return "RetryPolicy exceeds size limit.";
        }
        if (Positive(p.MaximumInterval) is { } max && max < (Positive(p.InitialInterval) ?? TimeSpan.FromSeconds(1)))
        {
            return "RetryPolicy.MaximumInterval cannot be less than InitialInterval.";
        }
        return null;
    }

    private static Duration? ToDuration(TimeSpan? t) => t is { } v ? Duration.FromTimeSpan(v) : null;

    /// <summary>
    /// Başlamamış step hemen iptal edilir (CancelRequested + Canceled). Başlamış step'e yalnızca istek yazılır; runner
    /// heartbeat'te öğrenir ve <see cref="CancelStep"/> ile bildirir.
    /// </summary>
    private void RequestCancelStep(long scheduledEventId, long completedEventId, DateTimeOffset now)
    {
        // Komutun karşılığı olan olay her durumda yazılır (SDK replay'de onu bekler). Sonucu gelen kutusundaysa
        // iptal etkisizdir: sonuç olayı flush'ta istekten sonra gelir (Temporal ile aynı).
        var requested = NewEvent(EventType.ActivityTaskCancelRequested, now);
        requested.ActivityTaskCancelRequestedEventAttributes = new ActivityTaskCancelRequestedEventAttributes
        {
            ScheduledEventId = scheduledEventId,
            WorkflowTaskCompletedEventId = completedEventId,
        };
        Append(requested);
        if (!_steps.TryGetValue(scheduledEventId, out var step))
        {
            return;
        }

        if (step.StartedTime is null)
        {
            // Başlamamış (lane'de ya da yeniden deneme için geri çekilmede): hemen iptal edilir.
            _steps.Remove(scheduledEventId);
            Pending.UpsertSteps.Remove(scheduledEventId);
            Pending.DeleteSteps.Add(scheduledEventId);
            if (step.Paused)
            {
                RefreshPauseInfoAttribute();
            }
            if (step.RetryAt is not null)
            {
                _backoffSteps--;
            }
            else
            {
                _unstartedSteps--;
            }
            var canceled = NewEvent(EventType.ActivityTaskCanceled, now);
            canceled.ActivityTaskCanceledEventAttributes = new ActivityTaskCanceledEventAttributes
            {
                LatestCancelRequestedEventId = requested.EventId,
                ScheduledEventId = scheduledEventId,
            };
            // Komut olaylarının kimlikleri ardışık kalır (worker onları önceden hesaplar): sonuç, turn'ün bütün komutlarından
            // sonra yazılır ve yeni turn açar (Temporal: ActivityTaskCanceled arabelleğe alınır).
            Pending.NewInbox.Add(canceled);
        }
        else
        {
            step.CancelRequestedEventId = requested.EventId;
            Pending.UpsertSteps.Add(scheduledEventId);
        }
    }

    /// <summary>Denemenin tek geçerli heartbeat alarmını kurar; önceki (ya da yinelenmiş) alarm bayat sayılır.</summary>
    private void AddHeartbeatTimeout(StepInfo step, DateTimeOffset at)
    {
        var fireTime = Timestamp.FromDateTimeOffset(at);
        step.HeartbeatTimeoutTime = fireTime;
        AddAlarmTask(at, NewAlarmRecord(r => r.StepTimeout = new StepTimeout
        {
            ScheduledEventId = step.ScheduledEventId,
            Attempt = step.Attempt,
            TimeoutType = (int)TimeoutType.Heartbeat,
            FireTime = fireTime,
        }));
    }

    private void AddStepTimeout(StepInfo step, TimeoutType type, DateTimeOffset at, int? attempt = null) =>
        AddAlarmTask(at, NewAlarmRecord(r => r.StepTimeout = new StepTimeout
        {
            ScheduledEventId = step.ScheduledEventId,
            Attempt = attempt ?? step.Attempt,
            TimeoutType = (int)type,
        }));

    private void StartTimer(StartTimerCommandAttributes t, long completedEventId, DateTimeOffset now)
    {
        var started = NewEvent(EventType.TimerStarted, now);
        started.TimerStartedEventAttributes = new TimerStartedEventAttributes
        {
            TimerId = t.TimerId,
            StartToFireTimeout = t.StartToFireTimeout,
            WorkflowTaskCompletedEventId = completedEventId,
        };
        Append(started);
        var alarm = NewTimer(started.TimerStartedEventAttributes, started.EventId, now);
        _alarms[t.TimerId] = alarm;
        Pending.UpsertAlarms.Add(t.TimerId);
        Pending.DeleteAlarms.Remove(t.TimerId);
        AddTimerTask(alarm);
    }

    /// <summary>Başlayan timer'ın kaydı (canlı yol ve reset'in yeniden kurması ortak kullanır).</summary>
    private static AlarmInfo NewTimer(TimerStartedEventAttributes started, long startedEventId, DateTimeOffset startedAt) => new()
    {
        TimerId = started.TimerId,
        StartedEventId = startedEventId,
        FireTime = Timestamp.FromDateTimeOffset(startedAt + started.StartToFireTimeout.ToTimeSpan()),
    };

    private void AddTimerTask(AlarmInfo alarm) =>
        AddAlarmTask(alarm.FireTime.ToDateTimeOffset(), NewAlarmRecord(r => r.Timer = new UserTimer { TimerId = alarm.TimerId, StartedEventId = alarm.StartedEventId }));

    /// <summary>
    /// Timer iptali. Timer turn çalışırken ateşlendiyse (TimerFired gelen kutusunda) Temporal gibi ateşleme olayı
    /// atılır ve iptal yazılır; SDK'nın gördüğü sıra (iptal) korunur.
    /// </summary>
    private void CancelTimer(string timerId, long completedEventId, DateTimeOffset now)
    {
        long startedEventId;
        if (_alarms.TryGetValue(timerId, out var alarm))
        {
            startedEventId = alarm.StartedEventId;
            RemoveAlarm(timerId);
            // Kuyruktaki alarm kaydı kalır; ateşlendiğinde StartedEventId tutmayacağı için yok sayılır.
        }
        else
        {
            var fired = TakeBufferedTimerFired(timerId)!; // doğrulama varlığını garanti eder
            startedEventId = fired.TimerFiredEventAttributes.StartedEventId;
        }
        var canceled = NewEvent(EventType.TimerCanceled, now);
        canceled.TimerCanceledEventAttributes = new TimerCanceledEventAttributes
        {
            TimerId = timerId,
            StartedEventId = startedEventId,
            WorkflowTaskCompletedEventId = completedEventId,
        };
        Append(canceled);
    }

    private void RemoveAlarm(string timerId)
    {
        _alarms.Remove(timerId);
        Pending.UpsertAlarms.Remove(timerId);
        Pending.DeleteAlarms.Add(timerId);
    }

    /// <summary>
    /// Geçmiş sınırı aşıldıysa çalıştırmayı sonlandırır (Temporal: enforceHistoryCountCheck, yazı öncesi). Zaman,
    /// bu işlemin son olayınınkidir: sınır ancak yeni olaylarla aşılır.
    /// </summary>
    private void EnforceHistoryLimit()
    {
        if (!IsRunning || PendingView.NewEvents.Count == 0)
        {
            return;
        }
        string? reason = NextEventId - 1 > _limits.MaxHistoryEvents ? "Workflow history count exceeds limit."
            : Info.HistorySizeBytes > _limits.MaxHistoryBytes ? "Workflow history size exceeds limit."
            : null;
        if (reason is not null)
        {
            var now = PendingView.NewEvents[^1].EventTime.ToDateTimeOffset();
            TerminateRun(reason, null, ServerIdentity, now, StartedTurnToForceClose(ServerIdentity, new Failure { Message = reason }));
        }
    }

    /// <summary>
    /// Çalıştırmayı sunucu tarafında sonlandırır. Başlamış bir turn varsa önce başarısız yazılır (yeniden zamanlanmaz);
    /// gelen kutusu journal'a boşaltılır, ardından WorkflowExecutionTerminated gelir (Temporal: TerminateWorkflow).
    /// </summary>
    private void TerminateRun(string reason, Payloads? details, string identity, DateTimeOffset now,
        (TurnInfo Turn, WorkflowTaskFailedCause Cause, string Identity, Failure? Failure)? failTurn)
    {
        EndTurnForClose(failTurn, now);
        var terminated = NewEvent(EventType.WorkflowExecutionTerminated, now);
        terminated.WorkflowExecutionTerminatedEventAttributes = new WorkflowExecutionTerminatedEventAttributes
        {
            Reason = reason,
            Details = details,
            Identity = identity,
        };
        Append(terminated);
        if (IsStandaloneActivity)
        {
            TerminateStandaloneStep(reason, now);
        }
        Close(WorkflowExecutionStatus.Terminated, now);
    }

    /// <summary>Sunucunun kapattığı run'ın son turn'ü başarısız yazılır (yeniden zamanlanmaz), gelen kutusu journal'a boşaltılır.</summary>
    private void EndTurnForClose((TurnInfo Turn, WorkflowTaskFailedCause Cause, string Identity, Failure? Failure)? failTurn, DateTimeOffset now)
    {
        if (failTurn is { } f)
        {
            Materialize(withTasks: false); // turn bu yazıda biter
            var failed = NewEvent(EventType.WorkflowTaskFailed, now);
            failed.WorkflowTaskFailedEventAttributes = new WorkflowTaskFailedEventAttributes
            {
                ScheduledEventId = f.Turn.ScheduledEventId,
                StartedEventId = f.Turn.StartedEventId,
                Cause = f.Cause,
                Failure = f.Failure,
                Identity = f.Identity,
            };
            Append(failed);
        }
        Info.Turn = null;
        DropSpeculative();
        FlushInbox();
    }

    /// <summary>Başlamış turn varsa, kapanıştan önce ForceCloseCommand ile başarısız yazılacak turn.</summary>
    private (TurnInfo, WorkflowTaskFailedCause, string, Failure?)? StartedTurnToForceClose(string identity, Failure? failure) =>
        Info.Turn is { StartedEventId: > 0 } started ? (started, WorkflowTaskFailedCause.ForceCloseCommand, identity, failure) : null;

    private bool TextWithinLimits(string reason, string identity) =>
        System.Text.Encoding.UTF8.GetByteCount(reason) <= _limits.MaxReasonBytes
        && System.Text.Encoding.UTF8.GetByteCount(identity) <= _limits.MaxIdentityBytes;

    /// <summary>Kabul edilen bir signal'ın geçmişe en fazla ekleyeceği olay: Signaled + turn'ün Scheduled, Started, Completed'ı.</summary>
    private const int SignalHistoryHeadroom = 4;

    /// <summary>Sunucunun kendi yazdığı olaylardaki kimlik (Temporal: consts.IdentityHistoryService).</summary>
    internal const string ServerIdentity = "history-service";

    private static long SizeOf(IMessage? payload) => payload?.CalculateSize() ?? 0;

    private bool TooLarge(IMessage? payload) => payload is not null && payload.CalculateSize() > _limits.MaxPayloadBytes;

    private static Failure ServerFailure(string message) => new()
    {
        Message = message,
        ServerFailureInfo = new ServerFailureInfo { NonRetryable = true },
    };

    /// <summary>
    /// Çalıştırmayı kapatır. Gelen kutusundaki olaylar atılır (kapanıştan sonraki olaylar journal'a yazılmaz);
    /// bekleyen step ve timer kayıtları kalır, alarmları ateşlendiğinde <see cref="FlowOpResult.Closed"/> alır.
    /// </summary>
    private void Close(WorkflowExecutionStatus status, DateTimeOffset now)
    {
        _closedNow = true;
        _catalogChanged = true;
        if (HasTurns) // activity ve schedule workflow kapanışı sayılmaz
        {
            Pending.Observations.Add(new FlowObservation(FlowObservationKind.WorkflowClosed, status,
                Total: Info.StartTime is { } start ? now - start.ToDateTimeOffset() : null));
        }
        Info.Status = (int)status;
        Info.CloseTime = Timestamp.FromDateTimeOffset(now);
        Info.Turn = null;
        DropSpeculative();
        DropNexusOperations();
        if (_inbox.Count > 0)
        {
            _clearInbox = true;
        }
        _inbox.Clear();
        _pending?.NewInbox.Clear();
        UpdateWaitReasons(now);
    }

    private void UpdateWaitReasons(DateTimeOffset now)
    {
        var reasons = WaitReason.None;
        if (IsRunning)
        {
            if (IsPaused)
            {
                reasons |= WaitReason.Paused;
            }
            if (Info.Turn is { StartedEventId: 0 } turn)
            {
                reasons |= turn.RetryAt is null ? WaitReason.WorkflowTaskInLane : WaitReason.RetryBackoff;
            }
            if (_unstartedSteps > 0)
            {
                reasons |= WaitReason.ActivityInLane;
            }
            if (_backoffSteps > 0)
            {
                reasons |= WaitReason.RetryBackoff;
            }
            if (_alarms.Count > 0)
            {
                reasons |= WaitReason.Timer;
            }
            if (_nexus is { Count: > 0 })
            {
                reasons |= WaitReason.ExternalCall;
            }
            if (Info.FirstTurnTime is not null)
            {
                reasons |= WaitReason.FirstTurnBackoff;
            }
            foreach (var link in _links.Values)
            {
                reasons |= link.Kind == LinkKind.Child ? WaitReason.ChildWorkflow : WaitReason.ExternalCall;
                if ((reasons & (WaitReason.ChildWorkflow | WaitReason.ExternalCall)) == (WaitReason.ChildWorkflow | WaitReason.ExternalCall))
                {
                    break;
                }
            }
        }
        if ((int)reasons != Info.WaitReasons)
        {
            Info.WaitReasons = (int)reasons;
            Info.WaitingSince = reasons == WaitReason.None ? null : Timestamp.FromDateTimeOffset(now);
        }
    }

    private HistoryEvent NewEvent(EventType type, DateTimeOffset at) => new()
    {
        EventType = type,
        EventTime = Timestamp.FromDateTimeOffset(at),
        Version = Info.LastWriteVersion,
    };

    private AlarmRecord NewAlarmRecord(Action<AlarmRecord> fill)
    {
        var record = new AlarmRecord { RealmId = Info.RealmId, FlowId = Info.FlowId, RunId = Info.RunId };
        fill(record);
        return record;
    }

    /// <summary>Saklama süresi bilinmezken (namespace listesi yüklenmedi) silme alarmının yeniden denetleneceği süre.</summary>
    public static readonly TimeSpan UnknownRetentionRecheck = TimeSpan.FromHours(1);

    /// <summary>Kapanan run'ın saklama süresi dolunca silinmesi (Temporal: kapanışta DeleteHistoryEventTask).</summary>
    private void AddRetentionAlarm()
    {
        // Silme istendiyse alarmı zaten kuruldu.
        if (_limits.Retention is not { } retentionOf || Info.CloseTime is not { } closed || Info.DeletionRequested)
        {
            return;
        }
        var at = retentionOf(FlowCodec.RefOf(Info).Realm) is { } retention
            ? closed.ToDateTimeOffset() + retention + RetentionJitterOf(Info.RunId, retention)
            : closed.ToDateTimeOffset() + UnknownRetentionRecheck;
        AddAlarmTask(at, NewAlarmRecord(r => r.Retention = new RetentionExpiry()));
    }

    /// <summary>Saklama silmesinin dağıtıldığı en uzun süre (Temporal: history.retentionTimerJitterDuration).</summary>
    public static readonly TimeSpan MaxRetentionJitter = TimeSpan.FromMinutes(30);

    /// <summary>
    /// Run'ın saklama silmesine eklenen pay: aynı anda kapanan çok sayıda run'ın (ör. toplu sonlandırma) silmeleri aynı ana
    /// yığılmasın. Run kimliğinden türetilir (her hesapta aynı); en çok <see cref="MaxRetentionJitter"/> ve saklama süresinin
    /// onda biri.
    /// </summary>
    public static TimeSpan RetentionJitterOf(string runId, TimeSpan retention)
    {
        ArgumentNullException.ThrowIfNull(runId);
        long max = Math.Min(MaxRetentionJitter.Ticks, retention.Ticks / 10);
        if (max <= 0)
        {
            return TimeSpan.Zero;
        }
        uint hash = 2166136261; // FNV-1a: süreçten bağımsız
        foreach (char c in runId)
        {
            hash = (hash ^ c) * 16777619;
        }
        return TimeSpan.FromTicks((long)(hash / (double)uint.MaxValue * max));
    }

    /// <summary>
    /// Run silinmek istendi (Temporal: DeleteWorkflowExecution): çalışıyorsa önce sonlandırılır (neden ve kimlik Temporal'daki
    /// gibi), sonra hemen ateşlenen bir silme alarmı kurulur; silme alarm işleyicisinde, kapanış işlerinden sonra yapılır.
    /// </summary>
    public FlowOpResult RequestDeletion(DateTimeOffset now)
    {
        Info.DeletionRequested = true;
        if (IsRunning)
        {
            TerminateRun("Delete workflow execution", null, ServerIdentity, now, StartedTurnToForceClose(ServerIdentity, failure: null));
        }
        AddAlarmTask(now, NewAlarmRecord(r => r.Retention = new RetentionExpiry { Requested = true }));
        return FlowOpResult.Ok;
    }

    /// <summary>Silme ertelendi (kapanış işleri sürüyor ya da saklama süresi dolmadı): <paramref name="at"/>'te yeniden denenir.</summary>
    public FlowOpResult PostponeDeletion(DateTimeOffset at, bool requested)
    {
        AddAlarmTask(at, NewAlarmRecord(r => r.Retention = new RetentionExpiry { Requested = requested }));
        return FlowOpResult.Ok;
    }

    private void AddDispatchTask(DateTimeOffset now, DispatchRecord record)
    {
        record.Facts = HoldFacts(); // her yazıda güncel: iptal istendiyse kurallar uygulanmaz
        Pending.Tasks.Add(new PendingTask(CellQueueKind.Dispatch, now, record));
    }

    private void AddAlarmTask(DateTimeOffset fireAt, AlarmRecord record)
    {
        if (Rules.HoldGate.Defers(record))
        {
            record.Facts = HoldFacts(); // yalnızca ertelenebilen türlerde (kayıt büyümesin)
        }
        Pending.Tasks.Add(new PendingTask(CellQueueKind.Alarm, fireAt, record));
    }
}
