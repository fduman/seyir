using System.Globalization;
using Seyir.Protocol.Node;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Relay'in hedef flow'a ulaşma yolu (Temporal: history client). Hedef cell bu düğümdeyse yerel motor, değilse sahibine
/// iç RPC; iki yol da hedefte <see cref="RelayTarget.ApplyAsync"/>'i çalıştırır.
/// </summary>
public interface IRelayTransport
{
    /// <summary>
    /// Kalıcı sonucu döner. Hedefe şu an ulaşılamıyorsa (sahip bilinmiyor, cell devrediliyor, düğüm yanıt vermiyor)
    /// <see cref="RelayUnavailableException"/>: iş ertelenip yeniden denenir, istek kimliği tekrarı engeller.
    /// </summary>
    ValueTask<DeliverResponse> DeliverAsync(Delivery delivery, CancellationToken ct);
}

/// <summary>Hedef flow'a şu an ulaşılamıyor; geçici, yeniden denenir (park sayacına girmez).</summary>
public sealed class RelayUnavailableException(string message, Exception? inner = null) : Exception(message, inner);

/// <summary>
/// Teslimin hedef cell'de uygulanması (Temporal: history SignalWorkflowExecution, RequestCancelWorkflowExecution,
/// TerminateWorkflowExecution, StartWorkflowExecution ve RecordChildExecutionCompleted'ın iç yolları). Kimlik "history-service"tir.
/// - Signal: aynı istek kimliği daha önce kabul edildiyse teslim edildi sayılır (hedef sonradan kapanmış olsa bile);
///   kapanmış ya da bulunamayan hedef "bulunamadı"; signal sınırı dolmuşsa kalıcı ret.
/// - İptal ve sonlandırma: kapanmış hedefte iş yapılmaz, Temporal'daki gibi başarılı sayılır.
/// - child_workflow_only: hedef gönderenin child'ı değilse "bulunamadı"; first_run_id doluysa hedef o zincirin run'ı olmalı.
/// - Child başlatma: aynı ID'yle çalışan (ya da politika gereği yeniden kullanılamayan) workflow varsa "zaten başladı".
/// - Child kapanışı: ebeveyn kapanmışsa ya da child'ı artık beklemiyorsa "bulunamadı" (bildirim atılır).
/// - Nexus işleminin sonucu: işlem o run'da ya da güncel run'da aynı istek kimliğiyle beklenmiyorsa "bulunamadı".
/// Run ID'siz teslim güncel run'a gider. Hedef başlatan olaydan sonra continue-as-new yaptıysa signal'ın tekilleştirmesi
/// önceki run'ların kimliklerine de bakar (Temporal'da tekilleştirme run başınadır, tekrar yeni run'a yazılabilir).
/// </summary>
public static class RelayTarget
{
    public static async ValueTask<DeliverResponse> ApplyAsync(FlowEngine engine, Delivery delivery, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(delivery);
        var realm = new RealmId(Guid.ParseExact(delivery.RealmId, "N"));
        if (delivery.WorkCase == Delivery.WorkOneofCase.Start)
        {
            return await StartChildAsync(engine, realm, delivery, ct);
        }
        if (delivery.WorkCase == Delivery.WorkOneofCase.ScheduledStart)
        {
            return await StartScheduledAsync(engine, realm, delivery, ct);
        }
        if (delivery.WorkCase == Delivery.WorkOneofCase.VerifyChild)
        {
            return await VerifyChildAsync(engine, realm, delivery, ct);
        }
        if (delivery.WorkCase == Delivery.WorkOneofCase.NexusCompletion)
        {
            return await CompleteNexusAsync(engine, realm, delivery, ct);
        }

        bool Guard(FlowMachine m, out FlowOpResult refused)
        {
            refused = !m.IsRunning ? FlowOpResult.Closed
                : (delivery.FirstRunId.Length > 0 && m.FirstRunId != delivery.FirstRunId) || (delivery.ChildWorkflowOnly && !m.IsChildOf(delivery.Source, delivery.SourceOriginalRunId))
                    ? FlowOpResult.Stale
                    : FlowOpResult.Ok;
            return refused == FlowOpResult.Ok;
        }

        // Güncel run başlatan olaydan sonra başladıysa (hedef arada continue-as-new yaptı) signal önceki run'a teslim
        // edilmiş olabilir: kimlik orada aranır. Yalnızca o durumda; aksi halde ek okuma yok.
        // Tarama güncel run'dan (lookFrom) geriye yapılır; doğrulanan run'da tekrar taranmaz. Tarama ile yazı arasında hedef
        // yeniden continue-as-new yaparsa yeni güncel run için tarama tekrarlanır.
        string? lookBack = null;
        string? lookFrom = null;
        string? verified = null;
        FlowOpResult Op(FlowMachine m, DateTimeOffset now)
        {
            if (delivery.WorkCase == Delivery.WorkOneofCase.Signal && m.IsSignalAccepted(delivery.RequestId))
            {
                return FlowOpResult.Ok; // teslim edilmiş signal'ın tekrarı
            }
            if (string.IsNullOrEmpty(delivery.RunId) && m.Info.RunId != verified && StartedAfterSource(m.Info, delivery))
            {
                lookBack = m.Info.PreviousRunId;
                lookFrom = m.Info.RunId;
                return FlowOpResult.Stale; // yazı yok; önceki run'lara bakılıp yeniden denenir
            }
            if (!Guard(m, out var refused))
            {
                return refused;
            }
            return delivery.WorkCase switch
            {
                Delivery.WorkOneofCase.Signal => m.Signal(delivery.Signal.Name, delivery.Signal.Input, delivery.Signal.Header,
                    FlowMachine.ServerIdentity, delivery.RequestId, now, delivery.Source),
                // Schedule'ın CancelOther/TerminateOther'ı (Temporal: düz RequestCancel/Terminate, scheduler kimliğiyle; dış
                // kaynak alanları yazılmaz).
                Delivery.WorkOneofCase.Cancel when IsScheduleSource(delivery) => m.RequestCancel(delivery.Cancel.Reason, SchedulerIdentity(delivery), now),
                Delivery.WorkOneofCase.Cancel => m.RequestCancel(delivery.Cancel.Reason, FlowMachine.ServerIdentity, now,
                    delivery.SourceInitiatedEventId, delivery.Source),
                Delivery.WorkOneofCase.Terminate => m.Terminate(delivery.Terminate.Reason, null,
                    IsScheduleSource(delivery) ? SchedulerIdentity(delivery) : FlowMachine.ServerIdentity, now),
                Delivery.WorkOneofCase.ChildClosed => m.RecordChildClosed(delivery.ChildClosed.InitiatedEventId, delivery.Source,
                    delivery.ChildClosed.ChildFirstRunId, delivery.ChildClosed.CloseEvent, now),
                // Eski sürüm göndericilerin kimlik silme isteği yok sayılır: kimlik run boyunca tekilleştirmeye yarar.
                Delivery.WorkOneofCase.ForgetSignal => FlowOpResult.Ok,
                Delivery.WorkOneofCase.WatchedClosed => m.RecordWatchedClosed(delivery.WatchedClosed.Key, delivery.Source,
                    delivery.WatchedClosed.FirstRunId, delivery.WatchedClosed.CloseEvent, now),
                _ => FlowOpResult.Invalid,
            };
        }

        var result = string.IsNullOrEmpty(delivery.RunId)
            ? await engine.UpdateCurrentAsync(realm, delivery.FlowId, Op, ct)
            : await engine.UpdateAsync(new FlowRef(realm, delivery.FlowId, Guid.Parse(delivery.RunId, CultureInfo.InvariantCulture)), Op, ct);
        for (int attempt = 0; lookBack is { } previous; attempt++)
        {
            if (attempt == MaxLookBackAttempts)
            {
                // Hedef her taramada yeniden continue-as-new yaptı: geçici, teslim geri çekilip yeniden denenir.
                throw new RelayUnavailableException($"Delivery to {delivery.FlowId} is not possible yet: its run keeps changing.");
            }
            lookBack = null;
            if (await AcceptedByEarlierRunAsync(engine, realm, delivery, previous, ct))
            {
                return new DeliverResponse { Outcome = DeliverOutcome.Delivered };
            }
            verified = lookFrom;
            result = await engine.UpdateCurrentAsync(realm, delivery.FlowId, Op, ct);
        }
        if (delivery.WorkCase == Delivery.WorkOneofCase.ChildClosed && result.Status is FlowCallStatus.Closed or FlowCallStatus.NotFound
            && delivery.ChildClosed.ParentOriginalRunId is { Length: > 0 } lineage && !string.IsNullOrEmpty(delivery.RunId))
        {
            // Ebeveyn run'ı kapanmış ya da yok: reset'lendiyse yerine gelen run aynı soydandır ve child'ı devralmıştır
            // (Temporal: ResetRunId zinciri; burada kod yorumundaki alternatif, güncel run'ın soyu). Child kaydı orada denetlenir.
            var redirected = await engine.UpdateCurrentAsync(realm, delivery.FlowId,
                // Yalnızca reset noktasından önce başlatılmış child: o olay iki run'da aynıdır. Sonrasında aynı kimlikli olay
                // yeni run'ın kendi başlatmasıdır, eski child'ın kapanışı ona yazılmamalı.
                (m, now) => m.Info.RunId != delivery.RunId && m.OriginalRunId == lineage && delivery.ChildClosed.InitiatedEventId < m.Info.ResetPointEventId
                    ? Op(m, now) : FlowOpResult.Stale, ct);
            if (redirected.Status is not (FlowCallStatus.Stale or FlowCallStatus.NotFound or FlowCallStatus.Closed))
            {
                result = redirected;
            }
        }

        bool isSignal = delivery.WorkCase == Delivery.WorkOneofCase.Signal;
        var outcome = result.Status switch
        {
            FlowCallStatus.Ok => DeliverOutcome.Delivered,
            // Kapanmış hedef: signal ve child kapanışı "bulunamadı"; iptal ve sonlandırmanın yapacağı bir şey kalmadı.
            FlowCallStatus.Closed => isSignal || delivery.WorkCase is Delivery.WorkOneofCase.ChildClosed or Delivery.WorkOneofCase.WatchedClosed
                ? DeliverOutcome.NotFound : DeliverOutcome.Delivered,
            FlowCallStatus.NotFound or FlowCallStatus.Stale => DeliverOutcome.NotFound,
            FlowCallStatus.Invalid when isSignal => DeliverOutcome.SignalLimitExceeded, // Temporal: InvalidArgument -> SignalCountLimitExceeded
            FlowCallStatus.Invalid => DeliverOutcome.NotFound, // düğümler arası farklı sınırlar: yeniden denemek düzeltmez
            // Geçici: gelen kutusu dolu, cell el değiştirdi, yazı çakıştı.
            FlowCallStatus.LimitExceeded or FlowCallStatus.CellLost or FlowCallStatus.Conflict =>
                throw new RelayUnavailableException($"Delivery to {delivery.FlowId} is not possible yet: {result.Status}."),
            _ => throw new InvalidOperationException($"Delivery to {delivery.FlowId} failed: {result.Status}."),
        };
        return new DeliverResponse { Outcome = outcome };
    }

    /// <summary>
    /// Eşzamansız Nexus işleminin sonucu çağırana. İşlemin run'ı kapanmış, silinmiş ya da işlemi artık taşımıyorsa bir kez de
    /// güncel run'a bakılır: reset işlemi aynı istek kimliğiyle yeni run'a taşır (Temporal: run ID'siz ikinci deneme). İstek
    /// kimliği tutmuyorsa bakılmaz. İşlem bulunamadıysa sonucu bekleyen yoktur.
    /// </summary>
    private static async ValueTask<DeliverResponse> CompleteNexusAsync(FlowEngine engine, RealmId realm, Delivery delivery, CancellationToken ct)
    {
        if (delivery.NexusCompletion.OutcomeCase == DeliverNexusCompletion.OutcomeOneofCase.None)
        {
            // Daha yeni bir düğümün sonuç türü: "bulunamadı" denseydi sonuç kalıcı olarak kaybolurdu.
            throw new RelayUnavailableException($"Nexus completion for {delivery.FlowId} has an outcome unknown to this node.");
        }
        FlowOpResult Op(FlowMachine m, DateTimeOffset now) => m.CompleteNexusOperation(delivery.NexusCompletion, delivery.RequestId, now);

        var result = await engine.UpdateAsync(new FlowRef(realm, delivery.FlowId, Guid.Parse(delivery.RunId, CultureInfo.InvariantCulture)), Op, ct);
        if (result.Status is FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Stale)
        {
            result = await engine.UpdateCurrentAsync(realm, delivery.FlowId,
                (m, now) => m.Info.RunId == delivery.RunId ? FlowOpResult.Stale : Op(m, now), ct);
        }
        return new DeliverResponse
        {
            Outcome = result.Status switch
            {
                FlowCallStatus.Ok => DeliverOutcome.Delivered,
                FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Stale or FlowCallStatus.Invalid => DeliverOutcome.NotFound,
                FlowCallStatus.LimitExceeded or FlowCallStatus.CellLost or FlowCallStatus.Conflict =>
                    throw new RelayUnavailableException($"Nexus completion for {delivery.FlowId} is not possible yet: {result.Status}."),
                _ => throw new InvalidOperationException($"Nexus completion for {delivery.FlowId} failed: {result.Status}."),
            },
        };
    }

    private static bool IsScheduleSource(Delivery delivery) => delivery.Source is { } s && FlowMachine.IsScheduleFlowId(s.WorkflowId);

    /// <summary>Temporal'ın scheduler kimliği: temporal-scheduler-&lt;namespace&gt;-&lt;schedule id&gt;.</summary>
    private static string SchedulerIdentity(Delivery delivery) =>
        $"temporal-scheduler-{delivery.SourceRealmName}-{FlowMachine.ScheduleIdOf(delivery.Source.WorkflowId)}";

    /// <summary>
    /// Schedule'ın workflow'unu başlatır (Temporal: scheduler'ın StartWorkflowExecution'ı, tamamlanma callback'iyle): parent
    /// yok, zincir bitince kapanış schedule'a bildirilir (anahtar: başlatmanın istek kimliği). Çakışma politikası Fail;
    /// yeniden denenen başlatma aynı run'ı döner.
    /// </summary>
    private static async ValueTask<DeliverResponse> StartScheduledAsync(FlowEngine engine, RealmId realm, Delivery delivery, CancellationToken ct)
    {
        var start = delivery.ScheduledStart;
        var a = start.Attributes;
        static TimeSpan? Positive(Google.Protobuf.WellKnownTypes.Duration? d) =>
            d is not null && d.ToTimeSpan() is var t && t > TimeSpan.Zero ? t : null;
        var watcher = new CloseWatcher
        {
            RealmId = delivery.SourceRealmId, FlowId = delivery.Source.WorkflowId, RunId = delivery.Source.RunId, Key = delivery.RequestId,
        };
        var request = new FlowStartRequest(realm, a.WorkflowId, delivery.RequestId, a.WorkflowType.Name, a.TaskQueue.Name, a.Input,
            Positive(a.WorkflowRunTimeout), Positive(a.WorkflowTaskTimeout) ?? TimeSpan.Zero,
            SchedulerIdentity(delivery), a.Header)
        {
            ExecutionTimeout = Positive(a.WorkflowExecutionTimeout),
            Memo = a.Memo is { Fields.Count: > 0 } ? a.Memo : null,
            SearchAttributes = a.SearchAttributes is { IndexedFields.Count: > 0 } ? a.SearchAttributes : null,
            RetryPolicy = a.RetryPolicy,
            CronSchedule = string.IsNullOrEmpty(a.CronSchedule) ? null : a.CronSchedule,
            ReusePolicy = a.WorkflowIdReusePolicy,
            ConflictPolicy = WorkflowIdConflictPolicy.Fail,
            RealmName = a.Namespace,
            UserMetadata = start.UserMetadata,
            Priority = a.Priority,
            Watcher = watcher,
            LastCompletionResult = start.LastCompletionResult,
            ContinuedFailure = start.ContinuedFailure,
        };
        var result = await engine.StartAsync(request, ct);
        if (result.Status is FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected
            && await engine.ReadAsync(new FlowRef(realm, a.WorkflowId, result.RunId), m =>
                m.Info.CloseWatcher is { } w && w.FlowId == watcher.FlowId && w.Key == watcher.Key ? m.FirstRunId : null, ct) is { } firstRun)
        {
            return new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = firstRun }; // bu başlatmanın kendisi
        }
        return result.Status switch
        {
            FlowCallStatus.Ok => new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = result.RunId.ToString() },
            FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected => new DeliverResponse { Outcome = DeliverOutcome.AlreadyStarted },
            FlowCallStatus.Blocked => new DeliverResponse { Outcome = DeliverOutcome.Blocked, BlockedBy = result.BlockedBy ?? "" },
            FlowCallStatus.LimitExceeded or FlowCallStatus.CellLost or FlowCallStatus.Conflict =>
                throw new RelayUnavailableException($"Scheduled workflow {a.WorkflowId} cannot be started yet: {result.Status}."),
            // Kalıcı hata (geçersiz istek, ad alanı yok): başlatma atlanır, schedule'ın çalışanlar listesi tıkanmaz.
            _ => new DeliverResponse { Outcome = DeliverOutcome.NotFound },
        };
    }

    /// <summary>Signal'ın başlatan olayıyla run'ın başlangıcı arasında bu kadar saat kayması varsayılır.</summary>
    internal static readonly TimeSpan ClockSkew = TimeSpan.FromSeconds(10);

    /// <summary>Geç signal için en fazla bu kadar önceki run'a bakılır.</summary>
    internal const int MaxLookBackRuns = 8;

    /// <summary>Tarama sırasında güncel run değişirse en fazla bu kadar yeniden taranır.</summary>
    private const int MaxLookBackAttempts = 3;

    private static bool StartedAfterSource(FlowInfo info, Delivery delivery) =>
        delivery.WorkCase == Delivery.WorkOneofCase.Signal && delivery.SourceEventTime is { } sent && info.PreviousRunId.Length > 0
        && info.StartTime is { } start && start.ToDateTimeOffset() > sent.ToDateTimeOffset() - ClockSkew;

    /// <summary>
    /// Kimliği zincirin önceki run'larında arar: başlatan olaydan (kayma payıyla) önce başlamış ilk run'a kadar, o dahil.
    /// Teslim, başlatan olaydan sonra o an güncel olan bir run'a yapılmıştır; o run ya bu aralıktadır ya da olaydan önce
    /// başlamış son run'dır.
    /// </summary>
    private static async ValueTask<bool> AcceptedByEarlierRunAsync(FlowEngine engine, RealmId realm, Delivery delivery, string runId,
        CancellationToken ct)
    {
        for (int hop = 0; hop < MaxLookBackRuns && Guid.TryParse(runId, CultureInfo.InvariantCulture, out var id); hop++)
        {
            var state = await engine.ReadAsync(new FlowRef(realm, delivery.FlowId, id),
                m => (Accepted: m.IsSignalAccepted(delivery.RequestId), Earlier: StartedAfterSource(m.Info, delivery), m.Info.PreviousRunId), ct);
            if (state.Accepted)
            {
                return true;
            }
            if (!state.Earlier)
            {
                return false;
            }
            runId = state.PreviousRunId;
        }
        return false;
    }

    /// <summary>
    /// Child'ı başlatır (Temporal: StartWorkflowExecution, ParentExecutionInfo ile; çakışma politikası Fail). İstek kimliği
    /// ebeveynin kaydından gelir: yeniden denenen başlatma aynı run'ı döner.
    /// </summary>
    private static async ValueTask<DeliverResponse> StartChildAsync(FlowEngine engine, RealmId realm, Delivery delivery, CancellationToken ct)
    {
        var a = delivery.Start.Attributes;
        static TimeSpan? Positive(Google.Protobuf.WellKnownTypes.Duration? d) =>
            d is not null && d.ToTimeSpan() is var t && t > TimeSpan.Zero ? t : null;
        string realmName = a.Namespace;
        // Temporal: eski TerminateIfRunning = çakışmada TerminateExisting + kapanmışta AllowDuplicate.
        var reuse = a.WorkflowIdReusePolicy;
        var conflict = WorkflowIdConflictPolicy.Fail;
#pragma warning disable CS0612 // eski değer, SDK'lar hâlâ gönderebilir
        bool terminateIfRunning = reuse == WorkflowIdReusePolicy.TerminateIfRunning;
#pragma warning restore CS0612
        if (terminateIfRunning)
        {
            reuse = WorkflowIdReusePolicy.AllowDuplicate;
            conflict = WorkflowIdConflictPolicy.TerminateExisting;
        }
        var request = new FlowStartRequest(realm, a.WorkflowId, delivery.RequestId, a.WorkflowType.Name, a.TaskQueue.Name, a.Input,
            Positive(a.WorkflowRunTimeout), Positive(a.WorkflowTaskTimeout) ?? TimeSpan.Zero,
            FlowMachine.ServerIdentity, a.Header)
        {
            ExecutionTimeout = Positive(a.WorkflowExecutionTimeout),
            Memo = a.Memo is { Fields.Count: > 0 } ? a.Memo : null,
            SearchAttributes = a.SearchAttributes is { IndexedFields.Count: > 0 } ? a.SearchAttributes : null,
            RetryPolicy = a.RetryPolicy,
            CronSchedule = string.IsNullOrEmpty(a.CronSchedule) ? null : a.CronSchedule,
            ReusePolicy = reuse,
            ConflictPolicy = conflict,
            FromTerminateIfRunning = terminateIfRunning,
            RealmName = realmName,
            Parent = new FlowParent(delivery.SourceRealmId, delivery.SourceRealmName, delivery.Source.WorkflowId, delivery.Source.RunId,
                delivery.SourceInitiatedEventId,
                string.IsNullOrEmpty(delivery.SourceRootWorkflowId) ? null : delivery.SourceRootWorkflowId,
                string.IsNullOrEmpty(delivery.SourceRootWorkflowId) ? null : delivery.SourceRootRunId,
                string.IsNullOrEmpty(delivery.SourceOriginalRunId) ? null : delivery.SourceOriginalRunId),
            UserMetadata = delivery.Start.UserMetadata,
            Priority = Priorities.Merge(delivery.Start.ParentPriority, a.Priority),
        };
        var existing = await engine.GetCurrentAsync(realm, a.WorkflowId, ct);
        if (existing is not null
            && await engine.ReadAsync(new FlowRef(realm, a.WorkflowId, existing.RunId), m =>
                m.IsChildOf(delivery.Source, delivery.Start.Reconnect ? delivery.SourceOriginalRunId : null)
                && m.Info.ParentInitiatedEventId == delivery.SourceInitiatedEventId ? m.FirstRunId : null, ct) is { } reconnected)
        {
            // Güncel run bu başlatmanın zinciri (kapanmış olsa da): yeni child başlatılmaz, ona bağlanılır. Durumlar:
            // - yanıtı kaybolan ya da kira kaybını geç fark eden eski sahibin geç teslimi; zincir arada ardıl run'la
            //   kapandıysa istek kimliği eşleşmez ve yeniden kullanım politikası izin verirse ikinci bir child başlardı;
            // - reset'lenen ebeveynin aynı olayla başlattığı child (Temporal: verifyChildWorkflow); kapanışı yeni run'a
            //   ayrıca ulaşır.
            return new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = reconnected };
        }
        // Yokluğu az önce okunduysa yeniden sorulmaz (child başlatmanın olağan yolu).
        var result = existing is null ? await engine.StartAbsentAsync(request, ct) : await engine.StartAsync(request, ct);
        if (result.Status is FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected
            && await engine.ReadAsync(new FlowRef(realm, a.WorkflowId, result.RunId), m =>
                m.IsChildOf(delivery.Source, delivery.Start.Reconnect ? delivery.SourceOriginalRunId : null)
                && m.Info.ParentInitiatedEventId == delivery.SourceInitiatedEventId ? m.FirstRunId : null, ct) is { } firstRun)
        {
            // Bu başlatmanın kendisi (yanıtı kayboldu; child arada continue-as-new yaptı ya da kapandı) ya da reset'lenen
            // ebeveynin aynı olayla başlattığı child (Temporal: verifyChildWorkflow): zincirin ilk run'ı, ona bağlanılır.
            return new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = firstRun };
        }
        return result.Status switch
        {
            FlowCallStatus.Ok => new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = result.RunId.ToString() },
            FlowCallStatus.AlreadyRunning or FlowCallStatus.ReuseRejected => new DeliverResponse { Outcome = DeliverOutcome.AlreadyStarted },
            FlowCallStatus.LimitExceeded or FlowCallStatus.CellLost or FlowCallStatus.Conflict =>
                throw new RelayUnavailableException($"Child {a.WorkflowId} cannot be started yet: {result.Status}."),
            _ => throw new InvalidOperationException($"Child {a.WorkflowId} could not be started: {result.Status}."),
        };
    }

    /// <summary>
    /// Reset run'ının devraldığı child zincirinin (ilk run'ı) durumu: güncel run o zincirdense ve kapandıysa kapanış olayı
    /// döner; çalışıyorsa boş. Zincir artık güncel değilse (ID yeniden kullanıldı ya da silindi) bulunamadı.
    /// </summary>
    private static async ValueTask<DeliverResponse> VerifyChildAsync(FlowEngine engine, RealmId realm, Delivery delivery, CancellationToken ct)
    {
        if (await engine.GetCurrentAsync(realm, delivery.FlowId, ct) is not { } current)
        {
            return new DeliverResponse { Outcome = DeliverOutcome.NotFound };
        }
        var flow = new FlowRef(realm, delivery.FlowId, current.RunId);
        var state = await engine.ReadAsync(flow, m => (m.FirstRunId, m.IsRunning, LastNode: m.Info.LastJournalNodeId), ct);
        if (state.FirstRunId != delivery.VerifyChild.FirstRunId)
        {
            return new DeliverResponse { Outcome = DeliverOutcome.NotFound };
        }
        if (state.IsRunning)
        {
            return new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = current.RunId.ToString() };
        }
        var events = await engine.ReadHistoryAsync(flow, state.LastNode, ct); // kapanış son yazının düğümünde
        return events is { Count: > 0 } && events[^1] is { } close && IsCloseEvent(close)
            ? new DeliverResponse { Outcome = DeliverOutcome.Delivered, RunId = current.RunId.ToString(), CloseEvent = close }
            : new DeliverResponse { Outcome = DeliverOutcome.NotFound };
    }

    private static bool IsCloseEvent(Temporalio.Api.History.V1.HistoryEvent e) => e.AttributesCase is
        Temporalio.Api.History.V1.HistoryEvent.AttributesOneofCase.WorkflowExecutionCompletedEventAttributes
        or Temporalio.Api.History.V1.HistoryEvent.AttributesOneofCase.WorkflowExecutionFailedEventAttributes
        or Temporalio.Api.History.V1.HistoryEvent.AttributesOneofCase.WorkflowExecutionCanceledEventAttributes
        or Temporalio.Api.History.V1.HistoryEvent.AttributesOneofCase.WorkflowExecutionTimedOutEventAttributes
        or Temporalio.Api.History.V1.HistoryEvent.AttributesOneofCase.WorkflowExecutionTerminatedEventAttributes;
}
