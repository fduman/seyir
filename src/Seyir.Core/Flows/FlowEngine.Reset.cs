using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Reset isteği (Temporal: ResetWorkflowExecution). <see cref="BaseRunId"/> verilmemişse güncel run. <see cref="FinishEventId"/>:
/// base'in bir turn sonu olayı (WorkflowTaskCompleted, Failed, TimedOut); yeni run bu olaydan önceki geçmişi paylaşır.
/// <see cref="ReapplySignals"/>: base'in bu noktadan sonraki signal'ları yeni run'a yeniden uygulanır.
/// <see cref="ReapplyUpdates"/>: base'in bu noktadan sonra kabul ettiği ya da geçmişe yazdığı update'ler yeni run'a
/// UpdateAdmitted olarak yazılır (Temporal: RESET_REAPPLY_EXCLUDE_TYPE_UPDATE hariç tutmazsa).
/// <see cref="ReapplyNexus"/>: yeni run'ın devraldığı Nexus işlemlerinin base'de bu noktadan sonra gelen sonuçları yeni run'a
/// yazılır (Temporal: RESET_REAPPLY_EXCLUDE_TYPE_NEXUS); yazılmazsa işlem aynı istek kimliğiyle yeniden çağrılır.
/// </summary>
public sealed record FlowResetRequest(RealmId Realm, string FlowId, Guid? BaseRunId, long FinishEventId, string Reason, string RequestId,
    bool ReapplySignals = true, bool ReapplyUpdates = true, bool ReapplyNexus = true);

/// <summary><see cref="RunId"/>: yeni (ya da tekrarlanan istekte önceki) run. <see cref="Error"/>: reddin nedeni.</summary>
public readonly record struct FlowResetResult(FlowCallStatus Status, Guid RunId = default, string? Error = null);

public sealed partial class FlowEngine
{
    private sealed record ResetBase(FlowInfo Info, long NextEventId, long LastTxnId);

    /// <summary>Signal'ları yeniden uygulanan continue-as-new zincirinin en çok kaç run ilerisi okunur.</summary>
    private const int MaxReapplyChain = 100;

    /// <summary>
    /// Base run'ı R'ye (<see cref="FlowResetRequest.FinishEventId"/>) reset'ler (Temporal: workflowResetter): yeni run base'in
    /// journal dalından R'de çatallanır (olaylar kopyalanmaz), durumu [1, R)'den yeniden kurulur, R'deki turn ResetWorkflow
    /// ile başarısız yazılır, signal'lar yeniden uygulanır ve yeni turn zamanlanır. Güncel run çalışıyorsa sonlandırılır;
    /// ikisi tek yazıda: yeni run current olur. Aynı istek kimliğinin tekrarı yeni run'ı döner.
    /// </summary>
    public async ValueTask<FlowResetResult> ResetAsync(FlowResetRequest request, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(request);
        // Uç nokta boş kimliği reddeder (Temporal); iç çağıranlar için tekrar engellemesiz yeni kimlik.
        string requestId = string.IsNullOrEmpty(request.RequestId) ? Guid.CreateVersion7().ToString() : request.RequestId;
        long finish = request.FinishEventId;
        if (System.Text.Encoding.UTF8.GetByteCount(request.Reason) > _options.MachineLimits.MaxReasonBytes)
        {
            return new FlowResetResult(FlowCallStatus.Invalid, Error: "Reason exceeds size limit.");
        }
        Guid? fixedBase = request.BaseRunId; // verilmediyse ilk turda güncel run'a sabitlenir (yeniden denemede kaymasın)
        Guid? attemptedTree = null; // yazılamamış denemelerin düğümleri tabanın ağacındadır
        for (int attempt = 0; attempt <= _options.MaxConditionRetries; attempt++)
        {
            var current = await _flows.GetCurrentAsync(_cell.Cell, request.Realm, request.FlowId, ct);
            if (current is null)
            {
                return new FlowResetResult(FlowCallStatus.NotFound);
            }
            if (current.CreateRequestId == requestId)
            {
                return new FlowResetResult(FlowCallStatus.Ok, current.RunId); // tekrar (Temporal: CreateRequestId ile)
            }
            var baseRun = fixedBase ??= current.RunId;
            bool baseIsCurrent = baseRun == current.RunId;
            var snapshot = await ReadAsync(new FlowRef(request.Realm, request.FlowId, baseRun),
                m => new ResetBase(m.Info.Clone(), m.NextEventId, m.Info.LastJournalTxnId), ct);
            if (snapshot is null)
            {
                if (attemptedTree is { } tree)
                {
                    // Taban deneme sırasında silindi: yazılamamış dalların düğümleri, ağacı kullanan run kalmadıysa silinir.
                    await PurgeJournalTreeAsync(tree, ct);
                }
                return new FlowResetResult(FlowCallStatus.NotFound);
            }
            if (finish <= 1 || finish >= snapshot.NextEventId)
            {
                return new FlowResetResult(FlowCallStatus.Invalid, Error: "Workflow task finish ID must be > 1 && <= workflow last event ID.");
            }

            // Kilit dışında okunur: base'in [1, NextEventId) aralığı commit edilmiş ve değişmez. Base güncel run'sa işlem
            // içinde aynı uçta olduğu doğrulanır (araya yazı girdiyse yeniden).
            var location = JournalLocation.Of(snapshot.Info);
            List<JournalNode> nodes;
            long anchor;
            try
            {
                var read = await JournalReader.ReadNodesAsync(_journal, _cell.Cell, location, finish, ct);
                (nodes, anchor) = (read.Nodes, read.LastTxnId ?? 0);
            }
            catch (ResetRefusedException ex)
            {
                return new FlowResetResult(FlowCallStatus.Invalid, Error: ex.Message);
            }
            // Yeniden uygulanacak signal'lar: base'in R'den sonrası ve continue-as-new zinciri boyunca sonraki run'ların
            // hepsi, güncel run'a kadar (Temporal: reapplyContinueAsNewWorkflowEvents).
            var after = new List<HistoryEvent>();
            long currentNext = baseIsCurrent ? snapshot.NextEventId : -1; // zincir güncel run'a ulaştıysa onun ucu
            bool chain = request.ReapplySignals || request.ReapplyUpdates;
            if (!chain && snapshot.NextEventId > finish)
            {
                // Devralınan child'ların ve Nexus işlemlerinin base'deki olayları her durumda (yeni run'ın kaydıyla eşleşenler uygulanır).
                after.AddRange((await JournalReader.ReadAsync(_journal, _cell.Cell, location, finish, snapshot.NextEventId, ct))
                    .Where(e => FromBase(request, e) || FlowMachine.IsOptionsUpdated(e)));
            }
            if (chain)
            {
                var runInfo = snapshot.Info;
                long from = finish, to = snapshot.NextEventId;
                for (int hop = 0; ; hop++)
                {
                    var events = await JournalReader.ReadAsync(_journal, _cell.Cell, JournalLocation.Of(runInfo), from, to, ct);
                    // Child ve Nexus olayları yalnızca base'den: sonraki run'ların başlatan olay kimlikleri yeni run'ınkilerle çakışabilir.
                    after.AddRange(events.Where(e => Reapplied(request, e) || (hop == 0 && FromBase(request, e))));
                    if (Guid.Parse(runInfo.RunId) == current.RunId || hop >= MaxReapplyChain
                        || events.LastOrDefault()?.WorkflowExecutionContinuedAsNewEventAttributes?.NewExecutionRunId is not { Length: > 0 } nextRun)
                    {
                        break;
                    }
                    var nextSnapshot = await ReadAsync(new FlowRef(request.Realm, request.FlowId, Guid.Parse(nextRun)),
                        m => new ResetBase(m.Info.Clone(), m.NextEventId, m.Info.LastJournalTxnId), ct);
                    if (nextSnapshot is null)
                    {
                        break;
                    }
                    (runInfo, from, to) = (nextSnapshot.Info, 1, nextSnapshot.NextEventId);
                    if (Guid.Parse(runInfo.RunId) == current.RunId)
                    {
                        currentNext = nextSnapshot.NextEventId;
                    }
                }
            }

            Guid newRun = default;
            string? refused = null;
            // İlk denemede durum kilit dışında kurulur (büyük geçmişte katlama uzun sürer, flow'un diğer işlemleri beklemesin);
            // işlem içinde yalnızca reset'in kendi olayları. Araya yazı girdiyse (Stale) sonraki denemeler kilit altında kurar:
            // yoğun yazı alan run'da katlama penceresi denemeleri tüketmesin. Op yeniden çağrılırsa da içeride kurulur.
            FlowMachine? prebuilt;
            try
            {
                prebuilt = attempt == 0 ? Rebuild(_options.Time.GetUtcNow()) : null;
            }
            catch (ResetRefusedException ex)
            {
                return new FlowResetResult(FlowCallStatus.Invalid, Error: ex.Message);
            }

            // Her deneme yeni run ve dal alır: yazılamamış bir denemenin düğümleri sahipsiz kalır.
            FlowMachine Rebuild(DateTimeOffset at) => FlowMachine.Rebuild(snapshot.Info, nodes, finish, anchor,
                Guid.CreateVersion7() /* Temporal gibi zamana göre sıralı run kimliği */, Guid.CreateVersion7(), requestId, at, _options.MachineLimits);

            FlowOpResult Op(FlowMachine m, DateTimeOffset now)
            {
                if (baseIsCurrent && (m.NextEventId != snapshot.NextEventId || m.Info.LastJournalTxnId != snapshot.LastTxnId)
                    || !baseIsCurrent && currentNext >= 0 && m.NextEventId != currentNext)
                {
                    return FlowOpResult.Stale; // okunan signal'lardan sonra güncel run'a yazı girdi
                }
                FlowMachine next;
                try
                {
                    next = Interlocked.Exchange(ref prebuilt, null) ?? Rebuild(now);
                    // Base çalışıyorsa turn sırasında gelen kutusunda bekleyen signal'lar da (Temporal: sonlandırmanın boşalttığı olaylar).
                    // Base güncel run'sa gelen kutusundaki child ve Nexus olayları da (turn sürerken gelen sonuç).
                    IReadOnlyList<HistoryEvent> reapply = currentNext >= 0
                        ? [.. after, .. m.BufferedEvents.Where(e => (request.ReapplySignals && e.EventType == EventType.WorkflowExecutionSignaled)
                            || (chain || baseIsCurrent) && FlowMachine.IsOptionsUpdated(e)
                            || (baseIsCurrent && FromBase(request, e)))]
                        // (Güncel run'ın bellekteki update'leri yeniden uygulanmaz, kapanışla iptal edilir: Temporal ile aynı.)
                        : after;
                    next.CompleteReset(baseRun, request.Reason, reapply, now);
                }
                catch (ResetRefusedException ex)
                {
                    refused = ex.Message;
                    return FlowOpResult.Invalid;
                }
                newRun = Guid.Parse(next.Info.RunId);
                return m.TerminateForReset(next, request.Reason, now, isBase: baseIsCurrent);
            }

            attemptedTree = new Guid(snapshot.Info.JournalTreeId.Span);
            var result = await UpdateAsync(new FlowRef(request.Realm, request.FlowId, current.RunId), Op, ct);
            switch (result.Status)
            {
                case FlowCallStatus.Ok:
                    return new FlowResetResult(FlowCallStatus.Ok, newRun);
                case FlowCallStatus.Invalid:
                    return new FlowResetResult(FlowCallStatus.Invalid, Error: refused ?? "Reset rejected.");
                case FlowCallStatus.Stale or FlowCallStatus.Conflict or FlowCallStatus.NotFound:
                    continue; // araya yazı ya da yeni bir run girdi: güncel durumla yeniden
                default:
                    return new FlowResetResult(result.Status);
            }
        }
        return new FlowResetResult(FlowCallStatus.Conflict);
    }

    /// <summary>Yalnızca base'den taşınan olay: devralınan child'ın ya da Nexus işleminin sonucu.</summary>
    private static bool FromBase(FlowResetRequest request, HistoryEvent e) =>
        FlowMachine.IsChildEvent(e) || (request.ReapplyNexus && FlowMachine.IsNexusOutcome(e));

    /// <summary>İstekte hariç tutulmamış signal ya da update olayı.</summary>
    private static bool Reapplied(FlowResetRequest request, HistoryEvent e) =>
        (request.ReapplySignals && e.EventType == EventType.WorkflowExecutionSignaled)
        || FlowMachine.IsOptionsUpdated(e) // Temporal: hariç tutulamaz
        || (request.ReapplyUpdates && FlowMachine.ReappliedUpdate(e) is not null);
}
