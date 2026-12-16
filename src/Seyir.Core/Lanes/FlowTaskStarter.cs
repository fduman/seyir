using Seyir.Core.Flows;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;
using Temporalio.Api.History.V1;
using Temporalio.Api.Query.V1;

namespace Seyir.Core.Lanes;

/// <summary>Başlatılmış turn: poll yanıtı (PollWorkflowTaskQueueResponse) bundan üretilir.</summary>
public sealed record StartedTurn(
    FlowRef Flow,
    string WorkflowType,
    long ScheduledEventId,
    long StartedEventId,
    int Attempt,
    long PreviousStartedEventId,
    DateTimeOffset ScheduledTime,
    DateTimeOffset StartedTime,
    IReadOnlyList<HistoryEvent> History) : StartedTask(Flow)
{
    /// <summary>Bu turn'le cevaplanacak bekletilmiş query'ler (kimlik → query); yoksa null.</summary>
    public IReadOnlyDictionary<string, WorkflowQuery>? Queries { get; init; }

    /// <summary>Bu turn'le gönderilen update istekleri (Temporal: PollWorkflowTaskQueueResponse.messages); yoksa null.</summary>
    public IReadOnlyList<Temporalio.Api.Protocol.V1.Message>? Messages { get; init; }

    /// <summary>Run'ın normal task queue'su (poll sticky kuyruktan olsa da; Temporal: workflow_execution_task_queue).</summary>
    public string TaskQueue { get; init; } = "";

    /// <summary>
    /// History tek sayfaya sığmadıysa devamı (Temporal: yanıtın next_page_token'ı, SDK gerisini GetWorkflowExecutionHistory
    /// ile çeker); <see cref="History"/> ilk sayfadır. Sığdıysa null.
    /// </summary>
    public Protocol.Node.HistoryContinuation? Continuation { get; init; }
}

/// <summary>
/// Runner'a verilen query görevi (kalıcı değil, motorda başlatılmaz). <paramref name="Lane"/>: cevabın beklendiği
/// lane; görev jetonuna yazılır, cevap oraya yönlendirilir.
/// </summary>
public sealed record StartedQuery(FlowRef Flow, LaneKey Lane, Protocol.Node.QueryTask Task) : StartedTask(Flow);

/// <summary>Başlatılmış step: poll yanıtı (PollActivityTaskQueueResponse) bundan üretilir.</summary>
public sealed record StartedStep(
    FlowRef Flow,
    string WorkflowType,
    StepInfo Step,
    DateTimeOffset StartedTime) : StartedTask(Flow)
{
    /// <summary>Activity task'ının önceliği: run'ınkiyle birleşmiş (Temporal: <c>Merge(run, activity)</c>); null ise activity'ninki.</summary>
    public Temporalio.Api.Common.V1.Priority? Priority { get; init; }
}

/// <summary>
/// İşleri motorda başlatır. Turn için yanıt, başlatma olayına kadar (dahil) journal'ı taşır: sticky kuyruktan alınan
/// ve sticky'si hâlâ açık turn'de yalnızca son tamamlanan turn'den sonrasını (worker run'ı önbelleğinde tutuyor),
/// diğerlerinde baştan (worker baştan replay eder). Flow'un cell'i bu düğümde değilse <paramref name="remote"/>
/// işi cell'in sahibinde başlatır (Temporal: matching'ten history'ye RecordWorkflowTaskStarted); verilmemişse ya da
/// sahip bilinmiyorsa iş backlog'da kalır.
/// </summary>
/// <param name="engineFor">Flow'un cell'i bu düğümde çalışıyorsa motoru, değilse null.</param>
/// <param name="remote">Flow'u başka düğümde başlatır; flow'un sahibi bilinmiyorsa <see cref="TaskStartUnavailableException"/>.</param>
public sealed class FlowTaskStarter(
    Func<FlowRef, FlowEngine?> engineFor,
    Func<FlowRef, DispatchRecord, PollRequest, CancellationToken, ValueTask<StartedTask?>>? remote = null) : ITaskStarter
{
    public async ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentNullException.ThrowIfNull(poll);
        var flow = FlowOf(record);
        if (engineFor(flow) is { } engine)
        {
            return await StartAsync(engine, record, poll, ct);
        }
        // Flow'un cell'i bu düğümde çalışmıyor (başka düğümde ya da devralınıyor). İş silinmez, backlog'a döner.
        return remote is not null ? await remote(flow, record, poll, ct) : throw new TaskStartUnavailableException(flow);
    }

    /// <summary>Dispatch kaydının flow'u.</summary>
    public static FlowRef FlowOf(DispatchRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return new FlowRef(new RealmId(Guid.ParseExact(record.RealmId, "N")), record.FlowId, Guid.Parse(record.RunId, System.Globalization.CultureInfo.InvariantCulture));
    }

    /// <summary>İşi bu düğümdeki motorda başlatır (flow'un cell'i burada çalışıyor). null: iş bayat.</summary>
    public static async ValueTask<StartedTask?> StartAsync(FlowEngine engine, DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(record);
        ArgumentNullException.ThrowIfNull(poll);
        var flow = FlowOf(record);
        if (engine.HasHolds && record.WorkCase != DispatchRecord.WorkOneofCase.None)
        {
            await ThrowIfHeldAsync(engine, flow, record, poll, ct);
        }
        return record.WorkCase switch
        {
            DispatchRecord.WorkOneofCase.Turn => await StartTurnAsync(engine, flow, record, poll, ct),
            DispatchRecord.WorkOneofCase.Step => await StartStepAsync(engine, flow, record.Step, poll, ct),
            // Bu sürümün tanımadığı tür (daha yeni bir düğüm yazdı): "bayat" (null) iş backlog'dan silinirdi. İş backlog'un
            // sonuna döner; lane ya da cell yeni sürümlü düğüme geçince başlatılır.
            _ => throw new TaskStartUnavailableException(flow),
        };
    }

    /// <summary>
    /// Kesin kapı: lane kayıttaki bilgiye bakar, ama bilgi eski kayıtlarda yoktur ve lane'in düğümü kuralları birkaç saniye
    /// geriden görebilir. Run'ı bir kural durduruyorsa iş başlatılmaz (aynı poll'a zaten başlatılmışsa yeniden verilir).
    /// </summary>
    private static async ValueTask ThrowIfHeldAsync(FlowEngine engine, FlowRef flow, DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        bool held;
        try
        {
            held = await engine.ReadAsync(flow, m => m.HeldBy is not null && !StartedFor(m, record, poll), ct);
        }
        catch (CellLostException ex)
        {
            throw new TaskStartUnavailableException(flow, ex);
        }
        if (held)
        {
            throw new TaskHeldException(flow);
        }
    }

    private static bool StartedFor(FlowMachine m, DispatchRecord record, PollRequest poll) => record.WorkCase == DispatchRecord.WorkOneofCase.Turn
        ? m.Info.Turn is { StartedEventId: > 0 } turn && turn.RequestId == poll.RequestId
        : m.Steps.TryGetValue(record.Step.ScheduledEventId, out var step) && step.StartedTime is not null && step.RequestId == poll.RequestId;

    private static async ValueTask<StartedTask?> StartTurnAsync(FlowEngine engine, FlowRef flow, DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        StartedTurn? started = null;
        bool partial = false;
        IReadOnlyList<HistoryEvent> speculative = [];
        TurnCargo cargo = default;
        // Sticky kayıt yalnızca sticky lane'den alınır: kaydın kuyruğu poll eden worker'ın sticky kuyruğudur.
        string? stickyQueue = record.Sticky ? record.TaskQueue : null;
        FlowCallResult result;
        try
        {
            result = await engine.UpdateAsync(flow, (m, now) =>
            {
                var r = m.RecordTurnStarted(record.Turn.ScheduledEventId, poll.RequestId, poll.Identity, now, stickyQueue);
                if (r == FlowOpResult.Ok)
                {
                    var turn = m.Info.Turn;
                    started = new StartedTurn(flow, m.Info.WorkflowType, turn.ScheduledEventId, turn.StartedEventId, turn.Attempt,
                        m.Info.LastCompletedTurnStartedId, turn.ScheduledTime.ToDateTimeOffset(), turn.StartedTime.ToDateTimeOffset(), [])
                    {
                        TaskQueue = m.Info.TaskQueue,
                    };
                    partial = stickyQueue is not null && m.IsSticky && m.Info.LastCompletedTurnStartedId > 0;
                    cargo = engine.CargoOf(flow); // sonradan gelen query ve update bu turn'e bağlanmaz
                    speculative = m.SpeculativeEvents(); // yazılmamış Scheduled ve Started (Temporal: speculative WFT olayları)
                }
                return r;
            }, ct);
        }
        catch (CellLostException ex)
        {
            throw new TaskStartUnavailableException(flow, ex); // cell başlatırken gitti: poll yeniden denensin
        }
        if (result.Status != FlowCallStatus.Ok || started is null)
        {
            return Stale(flow, result.Status);
        }
        // Turn motorda başladı: yanıt artık çağıranın iptaline bağlı değil (yarıda kalırsa turn zaman aşımına düşerdi).
        // Üst sınır WorkflowTaskStarted: araya giren olaylar (zaman aşımı, terminate) bu turn'ün history'sine girmez.
        using var read = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        IReadOnlyList<HistoryEvent> history;
        Protocol.Node.HistoryContinuation? continuation = null;
        bool current;
        try
        {
            long from = partial ? started.PreviousStartedEventId + 1 : 1;
            if (partial)
            {
                history = await engine.ReadHistoryAsync(flow, from, started.StartedEventId + 1, read.Token) ?? Array.Empty<HistoryEvent>();
            }
            else
            {
                // Baştan replay: Temporal gibi ilk sayfa (en çok MaxTurnHistoryPage olay) ve devamın jetonu; bütün geçmiş
                // belleğe ve tek yanıta alınmaz.
                var page = await engine.ReadHistoryPageAsync(flow, 1, null, MaxTurnHistoryPage, read.Token, started.StartedEventId + 1);
                history = page?.Events ?? Array.Empty<HistoryEvent>();
                if (page?.Next is { } next)
                {
                    continuation = new Protocol.Node.HistoryContinuation
                    {
                        RunId = flow.RunId.ToString(),
                        FromEventId = next,
                        AnchorTxnId = page.NextTxn!.Value,
                        EndEventId = started.StartedEventId + 1,
                    };
                    continuation.Transient.AddRange(speculative); // son sayfaya, journal'da olmayanlar eklenir
                }
            }
            if (speculative.Count > 0 && continuation is null)
            {
                // Arada turn normal turn'e çevrildiyse olaylar journal'dadır: yalnızca okunmayanlar eklenir.
                long last = history.Count > 0 ? history[^1].EventId : from - 1;
                history = [.. history, .. speculative.Where(e => e.EventId > last)];
            }
            // Okuma uzun sürebilir: turn bu arada zaman aşımına düşüp yeniden başlatıldıysa query ve update'ler ölü
            // turn'e bağlanmaz (canlı denemenin işlenmemiş update eşleşmesi bozulurdu); yeni deneme onları taşır.
            current = await engine.ReadAsync(flow, m => m.Info.Turn?.StartedEventId ?? 0, read.Token) == started.StartedEventId;
        }
        catch (CellLostException ex)
        {
            // Okurken cell başka düğüme geçti: aynı poll kimliğiyle yeniden denenince yeni sahip turn'ü "bu poll'a
            // zaten başlatılmış" olarak döner.
            throw new TaskStartUnavailableException(flow, ex);
        }
        // Turn'ü bekleyen query'ler bu turn'le cevaplanır (her denemede yeniden gönderilir).
        // Bekleyen update'ler de bu turn'le gider (her denemede yeniden).
        return current
            ? started with
            {
                History = history, Continuation = continuation, Queries = cargo.Queries,
                Messages = engine.SendUpdates(flow, started.StartedEventId, lastOrder: cargo.LastUpdateOrder),
            }
            : started with { History = history, Continuation = continuation };
    }

    /// <summary>Workflow task yanıtındaki en çok olay (Temporal: matching.historyMaxPageSize, 1000); fazlası sayfalanır.</summary>
    public const int MaxTurnHistoryPage = 1000;

    /// <summary>
    /// Turn tamamlanırken aynı yazıda başlatılmış turn'ün görevi (Temporal: RespondWorkflowTaskCompletedResponse.workflow_task):
    /// önceki turn'den sonraki geçmiş, bekletilmiş query'ler ve gönderilecek update'ler. Geçmiş okunamazsa ya da turn
    /// bu arada değiştiyse (zaman aşımı) istisna: çağıran hatayı runner'a iletir, runner run'ı önbelleğinden atar (Temporal
    /// da hatayı döner); turn tamamlama süresiyle yeniden denenir.
    /// </summary>
    public static async ValueTask<StartedTurn> InlineTurnAsync(FlowEngine engine, FlowRef flow, InlineTurn inline, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(engine);
        ArgumentNullException.ThrowIfNull(inline);
        var history = await engine.ReadHistoryAsync(flow, inline.PreviousStartedEventId + 1, inline.StartedEventId + 1, ct)
            ?? throw new InvalidOperationException($"Flow {flow.FlowId} disappeared before its workflow task was returned.");
        // Query ve update'ler yalnızca turn hâlâ bu turn'se bağlanır: araya zaman aşımı girdiyse yeni deneme onları taşır.
        if (await engine.ReadAsync(flow, m => m.Info.Turn?.StartedEventId ?? 0, ct) != inline.StartedEventId)
        {
            throw new InvalidOperationException($"Workflow task {inline.StartedEventId} of {flow.FlowId} is no longer current.");
        }
        return new StartedTurn(flow, inline.WorkflowType, inline.ScheduledEventId, inline.StartedEventId, inline.Attempt,
            inline.PreviousStartedEventId, inline.ScheduledTime, inline.StartedTime, history)
        {
            TaskQueue = inline.TaskQueue,
            Queries = inline.Cargo.Queries,
            Messages = engine.SendUpdates(flow, inline.StartedEventId, includeAlreadySent: !inline.Extending, lastOrder: inline.Cargo.LastUpdateOrder),
        };
    }

    private static async ValueTask<StartedTask?> StartStepAsync(FlowEngine engine, FlowRef flow, StepDispatch dispatch, PollRequest poll, CancellationToken ct)
    {
        StartedStep? started = null;
        FlowCallResult result;
        try
        {
            result = await engine.UpdateAsync(flow, (m, now) =>
            {
                var r = m.RecordStepStarted(dispatch.ScheduledEventId, poll.RequestId, poll.Identity, now, dispatch.Attempt);
                // Ok ama StartedTime boş: activity kuralı step'i duraklattı (yazılır, görev düşer).
                if (r == FlowOpResult.Ok && m.Steps.TryGetValue(dispatch.ScheduledEventId, out var step) && step.StartedTime is not null)
                {
                    started = new StartedStep(flow, m.Info.WorkflowType, step.Clone(), step.StartedTime.ToDateTimeOffset())
                    {
                        Priority = Priorities.Merge(m.Info.Priority, step.Scheduled.Priority),
                    };
                }
                return r;
            }, ct);
        }
        catch (CellLostException ex)
        {
            throw new TaskStartUnavailableException(flow, ex); // cell başlatırken gitti: poll yeniden denensin
        }
        return result.Status == FlowCallStatus.Ok && started is not null ? started : Stale(flow, result.Status);
    }

    /// <summary>Bayat (null) ya da yeniden denenmesi gereken (istisna) sonuç.</summary>
    private static StartedTask? Stale(FlowRef flow, FlowCallStatus status) => status switch
    {
        FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Invalid => null,
        // Geçici: cell başka düğüme geçti (yeni sahipte yeniden denenir), eşzamanlı yazı ya da geçici sınır.
        FlowCallStatus.CellLost or FlowCallStatus.Conflict or FlowCallStatus.LimitExceeded => throw new TaskStartUnavailableException(flow),
        _ => throw new InvalidOperationException($"Task could not be started: {status}."),
    };
}

/// <summary>İş şu an başlatılamıyor (flow'un sahibi bilinmiyor ya da ulaşılamıyor); geçicidir, iş backlog'da kalır.</summary>
public class TaskStartUnavailableException(FlowRef flow, Exception? inner = null, string? message = null)
    : Exception(message ?? $"The owner of flow {flow.FlowId} is not reachable; its task stays in the backlog.", inner)
{
    public FlowRef Flow { get; } = flow;
}

/// <summary>
/// Run bir workflow kuralıyla durduruldu (kayıtta bilgi yoktu ya da lane'in kuralları geride): iş başlatılmaz, lane'de
/// bekletilir ve kural kalkınca verilir.
/// </summary>
public sealed class TaskHeldException(FlowRef flow, Exception? inner = null)
    : TaskStartUnavailableException(flow, inner, $"Workflow {flow.FlowId} is held by a workflow rule; its task waits in the backlog.");
