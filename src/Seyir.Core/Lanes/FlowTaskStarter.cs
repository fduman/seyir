using Seyir.Core.Flows;
using Seyir.Protocol.Persistence;
using Temporalio.Api.History.V1;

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
    IReadOnlyList<HistoryEvent> History) : StartedTask(Flow);

/// <summary>Başlatılmış step: poll yanıtı (PollActivityTaskQueueResponse) bundan üretilir.</summary>
public sealed record StartedStep(
    FlowRef Flow,
    string WorkflowType,
    StepInfo Step,
    DateTimeOffset StartedTime) : StartedTask(Flow);

/// <summary>
/// İşleri motorda başlatır. Turn için yanıt, başlatma olayına kadar (dahil) bütün journal'ı taşır (Faz 1: sticky
/// ve kısmi history yok; SDK her turn'de baştan replay eder).
/// </summary>
public sealed class FlowTaskStarter(Func<FlowRef, FlowEngine?> engineFor) : ITaskStarter
{
    public async ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct)
    {
        ArgumentNullException.ThrowIfNull(record);
        ArgumentNullException.ThrowIfNull(poll);
        var flow = new FlowRef(new RealmId(Guid.ParseExact(record.RealmId, "N")), record.FlowId, Guid.Parse(record.RunId, System.Globalization.CultureInfo.InvariantCulture));
        if (engineFor(flow) is not { } engine)
        {
            // Flow'un cell'i bu düğümde çalışmıyor (başka düğümde ya da devralınıyor). İş silinmez, backlog'a döner.
            // Faz 2d'ye kadar bir task queue'yu birden çok düğümün poll etmesi desteklenmez: işi cell'in sahibine
            // başlattıracak düğümler arası çağrı orada gelir.
            throw new TaskStartUnavailableException(flow);
        }
        return record.WorkCase switch
        {
            DispatchRecord.WorkOneofCase.Turn => await StartTurnAsync(engine, flow, record.Turn, poll, ct),
            DispatchRecord.WorkOneofCase.Step => await StartStepAsync(engine, flow, record.Step, poll, ct),
            _ => null,
        };
    }

    private static async ValueTask<StartedTask?> StartTurnAsync(FlowEngine engine, FlowRef flow, TurnDispatch dispatch, PollRequest poll, CancellationToken ct)
    {
        StartedTurn? started = null;
        var result = await engine.UpdateAsync(flow, (m, now) =>
        {
            var r = m.RecordTurnStarted(dispatch.ScheduledEventId, poll.RequestId, poll.Identity, now);
            if (r == FlowOpResult.Ok)
            {
                var turn = m.Info.Turn;
                started = new StartedTurn(flow, m.Info.WorkflowType, turn.ScheduledEventId, turn.StartedEventId, turn.Attempt,
                    m.Info.LastCompletedTurnStartedId, turn.ScheduledTime.ToDateTimeOffset(), turn.StartedTime.ToDateTimeOffset(), []);
            }
            return r;
        }, ct);
        if (result.Status != FlowCallStatus.Ok || started is null)
        {
            return Stale(result.Status);
        }
        // Turn motorda başladı: yanıt artık çağıranın iptaline bağlı değil (yarıda kalırsa turn zaman aşımına düşerdi).
        // Üst sınır WorkflowTaskStarted: araya giren olaylar (zaman aşımı, terminate) bu turn'ün history'sine girmez.
        using var read = new CancellationTokenSource(TimeSpan.FromSeconds(30));
        var history = await engine.ReadHistoryAsync(flow, 1, started.StartedEventId + 1, read.Token) ?? Array.Empty<HistoryEvent>();
        return started with { History = history };
    }

    private static async ValueTask<StartedTask?> StartStepAsync(FlowEngine engine, FlowRef flow, StepDispatch dispatch, PollRequest poll, CancellationToken ct)
    {
        StartedStep? started = null;
        var result = await engine.UpdateAsync(flow, (m, now) =>
        {
            var r = m.RecordStepStarted(dispatch.ScheduledEventId, poll.RequestId, poll.Identity, now);
            if (r == FlowOpResult.Ok && m.Steps.TryGetValue(dispatch.ScheduledEventId, out var step))
            {
                started = new StartedStep(flow, m.Info.WorkflowType, step.Clone(), step.StartedTime.ToDateTimeOffset());
            }
            return r;
        }, ct);
        return result.Status == FlowCallStatus.Ok && started is not null ? started : Stale(result.Status);
    }

    /// <summary>Bayat (null) ya da yeniden denenmesi gereken (istisna) sonuç.</summary>
    private static StartedTask? Stale(FlowCallStatus status) => status switch
    {
        FlowCallStatus.Ok or FlowCallStatus.Stale or FlowCallStatus.Closed or FlowCallStatus.NotFound or FlowCallStatus.Invalid => null,
        _ => throw new InvalidOperationException($"Task could not be started: {status}."),
    };
}

/// <summary>İş şu an bu düğümde başlatılamıyor (flow'un cell'i burada çalışmıyor); geçicidir, iş backlog'da kalır.</summary>
public sealed class TaskStartUnavailableException(FlowRef flow)
    : Exception($"Flow {flow.FlowId} is not hosted on this node; its task stays in the backlog.")
{
    public FlowRef Flow { get; } = flow;
}
