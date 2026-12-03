using Seyir.Protocol.Persistence;

namespace Seyir.Core.Flows;

/// <summary>
/// Task queue'nun sahibine ulaşılamayan dağıtım (Temporal: transfer task'ın kendi geri çekilmeyle yeniden denenmesi):
/// cell'in dispatch kuyruğunu tıkamasın diye iş bir alarmla ertelenir ve zamanı gelince kuyruğa yeniden girer.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>
    /// Dağıtımı geri çekilmeyle erteler. Turn ya da step artık o dağıtımı beklemiyorsa (başladı, bitti, yeni denemede)
    /// <see cref="FlowOpResult.Stale"/>: kayıt düşer.
    /// </summary>
    public FlowOpResult DeferDispatch(DispatchRecord record, DateTimeOffset now)
    {
        ArgumentNullException.ThrowIfNull(record);
        if (!IsRunning)
        {
            return FlowOpResult.Closed;
        }
        if (!AwaitsDispatch(record))
        {
            return FlowOpResult.Stale;
        }
        var deferred = record.Clone();
        deferred.DeferAttempt++;
        // Aynı anda ertelenen çok sayıda iş aynı anda dönmesin: bekleme %0-20 uzatılır.
        var backoff = RelayBackoff(deferred.DeferAttempt);
        backoff += backoff * (Random.Shared.NextDouble() * 0.2);
        AddAlarmTask(now + backoff, NewAlarmRecord(r => r.DispatchRetry = new DispatchRetry { Record = deferred }));
        return FlowOpResult.Ok;
    }

    private FlowOpResult RetryDispatch(DispatchRetry retry, DateTimeOffset now)
    {
        if (!AwaitsDispatch(retry.Record))
        {
            return FlowOpResult.Stale;
        }
        AddDispatchTask(now, retry.Record);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Kaydın turn'ü ya da step denemesi hâlâ başlamayı bekliyor mu (spekülatif turn kalıcı dağıtılmaz; duraklatılmış step'i
    /// devam ettirme yeniden dağıtır).
    /// </summary>
    private bool AwaitsDispatch(DispatchRecord record) => record.WorkCase switch
    {
        DispatchRecord.WorkOneofCase.Turn => Info.Turn is { Speculative: false, StartedEventId: 0 } turn
            && turn.ScheduledEventId == record.Turn.ScheduledEventId && (record.Turn.Attempt == 0 || turn.Attempt == record.Turn.Attempt),
        DispatchRecord.WorkOneofCase.Step => _steps.TryGetValue(record.Step.ScheduledEventId, out var step) && step.StartedTime is null
            && step.RetryAt is null && !step.Paused && (record.Step.Attempt == 0 || step.Attempt == record.Step.Attempt),
        // Tanınmayan tür buraya gelmemeli (işleyiciler erteler): "bayat" deyip işi sessizce düşürmek yerine görünür hata.
        _ => throw new InvalidOperationException($"Dispatch kind {record.WorkCase} is not known to this server."),
    };
}
