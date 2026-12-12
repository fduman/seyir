using Google.Protobuf.WellKnownTypes;
using Seyir.Core.Rules;
using Seyir.Protocol.Persistence;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.Failure.V1;

namespace Seyir.Core.Flows;

/// <summary>
/// Workflow kurallarının durdurması (Hold): uyan run'ın işleri dağıtılmaz, ilerleten alarmları ertelenir. Bunu kuyruk
/// işleyicileri ve lane'ler kayıttaki <see cref="Protocol.Persistence.HoldFacts"/>'e bakarak yapar (run'lara hiçbir şey
/// yazılmaz); makine yalnızca kendi yazdığı yeni işlerde kuralı uygular: dış olay gelince turn açmaz, eager işleri
/// kapatır, update ve query'yi reddettirir.
/// </summary>
public sealed partial class FlowMachine
{
    /// <summary>Zincirin ilk run'ının başlangıcı (continue-as-new, retry, cron ve reset run'larında devralınır).</summary>
    public DateTimeOffset ChainStart => ChainStartOf(Info);

    /// <summary>Kaydın zincir başlangıcı; alan yoksa (zincirin ilk run'ı, eski kayıt) run'ın başlangıcı.</summary>
    public static DateTimeOffset ChainStartOf(FlowInfo info)
    {
        ArgumentNullException.ThrowIfNull(info);
        return (info.ChainStartTime ?? info.StartTime)?.ToDateTimeOffset() ?? DateTimeOffset.MinValue;
    }

    /// <summary>Kuralların koşuluna bakılan bilgiler.</summary>
    public RuleSubject RuleSubject => new(FlowCodec.RefOf(Info).Realm, Info.WorkflowType, Info.FlowId, Info.TaskQueue, ChainStart,
        Info.StartTime?.ToDateTimeOffset() ?? DateTimeOffset.MinValue);

    /// <summary>
    /// Run'ı durduran kuralın kimliği; durdurulmuyorsa null. Yalnızca çalışan workflow'lar durdurulur; iptal istenmiş run
    /// durdurulmaz (iptal kuralı deler, workflow temizliğini yapıp kapanabilsin).
    /// </summary>
    public string? HeldBy => _limits.Rules is { HasHolds: true } rules && HasTurns && IsRunning && !Info.CancelRequested
        ? rules.HoldOf(RuleSubject)
        : null;

    /// <summary>Kayıtlı bekleme nedenleri ve (okurken hesaplanan) kural durdurması.</summary>
    public WaitReason CurrentWaitReasons => (WaitReason)Info.WaitReasons | (HeldBy is not null ? WaitReason.Held : WaitReason.None);

    /// <summary>Kuyruk kayıtlarına yazılan bilgiler (yalnızca workflow'larda; değilse null).</summary>
    public HoldFacts? CurrentHoldFacts => HoldFacts();

    private HoldFacts? HoldFacts() => HasTurns
        ? new HoldFacts
        {
            WorkflowType = Info.WorkflowType,
            TaskQueue = Info.TaskQueue,
            ChainStartTime = Info.ChainStartTime ?? Info.StartTime,
            Exempt = Info.CancelRequested,
            RunStartTime = Info.StartTime,
        }
        : null;

    /// <summary>
    /// Durdurulan run'a dış olay geldi: olay journal'a yazıldı, turn açılmaz. Yerine hemen ateşlenen bir ilk-turn alarmı
    /// kurulur (başlatma gecikmesiyle aynı yol: olaylar journal'da bekler); alarm kural kalkana kadar ertelenir, kalkınca
    /// turn'ü açar. Kuyruğa yazılan tek kayıt budur; sonraki olaylar ona eklenir.
    /// </summary>
    private void DeferTurnWhileHeld(DateTimeOffset now)
    {
        Info.FirstTurnTime = Timestamp.FromDateTimeOffset(now);
        AddAlarmTask(now, NewAlarmRecord(r => r.FirstTurn = new FirstTurn()));
    }

    /// <summary>
    /// Durdurulan run'ın iptali istendi: run artık durdurulmaz. Ertelenen turn'ü bekleyen işler yeniden kurulur: ertelenmiş
    /// ilk turn şimdi açılır, kuyrukta bekleyen ya da geri çekilmedeki turn iptal bilgisiyle (kurallar uygulanmaz) yeniden
    /// dağıtılır. Önceki kayıtlar bayatlar. Timer'lar ve activity geri çekilmeleri ertelenmeye devam eder.
    /// </summary>
    private void ResumeTurnAfterCancel(DateTimeOffset now)
    {
        if (Info.Turn is null && Info.FirstTurnTime is { } first && first.ToDateTimeOffset() <= now)
        {
            StartFirstTurn(now);
        }
        else if (Info.Turn is { StartedEventId: 0, Speculative: false } turn)
        {
            turn.RetryAt = null; // geri çekilme alarmı bayatlar
            AddTurnDispatch(turn, now);
        }
        // Ertelenen timer ve activity işleri iptal bilgisiyle yeniden kurulur (iptal temizliği onları bekleyebilir). Eski
        // kayıtlar kural kalkınca ateşlenir ve bayat bulunur.
        foreach (var alarm in _alarms.Values)
        {
            AddTimerTask(alarm);
        }
        foreach (var step in _steps.Values)
        {
            if (step.StartedTime is not null || step.Paused)
            {
                continue;
            }
            if (step.RetryAt is { } retryAt)
            {
                AddStepRetryAlarm(step, retryAt.ToDateTimeOffset());
            }
            else
            {
                AddStepDispatch(step, now);
            }
        }
        UpdateWaitReasons(now);
    }

    /// <summary>
    /// Başlamamış step'in kuyrukta bekleme süresi (ScheduleToStart, ScheduleToClose) kuralların onu durdurduğu süre kadar
    /// uzar: kural kalkınca bekleyen alarm hemen zaman aşımı yazmasın. Uzayan son tarih gelecekteyse alarm oraya yeniden
    /// kurulur ve <see cref="FlowOpResult.Ok"/>; değilse null (zaman aşımı işlenir).
    /// </summary>
    private FlowOpResult? ExtendStepTimeoutForHold(StepInfo step, TimeoutType type, DateTimeOffset now)
    {
        if (_limits.Rules is not { } rules || step.StartedTime is not null || type is not (TimeoutType.ScheduleToStart or TimeoutType.ScheduleToClose)
            || StepDeadline(step, type) is not { } deadline)
        {
            return null;
        }
        var from = (type == TimeoutType.ScheduleToStart ? step.AttemptScheduledTime : step.ScheduledTime).ToDateTimeOffset();
        var held = rules.HeldDuring(RuleSubject, from, now);
        if (held <= TimeSpan.Zero || deadline + held <= now)
        {
            return null;
        }
        AddStepTimeout(step, type, deadline + held, attempt: type == TimeoutType.ScheduleToClose ? 0 : null);
        return FlowOpResult.Ok;
    }

    /// <summary>
    /// Run durdurulmuşken çalışan deneme hatayla ya da çalışma zaman aşımıyla (StartToClose, Heartbeat) bitti: deneme hakkı
    /// tüketilmez. Sonraki deneme hemen ateşlenen bir geri çekilme alarmıyla kurulur; alarm kural kalkana kadar ertelenir
    /// (askıda yeni deneme başlamaz: en çok bir zaman aşımı döngüsü). Deneme sayısı salıverilen denemede artar ama
    /// <c>held_attempts</c> sayesinde en çok deneme sınırına girmez. Temporal'ın PauseActivity'sinde de duraklatılmış
    /// activity'nin biten denemesi yeniden denenmez, duraklatma kalkınca sürer. Kalıcı hata (non-retryable), iptal istenmiş
    /// step, retry politikası olmayan step ve ScheduleToClose'u dolmuş step her zamanki gibi kapanır. SDK'nın "duraklatıldı"
    /// heartbeat'i üzerine bıraktığı denemenin iptal hatası da yeniden denenir.
    /// </summary>
    private bool RetryWhileHeld(StepInfo step, Failure failure, string identity, DateTimeOffset now, ActivityResult result,
        TimeoutType timer = TimeoutType.Unspecified)
    {
        if (HeldBy is null || IsStandaloneActivity || step.CancelRequestedEventId != 0 || step.ResetRequested
            || step.Scheduled.RetryPolicy is not { } policy)
        {
            return false;
        }
        bool abandoned = failure.CanceledFailureInfo is not null; // duraklatıldı denince SDK denemeyi bıraktı
        if (!abandoned && (!IsRetryable(failure) || policy.NonRetryableErrorTypes.Contains(FailureTypeOf(failure))))
        {
            return false;
        }
        if (Positive(step.Scheduled.ScheduleToCloseTimeout) is { } scheduleToClose
            && now >= step.ScheduledTime.ToDateTimeOffset() + scheduleToClose)
        {
            return false;
        }
        step.HeldAttempts++;
        RetryStepLater(step, failure, identity, step.Attempt + 1, TimeSpan.Zero, now, result, timer);
        return true;
    }
}
