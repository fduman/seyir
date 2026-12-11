using Seyir.Protocol.Persistence;

namespace Seyir.Core.Rules;

/// <summary>
/// Kuyruk kaydının durdurulup durdurulmadığı (workflow kuralları, Hold): kayıttaki <see cref="HoldFacts"/>'ten, flow
/// yüklenmeden. Bilgisi olmayan kayıt (eski sürümün yazdığı) burada durdurulmaz; motor başlatırken flow'un kendisine bakar.
/// </summary>
public static class HoldGate
{
    /// <summary>Kaydın workflow'u; bilgi yoksa (eski kayıt, workflow olmayan flow) ya da kayıt iptalden sonraysa null.</summary>
    public static RuleSubject? SubjectOf(string realmId, string flowId, HoldFacts? facts) =>
        facts is { Exempt: false } && Guid.TryParseExact(realmId, "N", out var realm)
            ? new RuleSubject(new RealmId(realm), facts.WorkflowType, flowId, facts.TaskQueue,
                facts.ChainStartTime?.ToDateTimeOffset() ?? DateTimeOffset.MinValue, facts.RunStartTime?.ToDateTimeOffset() ?? DateTimeOffset.MinValue)
            : null;

    /// <summary>Dağıtım kaydı durduran bir kurala uyuyor mu.</summary>
    public static bool IsHeld(this WorkflowRuleBook? rules, DispatchRecord record) =>
        rules is { HasHolds: true } && record is not null && SubjectOf(record.RealmId, record.FlowId, record.Facts) is { } subject
        && rules.HoldOf(subject) is not null;

    /// <summary>
    /// Alarm, durdurulan workflow'da ertelenen türden mi: workflow'u ilerleten (timer, yeniden deneme, ilk turn, ertelenmiş
    /// dağıtım) ya da kuyrukta bekleme süresini ölçen (ScheduleToStart, başlamamış step'in ScheduleToClose'u) alarmlar.
    /// Run ve çalışma süresi zaman aşımları (RunTimeout, StartToClose, Heartbeat) ve kapanış işleri ertelenmez.
    /// </summary>
    public static bool Defers(AlarmRecord record)
    {
        ArgumentNullException.ThrowIfNull(record);
        return record.WorkCase switch
        {
            AlarmRecord.WorkOneofCase.Timer or AlarmRecord.WorkOneofCase.StepRetry or AlarmRecord.WorkOneofCase.TurnRetry
                or AlarmRecord.WorkOneofCase.FirstTurn or AlarmRecord.WorkOneofCase.DispatchRetry => true,
            AlarmRecord.WorkOneofCase.TurnTimeout => (Temporalio.Api.Enums.V1.TimeoutType)record.TurnTimeout.TimeoutType
                == Temporalio.Api.Enums.V1.TimeoutType.ScheduleToStart,
            AlarmRecord.WorkOneofCase.StepTimeout => (Temporalio.Api.Enums.V1.TimeoutType)record.StepTimeout.TimeoutType
                is Temporalio.Api.Enums.V1.TimeoutType.ScheduleToStart or Temporalio.Api.Enums.V1.TimeoutType.ScheduleToClose,
            _ => false,
        };
    }

    /// <summary>
    /// Ertelenen türdeki alarmın kaydındaki bilgiye göre durdurulup durdurulmadığı; kayıtta bilgi yoksa (eski kayıt) null:
    /// çağıran flow'a bakar.
    /// </summary>
    public static bool? IsHeldByFacts(WorkflowRuleBook rules, AlarmRecord record)
    {
        ArgumentNullException.ThrowIfNull(rules);
        ArgumentNullException.ThrowIfNull(record);
        if (record.Facts is null)
        {
            return null;
        }
        return SubjectOf(record.RealmId, record.FlowId, record.Facts) is { } subject && rules.HoldOf(subject) is not null;
    }
}
