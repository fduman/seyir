using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;
using Temporalio.Api.WorkflowService.V1;

namespace Seyir.Ui.Services;

/// <summary>Karşılaştırmanın bir satırı: iki run'daki değer ve aynı olup olmadığı.</summary>
public sealed record DiffField(string Label, string A, string B)
{
    public bool Same => A == B;
}

/// <summary>Run'ın adım dizisinde bir adım: workflow'un verdiği komut ya da dışarıdan gelen olay (activity, timer, child, signal…).</summary>
public sealed record DiffStep(int Index, string Key, long EventId);

/// <summary>Bir activity tipinin iki run'daki sayıları.</summary>
public sealed record DiffActivity(string Type, int CountA, int CountB, int FailedA, int FailedB);

/// <summary>
/// İki run'ın karşılaştırması: özet alanları, adım dizilerinin ilk ayrıştığı yer, activity tipleri ve olay tipi sayıları.
/// "Neden bu run başarısız, öteki değil?" ve "reset/sürüm sonrası ne değişti?" sorularına yöneliktir.
/// </summary>
public sealed record RunDiffResult(
    IReadOnlyList<DiffField> Fields,
    IReadOnlyList<DiffStep> StepsA,
    IReadOnlyList<DiffStep> StepsB,
    int? FirstDivergence,
    IReadOnlyList<DiffActivity> Activities,
    IReadOnlyList<(string Type, int A, int B)> EventCounts);

/// <summary>Karşılaştırmanın hesaplanması (saf).</summary>
public static class RunDiff
{
    public static RunDiffResult Compare(DescribeWorkflowExecutionResponse a, IReadOnlyList<HistoryEvent> eventsA,
        DescribeWorkflowExecutionResponse b, IReadOnlyList<HistoryEvent> eventsB)
    {
        ArgumentNullException.ThrowIfNull(a);
        ArgumentNullException.ThrowIfNull(b);
        ArgumentNullException.ThrowIfNull(eventsA);
        ArgumentNullException.ThrowIfNull(eventsB);
        var ia = a.WorkflowExecutionInfo;
        var ib = b.WorkflowExecutionInfo;
        var startA = Started(eventsA);
        var startB = Started(eventsB);
        var fields = new List<DiffField>
        {
            new("Workflow tipi", ia.Type?.Name ?? "", ib.Type?.Name ?? ""),
            new("Durum", StatusText.Label(ia.Status), StatusText.Label(ib.Status)),
            new("Task queue", ia.TaskQueue, ib.TaskQueue),
            new("Süre", Duration(ia), Duration(ib)),
            new("Olay sayısı", ia.HistoryLength.ToString(System.Globalization.CultureInfo.InvariantCulture),
                ib.HistoryLength.ToString(System.Globalization.CultureInfo.InvariantCulture)),
            new("Deneme (workflow retry)", (startA?.Attempt ?? 1).ToString(System.Globalization.CultureInfo.InvariantCulture),
                (startB?.Attempt ?? 1).ToString(System.Globalization.CultureInfo.InvariantCulture)),
            new("Girdi", PayloadText.Of(startA?.Input), PayloadText.Of(startB?.Input)),
            new("Sonuç", Outcome(eventsA, ia), Outcome(eventsB, ib)),
            new("Worker build", BuildOf(eventsA), BuildOf(eventsB)),
        };
        var stepsA = Steps(eventsA);
        var stepsB = Steps(eventsB);
        int? divergence = null;
        for (int i = 0; i < Math.Max(stepsA.Count, stepsB.Count); i++)
        {
            if (i >= stepsA.Count || i >= stepsB.Count || stepsA[i].Key != stepsB[i].Key)
            {
                divergence = i;
                break;
            }
        }
        var activities = Activities(eventsA, eventsB);
        var counts = eventsA.GroupBy(e => e.EventType).ToDictionary(g => g.Key, g => g.Count());
        var countsB = eventsB.GroupBy(e => e.EventType).ToDictionary(g => g.Key, g => g.Count());
        var eventCounts = counts.Keys.Union(countsB.Keys)
            .Select(t => (Type: HistoryGroups.Label(t), A: counts.GetValueOrDefault(t), B: countsB.GetValueOrDefault(t)))
            .Where(x => x.A != x.B)
            .OrderByDescending(x => Math.Abs(x.A - x.B)).ThenBy(x => x.Type, StringComparer.Ordinal)
            .ToList();
        return new RunDiffResult(fields, stepsA, stepsB, divergence, activities, eventCounts);
    }

    /// <summary>
    /// Adım dizisi: workflow'un verdiği komutlar ve dışarıdan gelen olaylar, sonuçlarıyla (ör. "Activity CallBank → hata"). Workflow
    /// task'ları ve başlangıç/denemeler dışarıda: aynı kodun iki run'ı aynı diziyi üretir, ilk farklı adım ayrışmanın yeridir.
    /// </summary>
    public static IReadOnlyList<DiffStep> Steps(IReadOnlyList<HistoryEvent> events)
    {
        ArgumentNullException.ThrowIfNull(events);
        var byId = events.ToDictionary(e => e.EventId);
        var steps = new List<DiffStep>();
        foreach (var e in events)
        {
            string? key = e.EventType switch
            {
                EventType.ActivityTaskScheduled => $"Activity {e.ActivityTaskScheduledEventAttributes.ActivityType?.Name}",
                EventType.ActivityTaskCompleted => $"Activity {ActivityName(byId, e.ActivityTaskCompletedEventAttributes.ScheduledEventId)} → tamamlandı",
                EventType.ActivityTaskFailed => $"Activity {ActivityName(byId, e.ActivityTaskFailedEventAttributes.ScheduledEventId)} → hata",
                EventType.ActivityTaskTimedOut => $"Activity {ActivityName(byId, e.ActivityTaskTimedOutEventAttributes.ScheduledEventId)} → zaman aşımı",
                EventType.ActivityTaskCanceled => $"Activity {ActivityName(byId, e.ActivityTaskCanceledEventAttributes.ScheduledEventId)} → iptal",
                EventType.TimerStarted => $"Timer {TimelineLayout.Span(e.TimerStartedEventAttributes.StartToFireTimeout?.ToTimeSpan() ?? TimeSpan.Zero)}",
                EventType.TimerFired => "Timer → doldu",
                EventType.TimerCanceled => "Timer → iptal",
                EventType.StartChildWorkflowExecutionInitiated => $"Child {e.StartChildWorkflowExecutionInitiatedEventAttributes.WorkflowType?.Name}",
                EventType.ChildWorkflowExecutionCompleted => "Child → tamamlandı",
                EventType.ChildWorkflowExecutionFailed => "Child → hata",
                EventType.ChildWorkflowExecutionTimedOut => "Child → zaman aşımı",
                EventType.ChildWorkflowExecutionCanceled => "Child → iptal",
                EventType.ChildWorkflowExecutionTerminated => "Child → sonlandırıldı",
                EventType.WorkflowExecutionSignaled => $"Signal alındı: {e.WorkflowExecutionSignaledEventAttributes.SignalName}",
                EventType.SignalExternalWorkflowExecutionInitiated => $"Signal gönder: {e.SignalExternalWorkflowExecutionInitiatedEventAttributes.SignalName}",
                EventType.MarkerRecorded => $"Marker {e.MarkerRecordedEventAttributes.MarkerName}",
                EventType.WorkflowExecutionUpdateAccepted => $"Update {e.WorkflowExecutionUpdateAcceptedEventAttributes.AcceptedRequest?.Input?.Name}",
                EventType.UpsertWorkflowSearchAttributes => "Search attribute güncelle",
                EventType.WorkflowPropertiesModified => "Memo güncelle",
                EventType.WorkflowExecutionCancelRequested => "İptal istendi",
                EventType.WorkflowExecutionCompleted => "Workflow → tamamlandı",
                EventType.WorkflowExecutionFailed => "Workflow → hata",
                EventType.WorkflowExecutionTimedOut => "Workflow → zaman aşımı",
                EventType.WorkflowExecutionCanceled => "Workflow → iptal",
                EventType.WorkflowExecutionTerminated => "Workflow → sonlandırıldı",
                EventType.WorkflowExecutionContinuedAsNew => "Workflow → yeni run'la sürdü",
                EventType.WorkflowTaskFailed => $"Workflow task → hata ({e.WorkflowTaskFailedEventAttributes.Cause})",
                _ => null,
            };
            if (key is not null)
            {
                steps.Add(new DiffStep(steps.Count, key, e.EventId));
            }
        }
        return steps;
    }

    private static string ActivityName(Dictionary<long, HistoryEvent> byId, long scheduledEventId) =>
        byId.TryGetValue(scheduledEventId, out var s) ? s.ActivityTaskScheduledEventAttributes?.ActivityType?.Name ?? "?" : "?";

    private static List<DiffActivity> Activities(IReadOnlyList<HistoryEvent> a, IReadOnlyList<HistoryEvent> b)
    {
        var ta = Tally(a);
        var tb = Tally(b);
        return [.. ta.Keys.Union(tb.Keys).OrderBy(k => k, StringComparer.Ordinal).Select(type =>
        {
            var x = ta.GetValueOrDefault(type);
            var y = tb.GetValueOrDefault(type);
            return new DiffActivity(type, x.Count, y.Count, x.Failed, y.Failed);
        })];
    }

    private static Dictionary<string, (int Count, int Failed)> Tally(IReadOnlyList<HistoryEvent> events)
    {
        var byId = events.ToDictionary(e => e.EventId);
        var tally = new Dictionary<string, (int Count, int Failed)>(StringComparer.Ordinal);
        foreach (var e in events)
        {
            if (e.EventType == EventType.ActivityTaskScheduled)
            {
                string type = e.ActivityTaskScheduledEventAttributes.ActivityType?.Name ?? "?";
                var t = tally.GetValueOrDefault(type);
                tally[type] = (t.Count + 1, t.Failed);
            }
            else if (e.EventType is EventType.ActivityTaskFailed or EventType.ActivityTaskTimedOut)
            {
                long scheduled = e.EventType == EventType.ActivityTaskFailed
                    ? e.ActivityTaskFailedEventAttributes.ScheduledEventId : e.ActivityTaskTimedOutEventAttributes.ScheduledEventId;
                string type = ActivityName(byId, scheduled);
                var t = tally.GetValueOrDefault(type);
                tally[type] = (t.Count, t.Failed + 1);
            }
        }
        return tally;
    }

    private static WorkflowExecutionStartedEventAttributes? Started(IReadOnlyList<HistoryEvent> events) =>
        events.Count > 0 && events[0].EventType == EventType.WorkflowExecutionStarted ? events[0].WorkflowExecutionStartedEventAttributes : null;

    private static string Outcome(IReadOnlyList<HistoryEvent> events, Temporalio.Api.Workflow.V1.WorkflowExecutionInfo info) =>
        info.Status == WorkflowExecutionStatus.Running ? "(sürüyor)" : events.Count > 0 ? WorkflowOutcome.Of(events[^1]).Text : "";

    /// <summary>Son tamamlanan workflow task'ını işleyen worker'ın build kimliği (sürüm farkını görmek için); yoksa boş.</summary>
    private static string BuildOf(IReadOnlyList<HistoryEvent> events)
    {
        for (int i = events.Count - 1; i >= 0; i--)
        {
            if (events[i].EventType == EventType.WorkflowTaskCompleted && events[i].WorkflowTaskCompletedEventAttributes is { } c)
            {
#pragma warning disable CS0612 // eski alan: bazı SDK'lar build kimliğini yalnızca burada bildirir
                string build = c.WorkerVersion?.BuildId is { Length: > 0 } v ? v : c.BinaryChecksum;
#pragma warning restore CS0612
                return build ?? "";
            }
        }
        return "";
    }

    private static string Duration(Temporalio.Api.Workflow.V1.WorkflowExecutionInfo info) =>
        info.StartTime is { } s && info.CloseTime is { } c ? TimelineLayout.Span(c.ToDateTimeOffset() - s.ToDateTimeOffset()) : "(sürüyor)";
}
