using System.Globalization;
using System.Text;
using Temporalio.Api.Enums.V1;
using Temporalio.Api.History.V1;

namespace Seyir.Ui.Services;

/// <summary>Gruplanmış geçmişteki bir satırın türü.</summary>
public enum HistoryKind
{
    Workflow,
    WorkflowTask,
    Activity,
    Timer,
    Child,
    Nexus,
    Signal,
    ExternalSignal,
    ExternalCancel,
    Update,
    Marker,
    Other,
}

/// <summary>
/// Gruplanmış geçmişin bir satırı: bir activity, timer, child, signal gönderimi ya da update'in bütün olayları (planlandı →
/// başladı → bitti) tek satırda; tek olaylık işler (alınan signal, marker, workflow başlangıcı/kapanışı) de kendi satırında.
/// </summary>
public sealed class HistoryItem
{
    public required HistoryKind Kind { get; init; }

    /// <summary>Başlık: activity/child tipi, timer kimliği, signal adı, update adı ya da olay adı.</summary>
    public required string Title { get; set; }

    /// <summary>İkincil bilgi: activity kimliği, timer süresi, hedef workflow vb.</summary>
    public string? Detail { get; set; }

    /// <summary>Son durum metni (ör. "Tamamlandı", "Hata", "Çalışıyor").</summary>
    public string State { get; set; } = "";

    /// <summary>Renk (<see cref="StatusText.Tone"/> ile aynı ekler).</summary>
    public string Tone { get; set; } = "muted";

    /// <summary>İş henüz bitmedi (activity çalışıyor, timer bekliyor, child sürüyor…).</summary>
    public bool Open { get; set; }

    public DateTimeOffset? Start { get; set; }

    public DateTimeOffset? End { get; set; }

    /// <summary>Activity satırında activity kimliği (bekleyen activity bilgisiyle eşlemek için).</summary>
    public string? ActivityId { get; set; }

    /// <summary>Activity'nin son başlayan denemesi (0: başlamadı ya da anlamsız).</summary>
    public int Attempt { get; set; }

    /// <summary>Hata zinciri (tip, mesaj, yığın izi); yoksa null.</summary>
    public string? Failure { get; set; }

    /// <summary>Child workflow'un kimliği ve run'ı (başladıysa) ve namespace'i.</summary>
    public (string WorkflowId, string RunId, string? Namespace)? Child { get; set; }

    public List<HistoryEvent> Events { get; } = [];

    public long FirstEventId => Events[0].EventId;

    public long LastEventId => Events[^1].EventId;

    public HistoryEvent LastEvent => Events[^1];

    public TimeSpan? Duration => Start is { } s && End is { } e ? e - s : null;

    /// <summary>Arama kutusu için birleşik metin.</summary>
    public string SearchText => $"{Title} {Detail} {State} {HistoryGroups.KindLabel(Kind)} {Failure}";
}

/// <summary>Olay tiplerinin Türkçe adları ve geçmişin gruplanması.</summary>
public static class HistoryGroups
{
    /// <summary>
    /// Olayları satırlara toplar. Başarılı workflow task'ları (her adımda planlandı/başladı/tamamlandı üçlüsü) varsayılan olarak
    /// gizlenir; hata ya da zaman aşımıyla biten workflow task'ları her zaman satır olur.
    /// </summary>
    public static IReadOnlyList<HistoryItem> Build(IReadOnlyList<HistoryEvent> events, bool includeWorkflowTasks = false)
    {
        ArgumentNullException.ThrowIfNull(events);
        var items = new List<HistoryItem>();
        var open = new Dictionary<long, HistoryItem>(); // başlatan olayın kimliği -> satır
        var workflowTasks = new Dictionary<long, HistoryItem>();
        foreach (var e in events)
        {
            var time = e.EventTime?.ToDateTimeOffset();
            switch (e.EventType)
            {
                // ---------------------------------------------------------------- activity
                case EventType.ActivityTaskScheduled:
                {
                    var a = e.ActivityTaskScheduledEventAttributes;
                    var item = Add(items, HistoryKind.Activity, a.ActivityType?.Name ?? "activity", e, time);
                    (item.Detail, item.State, item.Tone, item.Open) = ($"#{a.ActivityId}", "Planlandı", "muted", true);
                    item.ActivityId = a.ActivityId;
                    open[e.EventId] = item;
                    break;
                }
                case EventType.ActivityTaskStarted when Find(open, e.ActivityTaskStartedEventAttributes.ScheduledEventId, e) is { } item:
                    (item.State, item.Tone, item.Attempt) = ("Çalışıyor", "running", e.ActivityTaskStartedEventAttributes.Attempt);
                    break;
                case EventType.ActivityTaskCompleted when Find(open, e.ActivityTaskCompletedEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "Tamamlandı", "ok", time);
                    break;
                case EventType.ActivityTaskFailed when Find(open, e.ActivityTaskFailedEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "Hata", "fail", time);
                    item.Failure = WorkflowOutcome.FailureText(e.ActivityTaskFailedEventAttributes.Failure);
                    break;
                case EventType.ActivityTaskTimedOut when Find(open, e.ActivityTaskTimedOutEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "Zaman aşımı", "fail", time);
                    item.Failure = WorkflowOutcome.FailureText(e.ActivityTaskTimedOutEventAttributes.Failure);
                    break;
                case EventType.ActivityTaskCancelRequested when Find(open, e.ActivityTaskCancelRequestedEventAttributes.ScheduledEventId, e) is { } item:
                    (item.State, item.Tone) = ("İptal istendi", "warn");
                    break;
                case EventType.ActivityTaskCanceled when Find(open, e.ActivityTaskCanceledEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "İptal edildi", "warn", time);
                    break;

                // ---------------------------------------------------------------- timer
                case EventType.TimerStarted:
                {
                    var a = e.TimerStartedEventAttributes;
                    var item = Add(items, HistoryKind.Timer, a.TimerId, e, time);
                    (item.Detail, item.State, item.Tone, item.Open) =
                        (a.StartToFireTimeout is { } d ? UiClock.Brief(d.ToTimeSpan()) : null, "Bekliyor", "running", true);
                    open[e.EventId] = item;
                    break;
                }
                case EventType.TimerFired when Find(open, e.TimerFiredEventAttributes.StartedEventId, e) is { } item:
                    Close(item, "Doldu", "ok", time);
                    break;
                case EventType.TimerCanceled when Find(open, e.TimerCanceledEventAttributes.StartedEventId, e) is { } item:
                    Close(item, "İptal edildi", "warn", time);
                    break;

                // ---------------------------------------------------------------- child
                case EventType.StartChildWorkflowExecutionInitiated:
                {
                    var a = e.StartChildWorkflowExecutionInitiatedEventAttributes;
                    var item = Add(items, HistoryKind.Child, a.WorkflowType?.Name ?? "child", e, time);
                    (item.Detail, item.State, item.Tone, item.Open) = (a.WorkflowId, "Başlatılıyor", "muted", true);
                    item.Child = (a.WorkflowId, "", a.Namespace is { Length: > 0 } ns ? ns : null);
                    open[e.EventId] = item;
                    break;
                }
                case EventType.StartChildWorkflowExecutionFailed when Find(open, e.StartChildWorkflowExecutionFailedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Başlatılamadı", "fail", time);
                    item.Failure = e.StartChildWorkflowExecutionFailedEventAttributes.Cause.ToString();
                    break;
                case EventType.ChildWorkflowExecutionStarted when Find(open, e.ChildWorkflowExecutionStartedEventAttributes.InitiatedEventId, e) is { } item:
                    (item.State, item.Tone) = ("Çalışıyor", "running");
                    if (item.Child is { } c && e.ChildWorkflowExecutionStartedEventAttributes.WorkflowExecution is { } started)
                    {
                        item.Child = (started.WorkflowId, started.RunId, c.Namespace);
                    }
                    break;
                case EventType.ChildWorkflowExecutionCompleted when Find(open, e.ChildWorkflowExecutionCompletedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Tamamlandı", "ok", time);
                    break;
                case EventType.ChildWorkflowExecutionFailed when Find(open, e.ChildWorkflowExecutionFailedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Hata", "fail", time);
                    item.Failure = WorkflowOutcome.FailureText(e.ChildWorkflowExecutionFailedEventAttributes.Failure);
                    break;
                case EventType.ChildWorkflowExecutionTimedOut when Find(open, e.ChildWorkflowExecutionTimedOutEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Zaman aşımı", "fail", time);
                    break;
                case EventType.ChildWorkflowExecutionCanceled when Find(open, e.ChildWorkflowExecutionCanceledEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "İptal edildi", "warn", time);
                    break;
                case EventType.ChildWorkflowExecutionTerminated when Find(open, e.ChildWorkflowExecutionTerminatedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Sonlandırıldı", "warn", time);
                    break;

                // ---------------------------------------------------------------- Nexus işlemi
                case EventType.NexusOperationScheduled:
                {
                    var a = e.NexusOperationScheduledEventAttributes;
                    var item = Add(items, HistoryKind.Nexus, $"{a.Service}/{a.Operation}", e, time);
                    (item.Detail, item.State, item.Tone, item.Open) = (a.Endpoint, "Planlandı", "muted", true);
                    open[e.EventId] = item;
                    break;
                }
                case EventType.NexusOperationStarted when Find(open, e.NexusOperationStartedEventAttributes.ScheduledEventId, e) is { } item:
                    (item.State, item.Tone) = ("Çalışıyor", "running");
                    break;
                case EventType.NexusOperationCompleted when Find(open, e.NexusOperationCompletedEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "Tamamlandı", "ok", time);
                    break;
                case EventType.NexusOperationFailed when Find(open, e.NexusOperationFailedEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "Hata", "fail", time);
                    item.Failure = WorkflowOutcome.FailureText(e.NexusOperationFailedEventAttributes.Failure);
                    break;
                case EventType.NexusOperationTimedOut when Find(open, e.NexusOperationTimedOutEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "Zaman aşımı", "fail", time);
                    item.Failure = WorkflowOutcome.FailureText(e.NexusOperationTimedOutEventAttributes.Failure);
                    break;
                case EventType.NexusOperationCanceled when Find(open, e.NexusOperationCanceledEventAttributes.ScheduledEventId, e) is { } item:
                    Close(item, "İptal edildi", "warn", time);
                    break;
                case EventType.NexusOperationCancelRequested when Find(open, e.NexusOperationCancelRequestedEventAttributes.ScheduledEventId, e) is { } item:
                    MarkCancel(item, "İptal istendi");
                    break;
                // İptalin iletilmesi işlemin bittiği anlamına gelmez; işlemin sonucu önce gelmiş de olabilir.
                case EventType.NexusOperationCancelRequestCompleted when Find(open, e.NexusOperationCancelRequestCompletedEventAttributes.ScheduledEventId, e) is { } item:
                    MarkCancel(item, "İptal iletildi");
                    break;
                case EventType.NexusOperationCancelRequestFailed when Find(open, e.NexusOperationCancelRequestFailedEventAttributes.ScheduledEventId, e) is { } item:
                    MarkCancel(item, "İptal iletilemedi");
                    break;

                // ---------------------------------------------------------------- dışarıya signal / iptal isteği
                case EventType.SignalExternalWorkflowExecutionInitiated:
                {
                    var a = e.SignalExternalWorkflowExecutionInitiatedEventAttributes;
                    var item = Add(items, HistoryKind.ExternalSignal, a.SignalName, e, time);
                    (item.Detail, item.State, item.Tone, item.Open) = ($"→ {a.WorkflowExecution?.WorkflowId}", "Gönderiliyor", "muted", true);
                    open[e.EventId] = item;
                    break;
                }
                case EventType.ExternalWorkflowExecutionSignaled when Find(open, e.ExternalWorkflowExecutionSignaledEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Teslim edildi", "ok", time);
                    break;
                case EventType.SignalExternalWorkflowExecutionFailed when Find(open, e.SignalExternalWorkflowExecutionFailedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "Teslim edilemedi", "fail", time);
                    item.Failure = e.SignalExternalWorkflowExecutionFailedEventAttributes.Cause.ToString();
                    break;
                case EventType.RequestCancelExternalWorkflowExecutionInitiated:
                {
                    var a = e.RequestCancelExternalWorkflowExecutionInitiatedEventAttributes;
                    var item = Add(items, HistoryKind.ExternalCancel, a.WorkflowExecution?.WorkflowId ?? "", e, time);
                    (item.State, item.Tone, item.Open) = ("İsteniyor", "muted", true);
                    open[e.EventId] = item;
                    break;
                }
                case EventType.ExternalWorkflowExecutionCancelRequested when Find(open, e.ExternalWorkflowExecutionCancelRequestedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "İletildi", "ok", time);
                    break;
                case EventType.RequestCancelExternalWorkflowExecutionFailed when Find(open, e.RequestCancelExternalWorkflowExecutionFailedEventAttributes.InitiatedEventId, e) is { } item:
                    Close(item, "İletilemedi", "fail", time);
                    item.Failure = e.RequestCancelExternalWorkflowExecutionFailedEventAttributes.Cause.ToString();
                    break;

                // ---------------------------------------------------------------- update
                case EventType.WorkflowExecutionUpdateAccepted:
                {
                    var a = e.WorkflowExecutionUpdateAcceptedEventAttributes;
                    var item = Add(items, HistoryKind.Update, a.AcceptedRequest?.Input?.Name ?? "update", e, time);
                    (item.Detail, item.State, item.Tone, item.Open) = (a.ProtocolInstanceId, "Kabul edildi", "running", true);
                    open[e.EventId] = item;
                    break;
                }
                case EventType.WorkflowExecutionUpdateCompleted when Find(open, e.WorkflowExecutionUpdateCompletedEventAttributes.AcceptedEventId, e) is { } item:
                    if (e.WorkflowExecutionUpdateCompletedEventAttributes.Outcome?.Failure is { } updateFailure)
                    {
                        Close(item, "Hata", "fail", time);
                        item.Failure = WorkflowOutcome.FailureText(updateFailure);
                    }
                    else
                    {
                        Close(item, "Tamamlandı", "ok", time);
                    }
                    break;

                // ---------------------------------------------------------------- workflow task
                case EventType.WorkflowTaskScheduled:
                {
                    var item = new HistoryItem { Kind = HistoryKind.WorkflowTask, Title = "Workflow task", State = "Planlandı", Open = true, Start = time };
                    item.Events.Add(e);
                    workflowTasks[e.EventId] = item;
                    if (includeWorkflowTasks)
                    {
                        items.Add(item);
                    }
                    break;
                }
                case EventType.WorkflowTaskStarted when workflowTasks.GetValueOrDefault(e.WorkflowTaskStartedEventAttributes.ScheduledEventId) is { } item:
                    item.Events.Add(e);
                    (item.State, item.Tone) = ("Çalışıyor", "running");
                    item.Detail = e.WorkflowTaskStartedEventAttributes.Identity is { Length: > 0 } worker ? worker : null;
                    break;
                case EventType.WorkflowTaskCompleted when workflowTasks.GetValueOrDefault(e.WorkflowTaskCompletedEventAttributes.ScheduledEventId) is { } item:
                    item.Events.Add(e);
                    Close(item, "Tamamlandı", "ok", time);
                    break;
                case EventType.WorkflowTaskFailed when workflowTasks.GetValueOrDefault(e.WorkflowTaskFailedEventAttributes.ScheduledEventId) is { } item:
                {
                    var a = e.WorkflowTaskFailedEventAttributes;
                    item.Events.Add(e);
                    Close(item, $"Hata · {WorkflowTaskCause(a.Cause)}", "fail", time);
                    item.Failure = WorkflowOutcome.FailureText(a.Failure);
                    Surface(items, item);
                    break;
                }
                case EventType.WorkflowTaskTimedOut when workflowTasks.GetValueOrDefault(e.WorkflowTaskTimedOutEventAttributes.ScheduledEventId) is { } item:
                    item.Events.Add(e);
                    Close(item, $"Zaman aşımı · {e.WorkflowTaskTimedOutEventAttributes.TimeoutType}", "fail", time);
                    Surface(items, item);
                    break;

                // ---------------------------------------------------------------- tek olaylık satırlar
                case EventType.WorkflowExecutionStarted:
                {
                    var a = e.WorkflowExecutionStartedEventAttributes;
                    var item = Add(items, HistoryKind.Workflow, Label(e.EventType), e, time);
                    (item.Detail, item.State, item.Tone, item.End) = (a.Identity is { Length: > 0 } id ? id : null, "Başladı", "running", time);
                    break;
                }
                case EventType.WorkflowExecutionSignaled:
                {
                    var a = e.WorkflowExecutionSignaledEventAttributes;
                    var item = Add(items, HistoryKind.Signal, a.SignalName, e, time);
                    (item.Detail, item.State, item.Tone, item.End) = (a.Identity is { Length: > 0 } id ? id : null, "Alındı", "violet", time);
                    break;
                }
                case EventType.MarkerRecorded:
                {
                    var item = Add(items, HistoryKind.Marker, e.MarkerRecordedEventAttributes.MarkerName, e, time);
                    (item.State, item.End) = ("Kaydedildi", time);
                    break;
                }
                default:
                {
                    var item = Add(items, IsClose(e.EventType) || e.EventType == EventType.WorkflowExecutionCancelRequested ? HistoryKind.Workflow : HistoryKind.Other,
                        Label(e.EventType), e, time);
                    item.End = time;
                    (item.State, item.Tone, item.Detail, item.Failure) = Single(e);
                    break;
                }
            }
        }
        return items;
    }

    /// <summary>Satır türünün adı.</summary>
    public static string KindLabel(HistoryKind kind) => kind switch
    {
        HistoryKind.Workflow => "Workflow",
        HistoryKind.WorkflowTask => "Workflow task",
        HistoryKind.Activity => "Activity",
        HistoryKind.Timer => "Timer",
        HistoryKind.Child => "Child workflow",
        HistoryKind.Nexus => "Nexus işlemi",
        HistoryKind.Signal => "Signal",
        HistoryKind.ExternalSignal => "Signal gönderimi",
        HistoryKind.ExternalCancel => "İptal isteği",
        HistoryKind.Update => "Update",
        HistoryKind.Marker => "Marker",
        _ => "Olay",
    };

    /// <summary>Olay tipinin Türkçe adı; listede olmayan tip için enum adı.</summary>
    public static string Label(EventType type) => Labels.GetValueOrDefault(type) ?? type.ToString();

    /// <summary>Olayın kısa konusu (activity tipi, timer, signal adı…); reset noktası etiketlerinde kullanılır.</summary>
    public static string Subject(HistoryEvent e)
    {
        ArgumentNullException.ThrowIfNull(e);
        return e.EventType switch
        {
            EventType.ActivityTaskScheduled => e.ActivityTaskScheduledEventAttributes.ActivityType?.Name ?? "",
            EventType.TimerStarted => e.TimerStartedEventAttributes.TimerId,
            EventType.TimerFired => e.TimerFiredEventAttributes.TimerId,
            EventType.WorkflowExecutionSignaled => e.WorkflowExecutionSignaledEventAttributes.SignalName,
            EventType.StartChildWorkflowExecutionInitiated => e.StartChildWorkflowExecutionInitiatedEventAttributes.WorkflowType?.Name ?? "",
            EventType.NexusOperationScheduled => $"{e.NexusOperationScheduledEventAttributes.Service}/{e.NexusOperationScheduledEventAttributes.Operation}",
            EventType.MarkerRecorded => e.MarkerRecordedEventAttributes.MarkerName,
            _ => "",
        };
    }

    /// <summary>
    /// Reset noktaları (tamamlanan workflow task'lar), her biri hemen öncesindeki olayla etiketlenir: kullanıcı hangi adımdan sonraya
    /// döneceğini kimlikten değil olaydan anlar (ör. "#18 · Activity tamamlandı: ReserveAsync").
    /// </summary>
    public static IReadOnlyList<(long EventId, DateTimeOffset? Time, string After)> ResetPoints(IReadOnlyList<HistoryEvent> events)
    {
        ArgumentNullException.ThrowIfNull(events);
        var byId = new Dictionary<long, HistoryEvent>(events.Count);
        var points = new List<(long, DateTimeOffset?, string)>();
        HistoryEvent? trigger = null;
        foreach (var e in events)
        {
            byId[e.EventId] = e;
            if (e.EventType == EventType.WorkflowTaskCompleted)
            {
                points.Add((e.EventId, e.EventTime?.ToDateTimeOffset(), trigger is null ? "" : Describe(trigger, byId)));
            }
            else if (e.EventType is not (EventType.WorkflowTaskScheduled or EventType.WorkflowTaskStarted or EventType.WorkflowTaskFailed
                     or EventType.WorkflowTaskTimedOut))
            {
                trigger = e;
            }
        }
        return points;
    }

    /// <summary>Olayın adı ve konusu; sonuç olaylarında (ör. activity tamamlandı) başlatan olayın konusu kullanılır.</summary>
    public static string Describe(HistoryEvent e, IReadOnlyDictionary<long, HistoryEvent> byId)
    {
        ArgumentNullException.ThrowIfNull(e);
        ArgumentNullException.ThrowIfNull(byId);
        long origin = e.EventType switch
        {
            EventType.ActivityTaskCompleted => e.ActivityTaskCompletedEventAttributes.ScheduledEventId,
            EventType.ActivityTaskFailed => e.ActivityTaskFailedEventAttributes.ScheduledEventId,
            EventType.ActivityTaskTimedOut => e.ActivityTaskTimedOutEventAttributes.ScheduledEventId,
            EventType.ActivityTaskCanceled => e.ActivityTaskCanceledEventAttributes.ScheduledEventId,
            EventType.ActivityTaskStarted => e.ActivityTaskStartedEventAttributes.ScheduledEventId,
            EventType.ChildWorkflowExecutionCompleted => e.ChildWorkflowExecutionCompletedEventAttributes.InitiatedEventId,
            EventType.ChildWorkflowExecutionFailed => e.ChildWorkflowExecutionFailedEventAttributes.InitiatedEventId,
            EventType.ChildWorkflowExecutionStarted => e.ChildWorkflowExecutionStartedEventAttributes.InitiatedEventId,
            EventType.NexusOperationStarted => e.NexusOperationStartedEventAttributes.ScheduledEventId,
            EventType.NexusOperationCompleted => e.NexusOperationCompletedEventAttributes.ScheduledEventId,
            EventType.NexusOperationFailed => e.NexusOperationFailedEventAttributes.ScheduledEventId,
            EventType.NexusOperationTimedOut => e.NexusOperationTimedOutEventAttributes.ScheduledEventId,
            EventType.NexusOperationCanceled => e.NexusOperationCanceledEventAttributes.ScheduledEventId,
            _ => 0,
        };
        string subject = Subject(origin > 0 && byId.TryGetValue(origin, out var start) ? start : e);
        return subject.Length == 0 ? Label(e.EventType) : $"{Label(e.EventType)}: {subject}";
    }

    private static HistoryItem Add(List<HistoryItem> items, HistoryKind kind, string title, HistoryEvent e, DateTimeOffset? time)
    {
        var item = new HistoryItem { Kind = kind, Title = title, Start = time };
        item.Events.Add(e);
        items.Add(item);
        return item;
    }

    /// <summary>Açık satırı bulur ve olayı ekler; başlatan olay geçmişte yoksa (kesilmiş geçmiş) null.</summary>
    private static HistoryItem? Find(Dictionary<long, HistoryItem> open, long startedBy, HistoryEvent e)
    {
        if (!open.TryGetValue(startedBy, out var item))
        {
            return null;
        }
        item.Events.Add(e);
        return item;
    }

    private static void Close(HistoryItem item, string state, string tone, DateTimeOffset? time) =>
        (item.State, item.Tone, item.Open, item.End) = (state, tone, false, time);

    private static void MarkCancel(HistoryItem item, string state)
    {
        if (item.Open)
        {
            (item.State, item.Tone) = (state, "warn");
        }
    }

    /// <summary>Gizli workflow task satırını (hata/zaman aşımı) listeye ekler.</summary>
    private static void Surface(List<HistoryItem> items, HistoryItem item)
    {
        if (!items.Contains(item))
        {
            items.Add(item);
        }
    }

    private static string WorkflowTaskCause(WorkflowTaskFailedCause cause) => cause switch
    {
        WorkflowTaskFailedCause.NonDeterministicError => "nondeterminism",
        WorkflowTaskFailedCause.WorkflowWorkerUnhandledFailure => "workflow kodunda istisna",
        WorkflowTaskFailedCause.UnhandledCommand => "işlenmemiş komut",
        WorkflowTaskFailedCause.ResetWorkflow => "reset",
        WorkflowTaskFailedCause.BadBinary => "hatalı binary",
        _ => cause.ToString(),
    };

    private static bool IsClose(EventType type) => type is EventType.WorkflowExecutionCompleted or EventType.WorkflowExecutionFailed
        or EventType.WorkflowExecutionTimedOut or EventType.WorkflowExecutionTerminated or EventType.WorkflowExecutionCanceled
        or EventType.WorkflowExecutionContinuedAsNew;

    /// <summary>Tek olaylık satırın durumu, rengi, ayrıntısı ve hatası.</summary>
    private static (string State, string Tone, string? Detail, string? Failure) Single(HistoryEvent e) => e.EventType switch
    {
        EventType.WorkflowExecutionCompleted => ("Tamamlandı", "ok", null, null),
        EventType.WorkflowExecutionFailed => ("Hata", "fail", null, WorkflowOutcome.FailureText(e.WorkflowExecutionFailedEventAttributes.Failure)),
        EventType.WorkflowExecutionTimedOut => ("Zaman aşımı", "fail", null, null),
        EventType.WorkflowExecutionTerminated => ("Sonlandırıldı", "warn", e.WorkflowExecutionTerminatedEventAttributes.Reason, null),
        EventType.WorkflowExecutionCanceled => ("İptal edildi", "warn", null, null),
        EventType.WorkflowExecutionContinuedAsNew => ("Yeni run", "violet", e.WorkflowExecutionContinuedAsNewEventAttributes.NewExecutionRunId, null),
        EventType.WorkflowExecutionCancelRequested => ("İstendi", "warn", e.WorkflowExecutionCancelRequestedEventAttributes.Cause, null),
        _ => ("", "muted", null, null),
    };

    private static readonly Dictionary<EventType, string> Labels = new()
    {
        [EventType.WorkflowExecutionStarted] = "Workflow başladı",
        [EventType.WorkflowExecutionCompleted] = "Workflow tamamlandı",
        [EventType.WorkflowExecutionFailed] = "Workflow hata ile bitti",
        [EventType.WorkflowExecutionTimedOut] = "Workflow zaman aşımı",
        [EventType.WorkflowExecutionTerminated] = "Workflow sonlandırıldı",
        [EventType.WorkflowExecutionCanceled] = "Workflow iptal edildi",
        [EventType.WorkflowExecutionContinuedAsNew] = "Yeni run ile sürdü",
        [EventType.WorkflowExecutionCancelRequested] = "İptal istendi",
        [EventType.WorkflowExecutionSignaled] = "Signal alındı",
        [EventType.WorkflowExecutionPaused] = "Workflow duraklatıldı",
        [EventType.WorkflowExecutionUnpaused] = "Workflow sürdürüldü",
        [EventType.WorkflowExecutionTimeSkippingTransitioned] = "Zaman atlama durumu değişti",
        [EventType.WorkflowExecutionOptionsUpdated] = "Workflow seçenekleri güncellendi",
        [EventType.WorkflowPropertiesModified] = "Workflow özellikleri değişti",
        [EventType.WorkflowPropertiesModifiedExternally] = "Workflow özellikleri dışarıdan değişti",
        [EventType.UpsertWorkflowSearchAttributes] = "Search attribute'lar güncellendi",
        [EventType.WorkflowTaskScheduled] = "Workflow task planlandı",
        [EventType.WorkflowTaskStarted] = "Workflow task başladı",
        [EventType.WorkflowTaskCompleted] = "Workflow task tamamlandı",
        [EventType.WorkflowTaskFailed] = "Workflow task hatası",
        [EventType.WorkflowTaskTimedOut] = "Workflow task zaman aşımı",
        [EventType.ActivityTaskScheduled] = "Activity planlandı",
        [EventType.ActivityTaskStarted] = "Activity başladı",
        [EventType.ActivityTaskCompleted] = "Activity tamamlandı",
        [EventType.ActivityTaskFailed] = "Activity hatası",
        [EventType.ActivityTaskTimedOut] = "Activity zaman aşımı",
        [EventType.ActivityTaskCancelRequested] = "Activity iptali istendi",
        [EventType.ActivityTaskCanceled] = "Activity iptal edildi",
        [EventType.ActivityPropertiesModifiedExternally] = "Activity özellikleri dışarıdan değişti",
        [EventType.TimerStarted] = "Timer başladı",
        [EventType.TimerFired] = "Timer doldu",
        [EventType.TimerCanceled] = "Timer iptal edildi",
        [EventType.StartChildWorkflowExecutionInitiated] = "Child başlatılıyor",
        [EventType.StartChildWorkflowExecutionFailed] = "Child başlatılamadı",
        [EventType.ChildWorkflowExecutionStarted] = "Child başladı",
        [EventType.ChildWorkflowExecutionCompleted] = "Child tamamlandı",
        [EventType.ChildWorkflowExecutionFailed] = "Child hata ile bitti",
        [EventType.ChildWorkflowExecutionCanceled] = "Child iptal edildi",
        [EventType.ChildWorkflowExecutionTimedOut] = "Child zaman aşımı",
        [EventType.ChildWorkflowExecutionTerminated] = "Child sonlandırıldı",
        [EventType.NexusOperationScheduled] = "Nexus işlemi planlandı",
        [EventType.NexusOperationStarted] = "Nexus işlemi başladı",
        [EventType.NexusOperationCompleted] = "Nexus işlemi tamamlandı",
        [EventType.NexusOperationFailed] = "Nexus işlemi hatası",
        [EventType.NexusOperationTimedOut] = "Nexus işlemi zaman aşımı",
        [EventType.NexusOperationCanceled] = "Nexus işlemi iptal edildi",
        [EventType.NexusOperationCancelRequested] = "Nexus işleminin iptali istendi",
        [EventType.NexusOperationCancelRequestCompleted] = "Nexus iptal isteği iletildi",
        [EventType.NexusOperationCancelRequestFailed] = "Nexus iptal isteği iletilemedi",
        [EventType.SignalExternalWorkflowExecutionInitiated] = "Signal gönderiliyor",
        [EventType.SignalExternalWorkflowExecutionFailed] = "Signal gönderilemedi",
        [EventType.ExternalWorkflowExecutionSignaled] = "Signal teslim edildi",
        [EventType.RequestCancelExternalWorkflowExecutionInitiated] = "Dış workflow iptali isteniyor",
        [EventType.RequestCancelExternalWorkflowExecutionFailed] = "Dış workflow iptali iletilemedi",
        [EventType.ExternalWorkflowExecutionCancelRequested] = "Dış workflow iptali iletildi",
        [EventType.MarkerRecorded] = "Marker kaydedildi",
        [EventType.WorkflowExecutionUpdateAdmitted] = "Update alındı",
        [EventType.WorkflowExecutionUpdateAccepted] = "Update kabul edildi",
        [EventType.WorkflowExecutionUpdateRejected] = "Update reddedildi",
        [EventType.WorkflowExecutionUpdateCompleted] = "Update tamamlandı",
    };

    /// <summary>
    /// Olaylar JSON dizisi olarak: kimlik, zaman, tip ve okunur payload'larla öznitelikler (<see cref="PayloadText.AttributesOf"/>).
    /// İndirme ve JSON görünümü içindir; Temporal'ın ham proto JSON'u değildir.
    /// </summary>
    public static string Json(IEnumerable<HistoryEvent> events)
    {
        ArgumentNullException.ThrowIfNull(events);
        var json = new StringBuilder("[");
        bool first = true;
        foreach (var e in events)
        {
            json.Append(first ? "\n" : ",\n");
            first = false;
            string attributes = PayloadText.AttributesOf(e);
            json.Append("  { \"eventId\": ").Append(e.EventId.ToString(CultureInfo.InvariantCulture))
                .Append(", \"eventTime\": \"").Append(e.EventTime?.ToDateTimeOffset().ToString("O", CultureInfo.InvariantCulture) ?? "")
                .Append("\", \"eventType\": \"").Append(e.EventType.ToString())
                .Append("\", \"attributes\": ").Append(attributes.Length == 0 ? "null" : Indent(attributes)).Append(" }");
        }
        return json.Append(first ? "]" : "\n]").ToString();
    }

    private static string Indent(string json) => json.Replace("\n", "\n  ", StringComparison.Ordinal);
}
