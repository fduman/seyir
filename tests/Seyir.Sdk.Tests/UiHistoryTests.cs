extern alias protocol;
using System.Text.Json;
using Google.Protobuf.WellKnownTypes;
using Grpc.Net.Client;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.History.V1;
using Seyir.Ui.Services;
using Temporalio.Client;
using Failure = protocol::Temporalio.Api.Failure.V1.Failure;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün geçmiş görünümü: olayların gruplanması, reset noktası etiketleri, JSON ve canlı izleme (long poll).</summary>
public sealed class UiHistoryTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 3, 9, 0, 0, TimeSpan.Zero);

    private static HistoryEvent E(long id, EventType type, int seconds, Action<HistoryEvent>? set = null)
    {
        var e = new HistoryEvent { EventId = id, EventType = type, EventTime = Timestamp.FromDateTimeOffset(T0.AddSeconds(seconds)) };
        set?.Invoke(e);
        return e;
    }

    /// <summary>Başlangıç, başarılı bir adım, üç denemede biten activity, timer, signal, nondeterminism ile düşen workflow task, child.</summary>
    private static List<HistoryEvent> Sample() =>
    [
        E(1, EventType.WorkflowExecutionStarted, 0, e => e.WorkflowExecutionStartedEventAttributes = new() { Identity = "cli" }),
        E(2, EventType.WorkflowTaskScheduled, 0, e => e.WorkflowTaskScheduledEventAttributes = new()),
        E(3, EventType.WorkflowTaskStarted, 0, e => e.WorkflowTaskStartedEventAttributes = new() { ScheduledEventId = 2, Identity = "w1" }),
        E(4, EventType.WorkflowTaskCompleted, 1, e => e.WorkflowTaskCompletedEventAttributes = new() { ScheduledEventId = 2 }),
        E(5, EventType.ActivityTaskScheduled, 1, e => e.ActivityTaskScheduledEventAttributes = new() { ActivityId = "1", ActivityType = new() { Name = "Charge" } }),
        E(6, EventType.TimerStarted, 1, e => e.TimerStartedEventAttributes = new() { TimerId = "bekle", StartToFireTimeout = Duration.FromTimeSpan(TimeSpan.FromMinutes(5)) }),
        E(7, EventType.ActivityTaskStarted, 2, e => e.ActivityTaskStartedEventAttributes = new() { ScheduledEventId = 5, Attempt = 3 }),
        E(8, EventType.ActivityTaskCompleted, 4, e => e.ActivityTaskCompletedEventAttributes = new() { ScheduledEventId = 5, StartedEventId = 7 }),
        E(9, EventType.WorkflowTaskScheduled, 4, e => e.WorkflowTaskScheduledEventAttributes = new()),
        E(10, EventType.WorkflowTaskStarted, 4, e => e.WorkflowTaskStartedEventAttributes = new() { ScheduledEventId = 9 }),
        E(11, EventType.WorkflowTaskFailed, 5, e => e.WorkflowTaskFailedEventAttributes = new()
        {
            ScheduledEventId = 9, Cause = WorkflowTaskFailedCause.NonDeterministicError, Failure = new Failure { Message = "komut uyuşmadı" },
        }),
        E(12, EventType.WorkflowExecutionSignaled, 6, e => e.WorkflowExecutionSignaledEventAttributes = new() { SignalName = "onay" }),
        E(13, EventType.StartChildWorkflowExecutionInitiated, 7, e => e.StartChildWorkflowExecutionInitiatedEventAttributes = new()
        {
            WorkflowId = "child-1", WorkflowType = new() { Name = "Fatura" }, Namespace = "diger",
        }),
        E(14, EventType.ChildWorkflowExecutionStarted, 8, e => e.ChildWorkflowExecutionStartedEventAttributes = new()
        {
            InitiatedEventId = 13, WorkflowExecution = new() { WorkflowId = "child-1", RunId = "r-child" },
        }),
        E(15, EventType.ActivityTaskCompleted, 9, e => e.ActivityTaskCompletedEventAttributes = new() { ScheduledEventId = 99 }),
    ];

    [Fact]
    public void Events_are_grouped_into_one_row_per_operation()
    {
        var items = HistoryGroups.Build(Sample());
        Assert.Equal(
            [HistoryKind.Workflow, HistoryKind.Activity, HistoryKind.Timer, HistoryKind.WorkflowTask, HistoryKind.Signal, HistoryKind.Child, HistoryKind.Other],
            items.Select(i => i.Kind));

        var activity = items[1];
        Assert.Equal(("Charge", "#1", "Tamamlandı", "ok", 3, false), (activity.Title, activity.Detail, activity.State, activity.Tone, activity.Attempt, activity.Open));
        Assert.Equal([5L, 7L, 8L], activity.Events.Select(e => e.EventId));
        Assert.Equal(TimeSpan.FromSeconds(3), activity.Duration);

        var timer = items[2];
        Assert.Equal(("bekle", "5 dk", "Bekliyor", true), (timer.Title, timer.Detail, timer.State, timer.Open));

        var task = items[3]; // başarılı adım gizli, nondeterminism ile düşen görünür
        Assert.Equal(("Hata · nondeterminism", "fail"), (task.State, task.Tone));
        Assert.Contains("komut uyuşmadı", task.Failure, StringComparison.Ordinal);
        Assert.Equal([9L, 10L, 11L], task.Events.Select(e => e.EventId));

        Assert.Equal(("onay", "Alındı"), (items[4].Title, items[4].State));
        Assert.Equal((("child-1", "r-child", "diger"), "Çalışıyor"), (items[5].Child!.Value, items[5].State));
        Assert.Equal("Activity tamamlandı", items[6].Title); // başlatanı geçmişte olmayan (kesilmiş geçmiş) olay kendi satırında
    }

    [Fact]
    public void Successful_workflow_tasks_appear_only_when_asked()
    {
        var items = HistoryGroups.Build(Sample(), includeWorkflowTasks: true);
        var tasks = items.Where(i => i.Kind == HistoryKind.WorkflowTask).ToList();
        Assert.Equal([("Tamamlandı", "w1"), ("Hata · nondeterminism", null)], tasks.Select(t => (t.State, t.Detail)));
    }

    [Fact]
    public void Reset_points_are_labelled_with_the_step_before_them()
    {
        var events = Sample();
        events.Add(E(16, EventType.WorkflowTaskScheduled, 10, e => e.WorkflowTaskScheduledEventAttributes = new()));
        events.Add(E(17, EventType.WorkflowTaskStarted, 10, e => e.WorkflowTaskStartedEventAttributes = new() { ScheduledEventId = 16 }));
        events.Add(E(18, EventType.WorkflowTaskCompleted, 11, e => e.WorkflowTaskCompletedEventAttributes = new() { ScheduledEventId = 16 }));
        var points = HistoryGroups.ResetPoints(events);
        Assert.Equal([(4L, "Workflow başladı"), (18L, "Activity tamamlandı")], points.Select(p => (p.EventId, p.After)));

        events.RemoveAt(14); // #15 (başlatanı olmayan tamamlanma) çıkınca son adım child başlangıcı olur
        Assert.Equal("Child başladı: Fatura", HistoryGroups.ResetPoints(events)[^1].After);
        var byId = events.ToDictionary(e => e.EventId);
        Assert.Equal("Activity tamamlandı: Charge", HistoryGroups.Describe(events[7], byId));
    }

    [Fact]
    public void History_json_is_valid_and_keeps_ids_types_and_attributes()
    {
        var events = Sample();
        using var doc = JsonDocument.Parse(HistoryGroups.Json(events));
        Assert.Equal(events.Count, doc.RootElement.GetArrayLength());
        var activity = doc.RootElement[4];
        Assert.Equal((5, "ActivityTaskScheduled", "Charge"), (activity.GetProperty("eventId").GetInt32(), activity.GetProperty("eventType").GetString(),
            activity.GetProperty("attributes").GetProperty("activityType").GetProperty("name").GetString()));
        Assert.Equal("[]", HistoryGroups.Json([]));
    }

    [Fact]
    public void Every_event_type_has_a_turkish_label()
    {
        var unnamed = System.Enum.GetValues<EventType>()
            .Where(t => t is not (EventType.Unspecified) && HistoryGroups.Label(t) == t.ToString()
                && !t.ToString().Contains("Nexus", StringComparison.Ordinal))
            .ToList();
        Assert.Empty(unnamed);
    }

    [Fact]
    public async Task The_ui_follows_new_events_with_a_long_poll_until_the_run_closes()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        using var cts = new CancellationTokenSource(TimeSpan.FromSeconds(60));
        var ct = cts.Token;
        string id = $"ui-live-{Guid.NewGuid():N}";
        var handle = await client.StartWorkflowAsync("UiLive", [], new WorkflowOptions(id, "ui-live-queue"));
        string run = handle.ResultRunId!;

        var read = await api.ReadHistoryAsync("default", id, run, 1000, ct);
        Assert.True(read.LastPageToken.IsEmpty); // tek sayfa: canlı izleme baştan okur
        // Son sayfa yeniden okunur ve devam jetonu gelir.
        var first = await api.WaitHistoryAsync("default", id, run, read.LastPageToken, ct);
        Assert.Equal(read.Events.Select(e => e.EventId), first.Events.Select(e => e.EventId));
        Assert.False(first.LastPageToken.IsEmpty);

        // Yeni olay yokken sunucu bekler; signal gelince yalnızca yeni olay döner.
        var waiting = api.WaitHistoryAsync("default", id, run, first.LastPageToken, ct);
        await Task.Delay(300, ct);
        Assert.False(waiting.IsCompleted);
        await api.SignalAsync("default", id, run, "merhaba", null, Guid.NewGuid().ToString(), ct);
        var signaled = await waiting;
        Assert.Equal(EventType.WorkflowExecutionSignaled, signaled.Events[0].EventType);
        Assert.Equal(read.Events[^1].EventId + 1, signaled.Events[0].EventId);

        // Run kapanınca kapanış olayı gelir ve jeton boşalır.
        var token = signaled.LastPageToken;
        await api.TerminateAsync("default", id, run, "bitti", ct);
        var events = new List<HistoryEvent>();
        while (!token.IsEmpty)
        {
            var page = await api.WaitHistoryAsync("default", id, run, token, ct);
            events.AddRange(page.Events);
            token = page.LastPageToken;
        }
        Assert.Equal(EventType.WorkflowExecutionTerminated, events[^1].EventType);
    }

    [Fact]
    public void Nexus_operation_is_one_row_and_a_late_cancel_receipt_does_not_reopen_it()
    {
        var events = new List<HistoryEvent>
        {
            E(5, EventType.NexusOperationScheduled, 0, e => e.NexusOperationScheduledEventAttributes = new() { Endpoint = "odeme", Service = "Payments", Operation = "charge" }),
            E(6, EventType.NexusOperationStarted, 1, e => e.NexusOperationStartedEventAttributes = new() { ScheduledEventId = 5 }),
            E(7, EventType.NexusOperationCancelRequested, 2, e => e.NexusOperationCancelRequestedEventAttributes = new() { ScheduledEventId = 5 }),
        };
        var item = Assert.Single(HistoryGroups.Build(events));
        Assert.Equal((HistoryKind.Nexus, "Payments/charge", "odeme", "İptal istendi", true), (item.Kind, item.Title, item.Detail, item.State, item.Open));
        events.Add(E(8, EventType.NexusOperationCompleted, 3, e => e.NexusOperationCompletedEventAttributes = new() { ScheduledEventId = 5 }));
        events.Add(E(9, EventType.NexusOperationCancelRequestCompleted, 4, e => e.NexusOperationCancelRequestCompletedEventAttributes = new() { ScheduledEventId = 5 }));
        item = Assert.Single(HistoryGroups.Build(events));
        Assert.Equal(("Tamamlandı", "ok", false, 5), (item.State, item.Tone, item.Open, item.Events.Count));
        Assert.Equal("Nexus işlemi tamamlandı: Payments/charge", HistoryGroups.Describe(events[3], events.ToDictionary(e => e.EventId)));
    }
}
