extern alias protocol;
using Google.Protobuf.WellKnownTypes;
using protocol::Temporalio.Api.Common.V1;
using protocol::Temporalio.Api.Enums.V1;
using protocol::Temporalio.Api.History.V1;
using protocol::Temporalio.Api.Workflow.V1;
using protocol::Temporalio.Api.WorkflowService.V1;
using Seyir.Ui.Services;

namespace Seyir.Sdk.Tests;

/// <summary>Zaman çizelgesinin yerleşimi ve run karşılaştırması (saf).</summary>
public sealed class UiTimelineTests
{
    private static readonly DateTimeOffset T0 = new(2026, 12, 3, 12, 0, 0, TimeSpan.Zero);

    private static HistoryItem Item(HistoryKind kind, double startSeconds, double? endSeconds, bool open = false) => new()
    {
        Kind = kind, Title = kind.ToString(), Start = T0.AddSeconds(startSeconds), End = endSeconds is { } e ? T0.AddSeconds(e) : null, Open = open,
    };

    [Fact]
    public void Bars_are_placed_on_the_runs_scale_and_open_work_reaches_now()
    {
        var items = new[]
        {
            Item(HistoryKind.Workflow, 0, null),            // workflow satırı çizilmez
            Item(HistoryKind.Activity, 0, 25),
            Item(HistoryKind.Timer, 50, 100),
            Item(HistoryKind.Activity, 90, null, open: true),
            Item(HistoryKind.Signal, 40, null),              // tek olay: nokta
            Item(HistoryKind.Activity, 10, 10.01),           // çok kısa: en az genişlik
        };
        var (rows, ticks, truncated) = TimelineLayout.Build(items, T0, T0.AddSeconds(100), T0.AddSeconds(95));
        Assert.False(truncated);
        Assert.Equal(5, rows.Count);
        Assert.Equal((0d, 25d, false), (rows[0].Left, rows[0].Width, rows[0].Point));
        Assert.Equal((50d, 50d), (rows[1].Left, rows[1].Width));
        Assert.Equal(90, rows[2].Left, 3);
        Assert.Equal(5, rows[2].Width, 3); // şimdiye (95 sn) kadar
        Assert.True(rows[3].Point);
        Assert.Equal(TimelineLayout.MinWidth, rows[4].Width);
        Assert.Equal(["0", "20 sn", "40 sn", "1 dk", "1 dk 20 sn", "1 dk 40 sn"], ticks.Select(t => t.Label));
    }

    [Fact]
    public void Durations_read_short()
    {
        Assert.Equal("850 ms", TimelineLayout.Span(TimeSpan.FromMilliseconds(850)));
        Assert.Equal("2 sa 5 dk", TimelineLayout.Span(TimeSpan.FromMinutes(125)));
        Assert.Equal("3 g", TimelineLayout.Span(TimeSpan.FromDays(3)));
    }

    private static HistoryEvent E(long id, EventType type, Action<HistoryEvent>? set = null)
    {
        var e = new HistoryEvent { EventId = id, EventType = type, EventTime = Timestamp.FromDateTimeOffset(T0.AddSeconds(id)) };
        set?.Invoke(e);
        return e;
    }

    private static List<HistoryEvent> Run(string input, bool fail)
    {
        var events = new List<HistoryEvent>
        {
            E(1, EventType.WorkflowExecutionStarted, e => e.WorkflowExecutionStartedEventAttributes = new()
            {
                Input = new Payloads { Payloads_ = { new Payload { Metadata = { ["encoding"] = Google.Protobuf.ByteString.CopyFromUtf8("json/plain") }, Data = Google.Protobuf.ByteString.CopyFromUtf8(input) } } },
            }),
            E(2, EventType.ActivityTaskScheduled, e => e.ActivityTaskScheduledEventAttributes = new() { ActivityType = new() { Name = "Reserve" } }),
            E(3, EventType.ActivityTaskCompleted, e => e.ActivityTaskCompletedEventAttributes = new() { ScheduledEventId = 2 }),
            E(4, EventType.ActivityTaskScheduled, e => e.ActivityTaskScheduledEventAttributes = new() { ActivityType = new() { Name = "Charge" } }),
        };
        events.Add(fail
            ? E(5, EventType.ActivityTaskFailed, e => e.ActivityTaskFailedEventAttributes = new() { ScheduledEventId = 4 })
            : E(5, EventType.ActivityTaskCompleted, e => e.ActivityTaskCompletedEventAttributes = new() { ScheduledEventId = 4 }));
        events.Add(E(6, fail ? EventType.WorkflowExecutionFailed : EventType.WorkflowExecutionCompleted, e =>
        {
            if (fail)
            {
                e.WorkflowExecutionFailedEventAttributes = new() { Failure = new() { Message = "kart reddedildi" } };
            }
            else
            {
                e.WorkflowExecutionCompletedEventAttributes = new();
            }
        }));
        return events;
    }

    private static DescribeWorkflowExecutionResponse Describe(WorkflowExecutionStatus status) => new()
    {
        WorkflowExecutionInfo = new WorkflowExecutionInfo
        {
            Execution = new() { WorkflowId = "pay", RunId = status.ToString() }, Type = new() { Name = "Payment" }, Status = status, TaskQueue = "orders",
            HistoryLength = 6, StartTime = Timestamp.FromDateTimeOffset(T0), CloseTime = Timestamp.FromDateTimeOffset(T0.AddSeconds(6)),
        },
    };

    [Fact]
    public void Run_diff_finds_the_first_step_where_two_runs_part()
    {
        var diff = RunDiff.Compare(Describe(WorkflowExecutionStatus.Completed), Run("{\"amount\":5}", fail: false),
            Describe(WorkflowExecutionStatus.Failed), Run("{\"amount\":5}", fail: true));
        Assert.True(diff.Fields.Single(f => f.Label == "Girdi").Same);
        Assert.False(diff.Fields.Single(f => f.Label == "Durum").Same);
        Assert.Contains("kart reddedildi", diff.Fields.Single(f => f.Label == "Sonuç").B, StringComparison.Ordinal);
        Assert.Equal(3, diff.FirstDivergence); // Reserve, Reserve → tamamlandı, Charge aynı; Charge'ın sonucu farklı
        Assert.Equal(("Activity Charge → tamamlandı", "Activity Charge → hata"), (diff.StepsA[3].Key, diff.StepsB[3].Key));
        Assert.Equal(new DiffActivity("Charge", 1, 1, 0, 1), diff.Activities.Single(a => a.Type == "Charge"));
        Assert.Contains(diff.EventCounts, c => c.A == 0 && c.B == 1);

        var same = RunDiff.Compare(Describe(WorkflowExecutionStatus.Completed), Run("{}", false), Describe(WorkflowExecutionStatus.Completed), Run("{}", false));
        Assert.Null(same.FirstDivergence);
        Assert.Empty(same.EventCounts);
    }
}
