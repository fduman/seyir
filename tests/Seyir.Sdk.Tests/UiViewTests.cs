extern alias protocol;
using protocol::Temporalio.Api.Enums.V1;
using Seyir.Ui.Services;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün sunucuya gitmeyen yardımcıları: filtreden sorgu, bağlantılar, zaman ve süre metinleri.</summary>
public sealed class UiViewTests
{
    private static readonly DateTimeOffset Now = new(2026, 12, 3, 12, 0, 0, TimeSpan.Zero);

    [Fact]
    public void Filters_build_a_visibility_query_and_quote_values()
    {
        Assert.Equal("", new WorkflowFilter().Build(Now));
        Assert.True(new WorkflowFilter(Range: "bilinmeyen", Type: "  ").IsEmpty);
        Assert.Equal(
            "WorkflowId STARTS_WITH 'order-' AND WorkflowType = 'O''Brien' AND TaskQueue = 'q' AND StartTime > '2026-12-03T11:00:00Z' AND (CloseTime > '2026-12-01T00:00:00Z')",
            new WorkflowFilter(" order- ", "O'Brien", "q", "1h", "CloseTime > '2026-12-01T00:00:00Z'").Build(Now));
        Assert.Equal("A = 1 OR B = 2", new WorkflowFilter(Raw: " A = 1 OR B = 2 ").Build(Now));
        Assert.Equal("GROUP BY ExecutionStatus", WorkflowFilter.GroupByStatus(""));
        Assert.Equal("TaskQueue = 'q' GROUP BY ExecutionStatus", WorkflowFilter.GroupByStatus("TaskQueue = 'q'"));
    }

    [Fact]
    public void Filter_links_carry_each_field_and_skip_empty_or_unknown_ones()
    {
        Assert.Equal("/namespaces/default/workflows?wid=a%2Fb&type=T&tq=q&range=24h&query=X%20%3D%201&status=Failed",
            Links.Workflows("default", new WorkflowFilter("a/b", "T", "q", "24h", "X = 1"), "Failed"));
        Assert.Equal("/namespaces/default/workflows", Links.Workflows("default", new WorkflowFilter(Range: "yok", Type: " "), null));
    }

    [Theory]
    [InlineData(-2.0, "şimdi")]
    [InlineData(-45.0, "45 sn önce")]
    [InlineData(-200.0, "3 dk 20 sn önce")]
    [InlineData(-3600.0, "1 sa önce")]
    [InlineData(7500.0, "2 sa 5 dk sonra")]
    [InlineData(-3 * 86400.0 - 7200, "3 gün 2 sa önce")]
    public void Relative_times_are_short(double seconds, string expected) =>
        Assert.Equal(expected, UiClock.RelativeText(TimeSpan.FromSeconds(seconds)));

    [Fact]
    public void Durations_under_a_second_are_in_milliseconds() => Assert.Equal("250 ms", UiClock.Brief(TimeSpan.FromMilliseconds(-250)));

    [Fact]
    public void Times_follow_the_browser_zone_only_when_local_is_chosen()
    {
        var clock = new UiClock();
        var time = new DateTimeOffset(2026, 12, 3, 9, 30, 5, TimeSpan.Zero);
        Assert.Equal(("2026-12-03 09:30:05", "UTC"), (clock.Format(time), clock.ZoneLabel));
        int changes = 0;
        clock.Changed += () => changes++;
        clock.Configure("Europe/Istanbul", local: true);
        Assert.Equal(("2026-12-03 12:30:05", "UTC+03:00"), (clock.Format(time), clock.ZoneLabel));
        clock.SetLocal(false);
        Assert.Equal("2026-12-03 09:30:05", clock.Format(time));
        clock.Configure("Bilinmeyen/Bolge", local: true);
        Assert.Equal(("2026-12-03 09:30:05", "UTC"), (clock.Format(time), clock.ZoneLabel));
        Assert.Equal(3, changes);
        Assert.Equal("", clock.Format(null));
    }

    [Fact]
    public void Every_status_has_a_turkish_label_and_a_tone()
    {
        foreach (var status in WorkflowQueries.Statuses)
        {
            Assert.NotEqual("Bilinmiyor", StatusText.Label(status));
            Assert.NotEqual("muted", StatusText.Tone(status));
        }
        Assert.Equal("fail", StatusText.Tone(WorkflowExecutionStatus.TimedOut));
    }

    [Fact]
    public void Escaped_json_payloads_are_shown_readable()
    {
        Assert.Equal("\"günlük\"", PayloadText.Readable("\"g\\u00FCnl\\u00FCk\""));
        Assert.Equal("{\"a\":\"<b>\",\"n\":1.50}", PayloadText.Readable("{\"a\":\"\\u003Cb\\u003E\",\"n\":1.50}"));
        Assert.Equal("bozuk \\u00", PayloadText.Readable("bozuk \\u00"));
        Assert.Equal("[1,2]", PayloadText.Readable("[1,2]"));
    }

    [Fact]
    public void Schedule_specs_are_summarised()
    {
        var spec = new protocol::Temporalio.Api.Schedule.V1.ScheduleSpec { CronString = { "0 3 * * 1-5" } };
        spec.Interval.Add(new protocol::Temporalio.Api.Schedule.V1.IntervalSpec
        {
            Interval = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromMinutes(5)),
            Phase = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromSeconds(30)),
        });
        var calendar = new protocol::Temporalio.Api.Schedule.V1.StructuredCalendarSpec { Comment = "mesai" };
        calendar.Second.Add(new protocol::Temporalio.Api.Schedule.V1.Range { Start = 0 });
        calendar.Hour.Add(new protocol::Temporalio.Api.Schedule.V1.Range { Start = 9, End = 17, Step = 2 });
        calendar.Minute.Add(new protocol::Temporalio.Api.Schedule.V1.Range { Start = 0, End = 59 }); // bütün aralık: kısıt değil
        spec.StructuredCalendar.Add(calendar);
        Assert.Equal("0 3 * * 1-5 · her 5 dk (+30 sn) · sn 0 · sa 9–17/2 (mesai)", ScheduleText.Spec(spec));
        Assert.Equal("takvim yok", ScheduleText.Spec(null));
    }
}
