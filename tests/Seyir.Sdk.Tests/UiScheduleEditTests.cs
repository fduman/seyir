extern alias protocol;
using Google.Protobuf;
using Grpc.Net.Client;
using Seyir.Ui.Services;
using AdminServiceClient = protocol::Seyir.Protocol.Admin.AdminService.AdminServiceClient;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using Schedule = protocol::Temporalio.Api.Schedule.V1.Schedule;
using ScheduleOverlapPolicy = protocol::Temporalio.Api.Enums.V1.ScheduleOverlapPolicy;
using ScheduleSpec = protocol::Temporalio.Api.Schedule.V1.ScheduleSpec;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün schedule formu (plan H2): oluşturma, okuma, düzenleme (conflict token), sunucu önizlemesi, cron'a geri çeviri.</summary>
public sealed class UiScheduleEditTests
{
    private static ScheduleDraft Draft(string id) => new()
    {
        ScheduleId = id,
        Crons = { "30 9 * * 1-5" },
        Intervals = { new IntervalRow { Every = "2h", Phase = "15m" } },
        TimeZone = "Europe/Istanbul",
        Jitter = "30m",
        Action = new StartDraft { WorkflowId = $"{id}-wf", Type = "Report", TaskQueue = "raporlar", Input = "[\"gunluk\", 3]", Spread = true, RunTimeout = "1h" },
        Overlap = ScheduleOverlapPolicy.BufferOne,
        CatchupWindow = "1h",
        PauseOnFailure = true,
        Limited = true,
        RemainingActions = 5,
    };

    [Fact]
    public async Task Schedules_are_created_previewed_read_back_and_updated_from_the_form()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        var cluster = new ClusterApi(new AdminServiceClient(channel));
        string id = $"ui-form-{Guid.NewGuid():N}";
        var draft = Draft(id);

        await Within(async () =>
        {
            // Önizleme kaydetmeden önce; aynı ID'yle kaydedilince sunucunun gelecek anlarıyla (jitter dahil) aynı olmalı.
            var preview = await cluster.PreviewScheduleAsync("default", id, draft.ToSpec(), 5, Ct);
            Assert.Equal(5, preview.Times.Count);

            await api.CreateScheduleAsync("default", id, draft.ToSchedule(), "c-1", Ct);
            await api.CreateScheduleAsync("default", id, draft.ToSchedule(), "c-1", Ct); // aynı istek kimliği: hata yok
            var duplicate = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.CreateScheduleAsync("default", id, draft.ToSchedule(), "c-2", Ct));
            Assert.Equal(Grpc.Core.StatusCode.AlreadyExists, duplicate.StatusCode);

            var described = await api.DescribeScheduleAsync("default", id, Ct);
            Assert.Equal(preview.Times.Select(t => t.ToDateTimeOffset()), described.Info.FutureActionTimes.Take(5).Select(t => t.ToDateTimeOffset()));

            var read = ScheduleDraft.From(id, described.Schedule);
            Assert.Equal(["30 9 * * 1-5"], read.Crons);
            Assert.Equal(("2h", "15m"), (read.Intervals.Single().Every, read.Intervals.Single().Phase));
            Assert.Equal(("Europe/Istanbul", "30m", ScheduleOverlapPolicy.BufferOne, "1h", true), (read.TimeZone, read.Jitter, read.Overlap, read.CatchupWindow, read.PauseOnFailure));
            Assert.Equal(($"{id}-wf", "Report", "raporlar", "[\"gunluk\", 3]", true, "1h"),
                (read.Action.WorkflowId, read.Action.Type, read.Action.TaskQueue, read.Action.Input, read.Action.Spread, read.Action.RunTimeout));
            Assert.Equal((true, 5L, false), (read.Limited, read.RemainingActions, read.Paused));

            // Düzenleme: okunan token'la geçer, eski token'la reddedilir.
            read.Crons[0] = "0 10 * * *";
            read.Paused = true;
            read.Notes = "tatil";
            await api.UpdateScheduleAsync("default", id, read.ToSchedule(), described.ConflictToken, "u-1", Ct);
            var updated = await api.DescribeScheduleAsync("default", id, Ct);
            Assert.Equal(["0 10 * * *"], ScheduleDraft.From(id, updated.Schedule).Crons);
            Assert.Equal((true, "tatil"), (updated.Schedule.State.Paused, updated.Schedule.State.Notes));
            var stale = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() =>
                api.UpdateScheduleAsync("default", id, read.ToSchedule(), described.ConflictToken, "u-2", Ct));
            Assert.Equal(Grpc.Core.StatusCode.FailedPrecondition, stale.StatusCode);

            var invalid = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() =>
                cluster.PreviewScheduleAsync("default", id, new ScheduleSpec { CronString = { "61 * * * *" } }, 5, Ct));
            Assert.Equal(Grpc.Core.StatusCode.InvalidArgument, invalid.StatusCode);
            var unknown = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() =>
                cluster.PreviewScheduleAsync("yok-boyle-namespace", id, new ScheduleSpec(), 5, Ct));
            Assert.Equal(Grpc.Core.StatusCode.NotFound, unknown.StatusCode);
        });
    }

    [Theory]
    [InlineData("0 9 * * 1-5")]
    [InlineData("*/15 * * * *")]
    [InlineData("5,35 8-18/2 1,15 1-6 0")]
    [InlineData("30 10 3 4 * 2027")]
    [InlineData("15 30 6 * * 1 2026-2030/2")]
    [InlineData("0 12 * * mon-fri")]
    [InlineData("0 0 1 */3 *")]
    [InlineData("@daily # gece işi")]
    [InlineData("0 0 * * 7")]
    public async Task Calendars_read_back_from_the_server_turn_into_the_same_cron(string cron)
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var cluster = new ClusterApi(new AdminServiceClient(channel));
        var first = (await cluster.PreviewScheduleAsync("default", "s", new ScheduleSpec { CronString = { cron } }, 1, Ct)).Canonical.StructuredCalendar.Single();
        string text = ScheduleCron.ToCron(first);
        var again = (await cluster.PreviewScheduleAsync("default", "s", new ScheduleSpec { CronString = { text } }, 1, Ct)).Canonical.StructuredCalendar.Single();
        Assert.Equal(first, again);
    }

    [Fact]
    public void Fields_outside_the_form_are_kept_and_the_cli_matches()
    {
        var original = Draft("s").ToSchedule();
        original.Action.StartWorkflow.Memo = new protocol::Temporalio.Api.Common.V1.Memo
        {
            Fields = { ["sahip"] = new protocol::Temporalio.Api.Common.V1.Payload { Data = ByteString.CopyFromUtf8("\"ekip\"") } },
        };
        var draft = ScheduleDraft.From("s", original);
        draft.Action.Type = "Report2";
        var saved = draft.ToSchedule();
        Assert.Equal("Report2", saved.Action.StartWorkflow.WorkflowType.Name);
        Assert.True(saved.Action.StartWorkflow.Memo.Fields.ContainsKey("sahip"));

        Assert.Equal(
            "temporal schedule create --schedule-id s --cron '30 9 * * 1-5' --interval 2h/15m --time-zone Europe/Istanbul --jitter 30m"
            + " --workflow-id s-wf --type Report --task-queue raporlar --input '\"gunluk\"' --input 3 --run-timeout 1h"
            + " --overlap-policy BufferOne --catchup-window 1h --pause-on-failure --remaining-actions 5 --namespace default",
            Draft("s").Cli(new UiOptions(), "default", update: false).Text);
        Assert.StartsWith("temporal schedule update", Draft("s").Cli(new UiOptions(), "default", update: true).Text, StringComparison.Ordinal);
        Assert.Equal("Sınırlı çalıştırmada kalan sayı sıfırdan büyük olmalı.", new ScheduleDraft { ScheduleId = "s", Action = new StartDraft { WorkflowId = "w", Type = "T", TaskQueue = "q" }, Limited = true }.Missing());
        Assert.Throws<FormatException>(() => new ScheduleDraft { Intervals = { new IntervalRow { Phase = "5m" } } }.ToSpec());
    }

    [Fact]
    public void An_empty_calendar_is_midnight_and_ranges_use_cron_shorthand()
    {
        Assert.Equal("0 0 * * *", ScheduleCron.ToCron(new protocol::Temporalio.Api.Schedule.V1.StructuredCalendarSpec()));
        var calendar = new protocol::Temporalio.Api.Schedule.V1.StructuredCalendarSpec
        {
            Minute = { new protocol::Temporalio.Api.Schedule.V1.Range { Start = 0, End = 59, Step = 10 } },
            Hour = { new protocol::Temporalio.Api.Schedule.V1.Range { Start = 9 }, new protocol::Temporalio.Api.Schedule.V1.Range { Start = 13, End = 17 } },
        };
        Assert.Equal("*/10 9,13-17 * * *", ScheduleCron.ToCron(calendar));
    }
}
