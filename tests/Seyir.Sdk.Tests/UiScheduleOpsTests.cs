extern alias protocol;
using Grpc.Net.Client;
using Seyir.Ui.Services;
using Temporalio.Client;
using Temporalio.Client.Schedules;
using Temporalio.Workflows;
using OperatorServiceClient = protocol::Temporalio.Api.OperatorService.V1.OperatorService.OperatorServiceClient;
using ScheduleOverlapPolicy = protocol::Temporalio.Api.Enums.V1.ScheduleOverlapPolicy;
using WorkflowServiceClient = protocol::Temporalio.Api.WorkflowService.V1.WorkflowService.WorkflowServiceClient;

namespace Seyir.Sdk.Tests;

/// <summary>Arayüzün schedule işlemleri (plan H1): duraklat/devam, şimdi çalıştır, backfill, sil.</summary>
public sealed class UiScheduleOpsTests
{
    [Workflow]
    public sealed class Nightly
    {
        [WorkflowRun]
        public Task RunAsync() => Workflow.WaitConditionAsync(() => false);
    }

    [Fact]
    public async Task Schedules_are_paused_triggered_backfilled_and_deleted_from_the_ui()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel), options: new UiOptions(ReadOnly: false));
        var client = await TemporalClient.ConnectAsync(new TemporalClientConnectOptions($"localhost:{server.Port}"));
        string id = $"ui-sched-{Guid.NewGuid():N}";
        // Worker yok: başlatılan workflow'lar çalışır durumda kalır (çakışma politikası sınanabilir).
        var handle = await client.CreateScheduleAsync(id, new Schedule(
            ScheduleActionStartWorkflow.Create((Nightly w) => w.RunAsync(), new WorkflowOptions($"{id}-wf", "ui-sched-queue")),
            new ScheduleSpec { Intervals = [new ScheduleIntervalSpec(TimeSpan.FromHours(1))] }));

        await Within(async () =>
        {
            await api.PauseScheduleAsync("default", id, "  bakım  ", Ct);
            var paused = (await handle.DescribeAsync()).Schedule.State;
            Assert.Equal((true, "bakım"), (paused.Paused, paused.Note));
            await api.UnpauseScheduleAsync("default", id, null, Ct);
            var resumed = (await handle.DescribeAsync()).Schedule.State;
            Assert.Equal((false, SeyirApi.DefaultUnpauseNote), (resumed.Paused, resumed.Note));

            await api.TriggerScheduleAsync("default", id, ScheduleOverlapPolicy.Unspecified, "t-1", Ct);
            await Until(async () => (await handle.DescribeAsync()).Info.NumActions == 1);

            var now = DateTimeOffset.UtcNow;
            var hour = new DateTimeOffset(now.Year, now.Month, now.Day, now.Hour, 0, 0, TimeSpan.Zero);
            var times = await api.ScheduleTimesAsync("default", id, hour.AddHours(-3).AddMinutes(-1), hour.AddMinutes(-1), Ct);
            Assert.Equal([hour.AddHours(-3), hour.AddHours(-2), hour.AddHours(-1)], times);
            // Önceki run çalışıyor: varsayılan politika (Skip) atlar, AllowAll hepsini başlatır.
            await api.BackfillScheduleAsync("default", id, hour.AddHours(-3).AddMinutes(-1), hour.AddMinutes(-1), ScheduleOverlapPolicy.AllowAll, "b-1", Ct);
            await Until(async () => (await handle.DescribeAsync()).Info.NumActions == 4);

            await api.DeleteScheduleAsync("default", id, Ct);
            var gone = await Assert.ThrowsAsync<Grpc.Core.RpcException>(() => api.PauseScheduleAsync("default", id, null, Ct));
            Assert.Equal("Schedule bulunamadı", ScheduleOpText.Explain(gone).Title);
        }, 60);
    }

    [Fact]
    public async Task A_read_only_ui_does_not_change_schedules()
    {
        await using var server = await TestServer.StartAsync();
        using var channel = GrpcChannel.ForAddress($"http://localhost:{server.Port}");
        var api = new SeyirApi(new WorkflowServiceClient(channel), new OperatorServiceClient(channel));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.PauseScheduleAsync("default", "s", null, Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() => api.DeleteScheduleAsync("default", "s", Ct));
        await Assert.ThrowsAsync<InvalidOperationException>(() =>
            api.BackfillScheduleAsync("default", "s", DateTimeOffset.UnixEpoch, DateTimeOffset.UtcNow, ScheduleOverlapPolicy.Unspecified, "r", Ct));
    }

    [Fact]
    public void The_cli_menu_follows_the_pause_state()
    {
        var active = CliCommands.ForSchedule(new UiOptions(), "default", "s");
        Assert.Contains(active, c => c.Text == "temporal schedule toggle --schedule-id s --pause --reason 'arayüzden' --namespace default");
        var paused = CliCommands.ForSchedule(new UiOptions(), "default", "s", paused: true);
        Assert.Contains(paused, c => c.Label == "Devam ettir" && c.Text.Contains("--unpause", StringComparison.Ordinal));
        Assert.Contains(paused, c => c.Text == "temporal schedule delete --schedule-id s --namespace default");
    }

    [Fact]
    public void Form_times_follow_the_selected_clock()
    {
        var clock = new UiClock();
        var wall = new DateTime(2026, 12, 3, 21, 30, 0);
        Assert.Equal(new DateTimeOffset(wall, TimeSpan.Zero), clock.FromWall(wall));
        clock.Configure("Europe/Istanbul", local: true);
        var instant = clock.FromWall(wall);
        Assert.Equal(new DateTimeOffset(2026, 12, 3, 18, 30, 0, TimeSpan.Zero), instant.ToUniversalTime());
        Assert.Equal(wall, clock.ToWall(instant));
    }

    private static async Task Until(Func<Task<bool>> condition)
    {
        while (!await condition())
        {
            await Task.Delay(100, Ct);
        }
    }
}
