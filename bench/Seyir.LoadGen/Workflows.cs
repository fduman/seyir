using Temporalio.Activities;
using Temporalio.Workflows;

namespace Seyir.LoadGen;

#pragma warning disable CA1822 // Temporal workflow ve sorgu metotları örnek üyesi olmalı

/// <summary>Senaryoların workflow'a verdiği girdi. Sayılar senaryoya göre kullanılır.</summary>
public sealed record LoadInput(byte[] Payload, int Count = 0, int Every = 0, int Done = 0, TimeSpan Interval = default);

public static class LoadActivities
{
    /// <summary>Worker aynı süreçteyse activity'lerin schedule-to-start gecikmesi buraya yazılır.</summary>
    public static LatencyRecorder? Recorder { get; set; }

    /// <summary>Girdiyi geri döner (iş yükü sıfır: ölçülen sunucunun yoludur).</summary>
    [Activity]
    public static byte[] Echo(byte[] payload)
    {
        RecordScheduleToStart();
        return payload;
    }

    /// <summary>
    /// Bu denemenin planlanmasından worker'a verilmesine kadar geçen süre (ikisi de sunucu saati): sunucunun eşleştirme
    /// ve dispatch gecikmesi artı worker'ın poll beklemesi.
    /// </summary>
    private static void RecordScheduleToStart()
    {
        var info = ActivityExecutionContext.Current.Info;
        Recorder?.Record("activity_schedule_to_start", info.StartedTime - info.CurrentAttemptScheduledTime);
    }

    /// <summary><paramref name="count"/> kez, aralarında <paramref name="interval"/> bekleyerek heartbeat atar.</summary>
    [Activity]
    public static async Task<int> HeartbeatAsync(byte[] payload, int count, TimeSpan interval)
    {
        RecordScheduleToStart();
        var ctx = ActivityExecutionContext.Current;
        for (int i = 0; i < count; i++)
        {
            ctx.Heartbeat(i, payload);
            await Task.Delay(interval, ctx.CancellationToken).ConfigureAwait(false);
        }
        return count;
    }
}

internal static class Opts
{
    public static readonly ActivityOptions Activity = new() { StartToCloseTimeout = TimeSpan.FromMinutes(1) };
    public static readonly ActivityOptions Heartbeat = new() { StartToCloseTimeout = TimeSpan.FromMinutes(5), HeartbeatTimeout = TimeSpan.FromSeconds(30) };
}

/// <summary>activity: başlat, bir activity, bitir (temel verim).</summary>
[Workflow]
public class ActivityWorkflow
{
    [WorkflowRun]
    public Task<byte[]> RunAsync(LoadInput input) =>
        Workflow.ExecuteActivityAsync(() => LoadActivities.Echo(input.Payload), Opts.Activity);
}

/// <summary>timer: dayanıklı bir zamanlayıcı bekler.</summary>
[Workflow]
public class TimerWorkflow
{
    [WorkflowRun]
    public Task RunAsync(LoadInput input) => Workflow.DelayAsync(input.Interval);
}

/// <summary>signal: <see cref="LoadInput.Count"/> signal gelince biter.</summary>
[Workflow]
public class SignalWorkflow
{
    private int _received;

    [WorkflowRun]
    public async Task<int> RunAsync(LoadInput input)
    {
        await Workflow.WaitConditionAsync(() => _received >= input.Count);
        return _received;
    }

    [WorkflowSignal]
    public Task ApproveAsync(byte[] payload)
    {
        _received++;
        return Task.CompletedTask;
    }
}

/// <summary>child: <see cref="LoadInput.Count"/> child'ı aynı anda başlatır ve hepsini bekler.</summary>
[Workflow]
public class ChildFanOutWorkflow
{
    [WorkflowRun]
    public async Task<int> RunAsync(LoadInput input)
    {
        var children = new List<Task<byte[]>>(input.Count);
        for (int i = 0; i < input.Count; i++)
        {
            children.Add(Workflow.ExecuteChildWorkflowAsync((ActivityWorkflow c) => c.RunAsync(input),
                new ChildWorkflowOptions { Id = $"{Workflow.Info.WorkflowId}-c{i}" }));
        }
        await Workflow.WhenAllAsync(children);
        return children.Count;
    }
}

/// <summary>history: sıralı activity'ler; her <see cref="LoadInput.Every"/> activity'de continue-as-new.</summary>
[Workflow]
public class HistoryWorkflow
{
    [WorkflowRun]
    public async Task<int> RunAsync(LoadInput input)
    {
        int done = input.Done;
        int run = 0;
        while (done < input.Count)
        {
            if (input.Every > 0 && run == input.Every)
            {
                var next = input with { Done = done };
                throw Workflow.CreateContinueAsNewException((HistoryWorkflow wf) => wf.RunAsync(next));
            }
            await Workflow.ExecuteActivityAsync(() => LoadActivities.Echo(input.Payload), Opts.Activity);
            done++;
            run++;
        }
        return done;
    }
}

/// <summary>heartbeat: <see cref="LoadInput.Count"/> heartbeat atan tek bir activity.</summary>
[Workflow]
public class HeartbeatWorkflow
{
    [WorkflowRun]
    public Task<int> RunAsync(LoadInput input) =>
        Workflow.ExecuteActivityAsync(() => LoadActivities.HeartbeatAsync(input.Payload, input.Count, input.Interval), Opts.Heartbeat);
}

/// <summary>update: query ve update cevaplar; <see cref="FinishAsync"/> ile biter.</summary>
[Workflow]
public class UpdateWorkflow
{
    private int _updates;
    private bool _finish;

    [WorkflowRun]
    public async Task<int> RunAsync(LoadInput input)
    {
        await Workflow.WaitConditionAsync(() => _finish);
        return _updates;
    }

    [WorkflowQuery]
    public int Updates => _updates;

    [WorkflowUpdate]
    public Task<int> IncrementAsync(byte[] payload) => Task.FromResult(++_updates);

    [WorkflowSignal]
    public Task FinishAsync()
    {
        _finish = true;
        return Task.CompletedTask;
    }
}
