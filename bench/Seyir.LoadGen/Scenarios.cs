using System.Diagnostics;
using Temporalio.Client;
using Temporalio.Worker;

namespace Seyir.LoadGen;

/// <summary>
/// Senaryolar: bir workflow'u başlatıp bitene kadar süren tek bir iterasyon ve worker'a kaydedilecek tipler. İterasyon
/// istemci tarafı işlem gecikmelerini (başlatma, signal, query, update) <see cref="LatencyRecorder"/>'a yazar; uçtan uca
/// süreyi yürütücü ölçer.
/// </summary>
public static class Scenarios
{
    public static readonly IReadOnlySet<string> Names = new HashSet<string>(StringComparer.Ordinal)
    {
        "activity", "timer", "signal", "child", "history", "heartbeat", "update",
    };

    public static TemporalWorkerOptions WorkerOptions(LoadOptions o)
    {
        var w = new TemporalWorkerOptions(o.EffectiveTaskQueue)
            .AddWorkflow<ActivityWorkflow>()
            .AddWorkflow<TimerWorkflow>()
            .AddWorkflow<SignalWorkflow>()
            .AddWorkflow<ChildFanOutWorkflow>()
            .AddWorkflow<HistoryWorkflow>()
            .AddWorkflow<HeartbeatWorkflow>()
            .AddWorkflow<UpdateWorkflow>()
            .AddAllActivities(typeof(LoadActivities), null);
        if (o.WorkflowPollers is { } wp)
        {
            w.MaxConcurrentWorkflowTaskPolls = wp;
        }
        if (o.ActivityPollers is { } ap)
        {
            w.MaxConcurrentActivityTaskPolls = ap;
        }
        if (o.MaxConcurrentWorkflowTasks is { } wt)
        {
            w.MaxConcurrentWorkflowTasks = wt;
        }
        if (o.MaxConcurrentActivities is { } ma)
        {
            w.MaxConcurrentActivities = ma;
        }
        // SDK heartbeat'leri zaman aşımının 0,8'i aralığıyla kısar; heartbeat senaryosu her heartbeat'in sunucuya gitmesini
        // ister. Kısma aralığın yarısı: zamanlayıcı oynaması iki heartbeat'i birleştirmesin.
        var throttle = o.HeartbeatInterval / 2;
        if (throttle > TimeSpan.Zero)
        {
            w.MaxHeartbeatThrottleInterval = throttle;
            w.DefaultHeartbeatThrottleInterval = throttle;
        }
        return w;
    }

    /// <summary>
    /// Senaryonun tek iterasyonu: workflow verilen ID ile başlar ve bitmesi beklenir. İkinci argüman: iterasyon ölçüm
    /// penceresinde planlandı mı (ısınmada planlananların işlemleri rapora girmez).
    /// </summary>
    public static Func<string, bool, Task> Iteration(ITemporalClient client, LoadOptions o, LatencyRecorder rec)
    {
        var payload = new byte[o.PayloadBytes];
        var options = (string id) => new WorkflowOptions(id, o.EffectiveTaskQueue);
        return o.Scenario switch
        {
            "activity" => async (id, m) =>
            {
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((ActivityWorkflow wf) => wf.RunAsync(new LoadInput(payload)), options(id)));
                await h.GetResultAsync();
            },
            "timer" => async (id, m) =>
            {
                var input = new LoadInput(payload, Interval: o.Timer);
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(input), options(id)));
                await h.GetResultAsync();
            },
            "signal" => async (id, m) =>
            {
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((SignalWorkflow wf) => wf.RunAsync(new LoadInput(payload, o.Signals)), options(id)));
                for (int i = 0; i < o.Signals; i++)
                {
                    await Timed(rec, "signal", m, () => h.SignalAsync(wf => wf.ApproveAsync(payload)));
                }
                await h.GetResultAsync();
            },
            "child" => async (id, m) =>
            {
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((ChildFanOutWorkflow wf) => wf.RunAsync(new LoadInput(payload, o.Children)), options(id)));
                await h.GetResultAsync();
            },
            "history" => async (id, m) =>
            {
                var input = new LoadInput(payload, o.Activities, o.ContinueAsNewEvery);
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((HistoryWorkflow wf) => wf.RunAsync(input), options(id)));
                await h.GetResultAsync(followRuns: true);
            },
            "heartbeat" => async (id, m) =>
            {
                var input = new LoadInput(payload, o.Heartbeats, Interval: o.HeartbeatInterval);
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((HeartbeatWorkflow wf) => wf.RunAsync(input), options(id)));
                await h.GetResultAsync();
            },
            "update" => async (id, m) =>
            {
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((UpdateWorkflow wf) => wf.RunAsync(new LoadInput(payload)), options(id)));
                for (int i = 0; i < o.Updates; i++)
                {
                    await Timed(rec, "query", m, () => h.QueryAsync(wf => wf.Updates));
                    await Timed(rec, "update", m, () => h.ExecuteUpdateAsync(wf => wf.IncrementAsync(payload)));
                }
                await h.SignalAsync(wf => wf.FinishAsync());
                await h.GetResultAsync();
            },
            _ => throw new ArgumentException($"Unknown scenario '{o.Scenario}'."),
        };
    }

    private static async Task<T> Timed<T>(LatencyRecorder rec, string op, bool measured, Func<Task<T>> call)
    {
        long start = Stopwatch.GetTimestamp();
        var result = await call();
        rec.Record(op, Stopwatch.GetElapsedTime(start), measured);
        return result;
    }

    private static async Task Timed(LatencyRecorder rec, string op, bool measured, Func<Task> call)
    {
        long start = Stopwatch.GetTimestamp();
        await call();
        rec.Record(op, Stopwatch.GetElapsedTime(start), measured);
    }
}
