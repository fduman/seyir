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
        "activity", "timer", "signal", "child", "history", "heartbeat", "update", "standalone", "nexus", "nexusasync",
    };

    public static bool IsNexus(string scenario) => scenario is "nexus" or "nexusasync";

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
        if (IsNexus(o.Scenario))
        {
            // Yalnızca gerekince: servis kaydı worker'a Nexus poller'ları açtırır ve öbür senaryoların yükünü değiştirir.
            w.AddWorkflow<NexusWorkflow>().AddWorkflow<NexusBackingWorkflow>().AddNexusService(new LoadNexusHandler());
        }
        if (o.WorkflowPollers is { } wp && !o.PollerAutoscaling)
        {
            w.MaxConcurrentWorkflowTaskPolls = wp;
        }
        if (o.PollerAutoscaling)
        {
            w.WorkflowTaskPollerBehavior = o.WorkflowPollers is { } wmax
                ? new Temporalio.Worker.Tuning.PollerBehavior.Autoscaling(maximum: wmax)
                : new Temporalio.Worker.Tuning.PollerBehavior.Autoscaling();
            w.ActivityTaskPollerBehavior = o.ActivityPollers is { } amax
                ? new Temporalio.Worker.Tuning.PollerBehavior.Autoscaling(maximum: amax)
                : new Temporalio.Worker.Tuning.PollerBehavior.Autoscaling();
        }
        if (o.StickyPollRatio is { } ratio)
        {
            w.NonStickyToStickyPollRatio = ratio;
        }
        if (o.ActivityPollers is { } ap && !o.PollerAutoscaling)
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
        // Karışık namespace'te payload ve girdi bu istemcinin namespace'iyle işaretlenir (NamespaceMarker).
        string? ns = o.MixedNamespaces ? client.Options.Namespace : null;
        var payload = NamespaceMarker.Payload(o.PayloadBytes, ns);
        LoadInput In(int count = 0, int every = 0, TimeSpan interval = default) => new(payload, count, every, 0, interval, ns);
        // İfade ağacı yerel fonksiyon çağıramaz: girdiler önceden kurulur.
        var plainInput = In();
        var signalInput = In(o.Signals);
        var childInput = In(o.Children);
        // Hata enjeksiyonu: kararı ID verir (FailureInjection).
        LoadInput Fail(LoadInput input, string id)
        {
            int f = FailureInjection.FailAttemptsFor(id, o);
            return f == 0 ? input : input with { Payload = FailureInjection.Mark(input.Payload, f), FailAttempts = f };
        }
        // Yeniden denemede başlatmanın tekrarı yeni istek kimliği taşır: ilk deneme commit edilip workflow tamamlandıysa
        // varsayılan politika ikinci bir run başlatırdı. Kapalı ID'nin yeniden kullanımı reddedilir, tekrar "zaten başladı" alır.
        var options = (string id) => new WorkflowOptions(id, o.EffectiveTaskQueue)
        {
            IdReusePolicy = o.RetryFor > TimeSpan.Zero
                ? Temporalio.Api.Enums.V1.WorkflowIdReusePolicy.RejectDuplicate
                : Temporalio.Api.Enums.V1.WorkflowIdReusePolicy.AllowDuplicate,
        };
        var retry = new Retrier(o.RetryFor);
        // Başlatma: tekrarında "zaten başladı" önceki denemenin workflow'udur (yalnızca yeniden denemede).
        async Task<WorkflowHandle<TWf>> StartAsync<TWf>(string id, bool m, Func<Task<WorkflowHandle<TWf>>> start)
        {
            bool retried = false;
            return await Timed(rec, "start", m, () => retry.RunAsync(async () =>
            {
                try
                {
                    return await start();
                }
                catch (Temporalio.Exceptions.WorkflowAlreadyStartedException) when (retried)
                {
                    return client.GetWorkflowHandle<TWf>(id);
                }
                finally
                {
                    retried = true;
                }
            }));
        }
        return o.Scenario switch
        {
            "activity" => async (id, m) =>
            {
                var input = Fail(plainInput, id);
                var h = await StartAsync(id, m, async () => (WorkflowHandle<ActivityWorkflow>)await client.StartWorkflowAsync((ActivityWorkflow wf) => wf.RunAsync(input), options(id)));
                await retry.RunAsync(() => h.GetResultAsync());
            },
            "timer" => async (id, m) =>
            {
                var input = In(interval: o.Timer);
                var h = await StartAsync(id, m, async () => await client.StartWorkflowAsync((TimerWorkflow wf) => wf.RunAsync(input), options(id)));
                await retry.RunAsync(() => h.GetResultAsync());
            },
            "signal" => async (id, m) =>
            {
                var h = await StartAsync(id, m, async () => (WorkflowHandle<SignalWorkflow>)await client.StartWorkflowAsync((SignalWorkflow wf) => wf.RunAsync(signalInput), options(id)));
                var input = new Temporalio.Api.Common.V1.Payloads { Payloads_ = { client.Options.DataConverter.PayloadConverter.ToPayload(payload) } };
                for (int i = 0; i < o.Signals; i++)
                {
                    // SDK'nın signal çağrısı her denemede yeni istek kimliği üretir: yeniden denenen signal sunucu ilkini
                    // yazmışsa ikinci kez yazılırdı. Ham çağrı sabit kimlikle gider; tekrarı sunucu tekilleştirir
                    // (doğrulayıcı signal sayısını tam denetler). Ham servis çağrıları SDK'da varsayılan olarak yeniden
                    // denenmez (üst düzey SignalAsync dener); gerçek istemci gibi davransın diye yeniden deneme açılır.
                    var request = new Temporalio.Api.WorkflowService.V1.SignalWorkflowExecutionRequest
                    {
                        Namespace = client.Options.Namespace,
                        WorkflowExecution = new Temporalio.Api.Common.V1.WorkflowExecution { WorkflowId = id },
                        SignalName = "Approve",
                        Input = input,
                        Identity = "loadgen",
                        RequestId = $"{id}-s{i}",
                    };
                    await Timed(rec, "signal", m, () => retry.RunAsync(() => client.Connection.WorkflowService.SignalWorkflowExecutionAsync(request, SdkRetry)));
                }
                await retry.RunAsync(() => h.GetResultAsync());
            },
            "child" => async (id, m) =>
            {
                var input = Fail(childInput, id);
                var h = await StartAsync(id, m, async () => (WorkflowHandle<ChildFanOutWorkflow>)await client.StartWorkflowAsync((ChildFanOutWorkflow wf) => wf.RunAsync(input), options(id)));
                await retry.RunAsync(() => h.GetResultAsync());
            },
            "history" => async (id, m) =>
            {
                var input = Fail(In(o.Activities, o.ContinueAsNewEvery), id);
                var h = await StartAsync(id, m, async () => (WorkflowHandle<HistoryWorkflow>)await client.StartWorkflowAsync((HistoryWorkflow wf) => wf.RunAsync(input), options(id)));
                await retry.RunAsync(() => h.GetResultAsync(followRuns: true));
            },
            "heartbeat" => async (id, m) =>
            {
                var input = In(o.Heartbeats, interval: o.HeartbeatInterval);
                var h = await StartAsync(id, m, async () => (WorkflowHandle<HeartbeatWorkflow>)await client.StartWorkflowAsync((HeartbeatWorkflow wf) => wf.RunAsync(input), options(id)));
                await retry.RunAsync(() => h.GetResultAsync());
            },
            "update" => async (id, m) =>
            {
                var h = await Timed(rec, "start", m, () => client.StartWorkflowAsync((UpdateWorkflow wf) => wf.RunAsync(plainInput), options(id)));
                for (int i = 0; i < o.Updates; i++)
                {
                    await Timed(rec, "query", m, () => h.QueryAsync(wf => wf.Updates));
                    await Timed(rec, "update", m, () => h.ExecuteUpdateAsync(wf => wf.IncrementAsync(payload)));
                }
                await h.SignalAsync(wf => wf.FinishAsync());
                await h.GetResultAsync();
            },
            "nexus" or "nexusasync" => async (id, m) =>
            {
                var input = In(o.Scenario == "nexusasync" ? 1 : 0) with { NexusTarget = o.NexusCross ? o.NexusTargetOf(client.Options.Namespace) : null };
                var h = await StartAsync(id, m, async () => (WorkflowHandle<NexusWorkflow>)await client.StartWorkflowAsync((NexusWorkflow wf) => wf.RunAsync(input), options(id)));
                await retry.RunAsync(() => h.GetResultAsync());
            },
            "standalone" => async (id, m) =>
            {
                // Standalone activity: workflow'suz, istemciden doğrudan başlatılan activity (Echo). SDK'nın yüksek düzey
                // istemcisi bunu sunmadığı için ham RPC; sabit istek kimliği yeniden denemede tekrarı tekilleştirir.
                var service = client.Connection.WorkflowService;
                var request = new Temporalio.Api.WorkflowService.V1.StartActivityExecutionRequest
                {
                    Namespace = client.Options.Namespace,
                    ActivityId = id,
                    ActivityType = new Temporalio.Api.Common.V1.ActivityType { Name = "Echo" },
                    TaskQueue = new Temporalio.Api.TaskQueue.V1.TaskQueue { Name = o.EffectiveTaskQueue },
                    StartToCloseTimeout = Google.Protobuf.WellKnownTypes.Duration.FromTimeSpan(TimeSpan.FromMinutes(1)),
                    Input = new Temporalio.Api.Common.V1.Payloads { Payloads_ = { client.Options.DataConverter.PayloadConverter.ToPayload(payload) } },
                    Identity = "loadgen",
                    RequestId = $"{id}-start",
                };
                var started = await Timed(rec, "start", m, () => retry.RunAsync(() => service.StartActivityExecutionAsync(request)));
                // Sonuç uzun poll'la beklenir; süre dolarsa sunucu sonuçsuz döner, yeniden sorulur.
                while (true)
                {
                    var polled = await retry.RunAsync(() => service.PollActivityExecutionAsync(new Temporalio.Api.WorkflowService.V1.PollActivityExecutionRequest
                    {
                        Namespace = client.Options.Namespace, ActivityId = id, RunId = started.RunId,
                    }));
                    if (polled.Outcome is { } outcome)
                    {
                        if (outcome.Failure is not null)
                        {
                            throw new InvalidOperationException($"standalone activity {id} başarısız: {outcome.Failure.Message}");
                        }
                        break;
                    }
                }
            },
            _ => throw new ArgumentException($"Unknown scenario '{o.Scenario}'."),
        };
    }

    private static readonly RpcOptions SdkRetry = new() { Retry = true };

    /// <summary>Geçici istemci hatalarında süre sınırlı yeniden deneme (<see cref="LoadOptions.RetryFor"/>).</summary>
    private sealed class Retrier(TimeSpan retryFor)
    {
        private static readonly TimeSpan LongAttempt = TimeSpan.FromSeconds(30);

        public async Task RunAsync(Func<Task> call) => await RunAsync(async () => { await call(); return true; });

        public async Task<T> RunAsync<T>(Func<Task<T>> call)
        {
            long start = Stopwatch.GetTimestamp();
            while (true)
            {
                long attempt = Stopwatch.GetTimestamp();
                try
                {
                    return await call();
                }
                catch (Exception e) when (retryFor > TimeSpan.Zero && IsTransient(e)
                    && (Stopwatch.GetElapsedTime(attempt) > LongAttempt || Stopwatch.GetElapsedTime(start) < retryFor))
                {
                    if (Stopwatch.GetElapsedTime(attempt) > LongAttempt)
                    {
                        start = Stopwatch.GetTimestamp(); // sonucu uzun bekleyen çağrı koptu: kesinti yeni başladı
                    }
                    await Task.Delay(TimeSpan.FromSeconds(1));
                }
            }
        }

        // Cancelled: LoadGen çağrılarını iptal etmez; SDK'nın çekirdeği bağlandığı düğüm ölünce kapanan bağlantıyı
        // ("connection closed") Cancelled olarak bildirir.
        private static bool IsTransient(Exception e) =>
            (e is Temporalio.Exceptions.WorkflowFailedException { InnerException: { } inner } ? inner : e) is Temporalio.Exceptions.RpcException
            {
                Code: Temporalio.Exceptions.RpcException.StatusCode.Unavailable or Temporalio.Exceptions.RpcException.StatusCode.Unknown
                    or Temporalio.Exceptions.RpcException.StatusCode.DeadlineExceeded or Temporalio.Exceptions.RpcException.StatusCode.ResourceExhausted
                    or Temporalio.Exceptions.RpcException.StatusCode.Cancelled,
            };
    }

    private static async Task<T> Timed<T>(LatencyRecorder rec, string op, bool measured, Func<Task<T>> call)
    {
        long start = Stopwatch.GetTimestamp();
        var result = await call();
        rec.Record(op, Stopwatch.GetElapsedTime(start), measured);
        return result;
    }
}
