using System.Text;
using Temporalio.Activities;
using Temporalio.Exceptions;
using Temporalio.Workflows;

namespace Seyir.LoadGen;

#pragma warning disable CA1822 // Temporal workflow ve sorgu metotları örnek üyesi olmalı

/// <summary>
/// Senaryoların workflow'a verdiği girdi. Sayılar senaryoya göre kullanılır. <see cref="Namespace"/>: karışık namespace
/// koşusunda (<see cref="LoadOptions.Namespaces"/>) workflow'u başlatan namespace; yalıtım denetimi içindir.
/// </summary>
/// <see cref="FailAttempts"/>: hata enjeksiyonu (<see cref="FailureInjection"/>); activity'nin ilk bu kadar denemesi hata
/// verir. 0 değilse activity en çok <see cref="FailureInjection.MaxAttempts"/> kez denenir: daha büyük değer workflow'u
/// başarısız bırakır.
/// <see cref="NexusTarget"/>: Nexus çağrısının gittiği namespace; null ise workflow'un kendi namespace'i.
public sealed record LoadInput(byte[] Payload, int Count = 0, int Every = 0, int Done = 0, TimeSpan Interval = default, string? Namespace = null,
    int FailAttempts = 0, string? NexusTarget = null);

/// <summary>
/// Hata enjeksiyonu (<see cref="LoadOptions.RetryPercent"/>, <see cref="LoadOptions.FailPercent"/>): workflow ID'sinin
/// kararlı özetine göre iterasyonların bir kısmında activity önce hata verip yeniden denemede tamamlanır, bir kısmında
/// bütün denemeler hata verir ve workflow başarısız olur. Doğrulayıcı aynı kararı ID'den yeniden hesaplar.
/// </summary>
public static class FailureInjection
{
    public const string ErrorType = "InjectedFailure";
    public const int MaxAttempts = 3;

    /// <summary>Bu ID'nin activity'sinin kaç denemesi hata verir: 0 (hiç), 1–2 (yeniden denemede tamamlanır) ya da MaxAttempts.</summary>
    public static int FailAttemptsFor(string workflowId, LoadOptions o)
    {
        if (o.RetryPercent <= 0 && o.FailPercent <= 0)
        {
            return 0;
        }
        uint h = 2166136261;
        foreach (char ch in workflowId)
        {
            h = (h ^ ch) * 16777619;
        }
        int bucket = (int)(h % 100);
        // Kalıcı hata yalnızca history'siz senaryolarda: history'de run sayısı (continue-as-new) kapısını bozardı.
        if (bucket < o.FailPercent && o.Scenario is "activity" or "child")
        {
            return MaxAttempts;
        }
        return bucket >= 100 - o.RetryPercent ? 1 + (int)(h / 100 % 2) : 0;
    }

    public static ActivityOptions Options(LoadInput input) => input.FailAttempts == 0 ? Opts.Activity : Opts.Retrying;

    public static void Check(byte[] payload)
    {
        var info = ActivityExecutionContext.Current.Info;
        int fail = payload.Length > 0 ? payload[^1] : 0;
        if (fail > 0 && info.Attempt <= fail)
        {
            throw new ApplicationFailureException($"injected failure (attempt {info.Attempt} of {fail} failing)", ErrorType);
        }
    }

    /// <summary>Son baytı hata sayısını taşıyan payload kopyası.</summary>
    public static byte[] Mark(byte[] payload, int failAttempts)
    {
        if (failAttempts == 0)
        {
            return payload;
        }
        var copy = (byte[])payload.Clone();
        copy[^1] = (byte)failAttempts;
        return copy;
    }
}

/// <summary>
/// Karışık namespace koşusunun yalıtım işaretleri. Payload <c>ns:&lt;ad&gt;\n</c> ile başlar (boyu değişmez, sığmazsa
/// uzar); workflow girdisi <see cref="LoadInput.Namespace"/>'i taşır. Worker işi hangi namespace'in poller'ından
/// aldıysa (<c>Workflow.Info.Namespace</c>, <c>ActivityInfo.Namespace</c>) işaret onunla aynı olmalıdır; değilse sunucu
/// başka namespace'in işini vermiştir. Bu durumda yeniden denenmeyen <see cref="LeakErrorType"/> hatası atılır: workflow
/// başarısız olur ve yük raporunda <c>NamespaceLeak</c> olarak sayılır. Doğrulayıcı aynı işaretleri saklanan geçmişte de
/// denetler.
/// </summary>
public static class NamespaceMarker
{
    public const string LeakErrorType = "NamespaceLeak";

    private static readonly byte[] Prefix = "ns:"u8.ToArray();

    /// <summary>İşaretli payload; <paramref name="ns"/> null ise sıfırlarla dolu (işaretsiz).</summary>
    public static byte[] Payload(int size, string? ns)
    {
        if (ns is null)
        {
            return new byte[size];
        }
        var marker = Encoding.UTF8.GetBytes($"ns:{ns}\n");
        var payload = new byte[Math.Max(size, marker.Length + 1)]; // son bayt hata enjeksiyonunun (FailureInjection)
        marker.CopyTo(payload, 0);
        return payload;
    }

    /// <summary>Payload'daki namespace işareti; işaretsizse null.</summary>
    public static string? Of(byte[]? payload)
    {
        if (payload is null || !payload.AsSpan().StartsWith(Prefix))
        {
            return null;
        }
        int end = payload.AsSpan(Prefix.Length).IndexOf((byte)'\n');
        return end < 0 ? null : Encoding.UTF8.GetString(payload, Prefix.Length, end);
    }

    /// <summary>Workflow girdisinin ve payload'ının işareti bu workflow'u yürüten namespace'le aynı mı.</summary>
    public static void CheckWorkflow(LoadInput input)
    {
        CheckWorkflow(input.Namespace, "input");
        CheckWorkflow(Of(input.Payload), "payload");
    }

    public static void CheckWorkflow(string? marked, string what)
    {
        string running = Workflow.Info.Namespace;
        if (marked is not null && marked != running)
        {
            throw new ApplicationFailureException(
                $"namespace leak: workflow {Workflow.Info.WorkflowId} runs in {running} but its {what} belongs to {marked}",
                LeakErrorType, nonRetryable: true);
        }
    }

    /// <summary>Activity payload'ının işareti activity'yi alan worker'ın namespace'iyle aynı mı.</summary>
    public static void CheckActivity(byte[] payload)
    {
        var info = ActivityExecutionContext.Current.Info;
        string? marked = Of(payload);
        if ((marked is not null && marked != info.Namespace)
            || (info.IsWorkflowActivity && !string.IsNullOrEmpty(info.WorkflowNamespace) && info.WorkflowNamespace != info.Namespace))
        {
            throw new ApplicationFailureException(
                $"namespace leak: activity {info.ActivityId} of {info.WorkflowId} polled in {info.Namespace} (workflow namespace {info.WorkflowNamespace}) but its payload belongs to {marked}",
                LeakErrorType, nonRetryable: true);
        }
    }
}

public static class LoadActivities
{
    /// <summary>Worker aynı süreçteyse activity'lerin schedule-to-start gecikmesi buraya yazılır.</summary>
    public static LatencyRecorder? Recorder { get; set; }

    /// <summary>Girdiyi geri döner (iş yükü sıfır: ölçülen sunucunun yoludur).</summary>
    [Activity]
    public static byte[] Echo(byte[] payload)
    {
        RecordScheduleToStart();
        NamespaceMarker.CheckActivity(payload);
        FailureInjection.Check(payload);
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
        NamespaceMarker.CheckActivity(payload);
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

    /// <summary>Hata enjeksiyonunda: en çok 3 deneme, 1 sn'den başlayan iki katına çıkan bekleme.</summary>
    public static readonly ActivityOptions Retrying = new()
    {
        StartToCloseTimeout = TimeSpan.FromMinutes(1),
        RetryPolicy = new Temporalio.Common.RetryPolicy
        {
            MaximumAttempts = FailureInjection.MaxAttempts, InitialInterval = TimeSpan.FromSeconds(1), BackoffCoefficient = 2,
        },
    };
    public static readonly ActivityOptions Heartbeat = new() { StartToCloseTimeout = TimeSpan.FromMinutes(5), HeartbeatTimeout = TimeSpan.FromSeconds(30) };
}

/// <summary>activity: başlat, bir activity, bitir (temel verim).</summary>
[Workflow]
public class ActivityWorkflow
{
    [WorkflowRun]
    public Task<byte[]> RunAsync(LoadInput input)
    {
        NamespaceMarker.CheckWorkflow(input);
        return Workflow.ExecuteActivityAsync(() => LoadActivities.Echo(input.Payload), FailureInjection.Options(input));
    }
}

/// <summary>timer: dayanıklı bir zamanlayıcı bekler.</summary>
[Workflow]
public class TimerWorkflow
{
    [WorkflowRun]
    public Task RunAsync(LoadInput input)
    {
        NamespaceMarker.CheckWorkflow(input);
        return Workflow.DelayAsync(input.Interval);
    }
}

/// <summary>signal: <see cref="LoadInput.Count"/> signal gelince biter.</summary>
[Workflow]
public class SignalWorkflow
{
    private int _received;

    [WorkflowRun]
    public async Task<int> RunAsync(LoadInput input)
    {
        NamespaceMarker.CheckWorkflow(input);
        await Workflow.WaitConditionAsync(() => _received >= input.Count);
        return _received;
    }

    [WorkflowSignal]
    public Task ApproveAsync(byte[] payload)
    {
        NamespaceMarker.CheckWorkflow(NamespaceMarker.Of(payload), "signal");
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
        NamespaceMarker.CheckWorkflow(input);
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
        NamespaceMarker.CheckWorkflow(input);
        int done = input.Done;
        int run = 0;
        while (done < input.Count)
        {
            if (input.Every > 0 && run == input.Every)
            {
                var next = input with { Done = done };
                throw Workflow.CreateContinueAsNewException((HistoryWorkflow wf) => wf.RunAsync(next));
            }
            await Workflow.ExecuteActivityAsync(() => LoadActivities.Echo(input.Payload), FailureInjection.Options(input));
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
    public Task<int> RunAsync(LoadInput input)
    {
        NamespaceMarker.CheckWorkflow(input);
        return Workflow.ExecuteActivityAsync(() => LoadActivities.HeartbeatAsync(input.Payload, input.Count, input.Interval), Opts.Heartbeat);
    }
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
        NamespaceMarker.CheckWorkflow(input);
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
