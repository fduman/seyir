using System.Diagnostics;
using Seyir.Core.Queues;

namespace Seyir.Core;

/// <summary>
/// Trace kaynağı ve Temporal'ın span öznitelik adları (common/telemetry/tags.go). Span'lar yalnızca bir dinleyici
/// (OTel) bağlıyken açılır; yoksa maliyet bir <see cref="ActivitySource.HasListeners"/> kontrolüdür. Çekirdek OTel
/// bilmez: kaynak System.Diagnostics'tir, composition root dışa aktarıcıyı "Seyir" adıyla bağlar.
/// </summary>
public static class SeyirTracing
{
    public const string Name = "Seyir";

    public static readonly ActivitySource Source = new(Name);

    public const string WorkflowIdKey = "temporalWorkflowID";
    public const string RunIdKey = "temporalRunID";

    /// <summary>
    /// Yaprak span açar: span başlar ama <see cref="Activity.Current"/> olmaz, çağıranın bağlamı değişmez. İçinde
    /// başka span açılmayan çağrılar (store, düğümler arası istek) için: iç çağrı senkron istisna fırlatsa bile Current
    /// bozulmaz. Dinleyici yoksa null.
    /// </summary>
    public static Activity? StartLeaf(string name, ActivityKind kind)
    {
        if (!Source.HasListeners())
        {
            return null;
        }
        var previous = Activity.Current;
        var span = Source.StartActivity(name, kind);
        if (span is not null)
        {
            // Durmuş bir span Current yapılamaz (atama sessizce yok sayılır, leaf Current kalırdı): onun yerine null.
            Activity.Current = previous is { IsStopped: false } ? previous : null;
        }
        return span;
    }

    /// <summary>
    /// Ayrı bir işe (RPC'den ya da kuyruk görevinden kopan zamanlayıcı, teslim) kök consumer span'ı açar
    /// (Temporal: queue.Execute/&lt;TaskType&gt;): bu işin store ve düğümler arası span'ları çoktan bitmiş bir RPC'nin
    /// altına değil buna bağlanır. Yalnızca async metodun başında çağrılmalı: Current değişikliği o metodun bağlamında
    /// kalır. Dinleyici yoksa yalnızca bağlamı temizler ve null döner.
    /// </summary>
    public static Activity? StartDetachedTask(string taskType, string flowId, string runId, long? taskId = null)
    {
        if (Activity.Current is not null)
        {
            Activity.Current = null;
        }
        if (!Source.HasListeners())
        {
            return null;
        }
        var span = Source.StartActivity("queue.Execute/" + taskType, ActivityKind.Consumer);
        if (span is not null)
        {
            span.SetTag(WorkflowIdKey, flowId);
            span.SetTag(RunIdKey, runId);
            span.SetTag("queue.task.type", taskType);
            if (taskId is { } id)
            {
                span.SetTag("queue.task.id", id);
            }
        }
        return span;
    }

    /// <summary>Hatayı span'a istisna olayı olarak yazar (Temporal: span.RecordError); beklenmeyen hatada durum Error.</summary>
    public static void Fail(Activity? span, Exception error, bool expected)
    {
        ArgumentNullException.ThrowIfNull(error);
        if (span is null)
        {
            return;
        }
        span.AddException(error);
        if (!expected)
        {
            span.SetStatus(ActivityStatusCode.Error, error.GetType().Name);
        }
    }

    /// <summary>
    /// Kuyruk görevinin işlenişini span'a sarar (Temporal: queue.Execute/&lt;TaskType&gt;, consumer). Span işleyici
    /// boyunca Current'tır: işleyicinin store çağrıları ve düğümler arası istekleri onun altında görünür. Span köktür:
    /// döngüyü başlatan bağlamdan kalmış bir span'a bağlanmaz. Yeniden denenecek geçici hatalar (iptal, cell ya da
    /// lane kaybı) span'ı hatalı yapmaz; yalnızca istisna olayı yazılır. Durum <paramref name="state"/> ile geçer:
    /// çağıran statik lambda verir, dinleyici yokken closure ayrılmaz.
    /// </summary>
    internal static async ValueTask<bool> TraceQueueTaskAsync<TState>(string taskType, string flowId, string runId, QueueKey key,
        TState state, Func<TState, ValueTask<bool>> handle)
    {
        using var span = StartDetachedTask(taskType, flowId, runId, key.TaskId);
        try
        {
            return await handle(state).ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            Fail(span, ex, PageProcessor.IsTransient(ex));
            throw;
        }
    }
}
