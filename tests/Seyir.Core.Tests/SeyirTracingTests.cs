using System.Diagnostics;

namespace Seyir.Core.Tests;

/// <summary>
/// Yaprak span çağıranın bağlamını değiştirmez; ayrı iş kök span açar. Bağlamı çoktan bitmiş bir span'ı taşıyan
/// (RPC'den kopmuş zamanlayıcı gibi) kod da bozulmaz.
/// </summary>
public sealed class SeyirTracingTests : IDisposable
{
    private readonly ActivityListener _listener = new()
    {
        ShouldListenTo = source => source.Name == SeyirTracing.Name,
        Sample = (ref _) => ActivitySamplingResult.AllDataAndRecorded,
    };

    public SeyirTracingTests() => ActivitySource.AddActivityListener(_listener);

    public void Dispose() => _listener.Dispose();

    /// <summary>Bağlamında durmuş bir span bulunan yürütme bağlamı (span bittikten sonra çalışan zamanlayıcı gibi).</summary>
    private static (Activity Stopped, ExecutionContext Context) StaleContext()
    {
        // ReSharper disable once ExplicitCallerInfoArgument // span adı bilerek veriliyor
        var finished = SeyirTracing.Source.StartActivity("finished")!;
        var context = ExecutionContext.Capture()!;
        finished.Stop();
        return (finished, context);
    }

    [Fact]
    public void Leaf_span_does_not_become_current_even_when_the_ambient_span_is_stopped()
    {
        var (finished, context) = StaleContext();
        Activity? leaf = null;
        Activity? current = null;
        ExecutionContext.Run(context, _ =>
        {
            leaf = SeyirTracing.StartLeaf("leaf", ActivityKind.Internal);
            current = Activity.Current;
        }, null);

        Assert.NotNull(leaf);
        Assert.Equal(finished.SpanId, leaf.ParentSpanId);
        Assert.Null(current); // durmuş span geri konamaz; leaf Current kalmamalı
        leaf.Stop();
    }

    [Fact]
    public void Detached_task_span_is_a_root_with_temporal_attributes()
    {
        var (_, context) = StaleContext();
        Activity? task = null;
        Activity? current = null;
        ExecutionContext.Run(context, _ =>
        {
            task = SeyirTracing.StartDetachedTask("WorkflowTaskTimeout", "wf", "run", 7);
            current = Activity.Current;
        }, null);

        Assert.NotNull(task);
        Assert.Equal(default, task.ParentSpanId);
        Assert.Same(task, current);
        Assert.Equal("queue.Execute/WorkflowTaskTimeout", task.DisplayName);
        Assert.Equal(ActivityKind.Consumer, task.Kind);
        Assert.Equal("wf", task.GetTagItem(SeyirTracing.WorkflowIdKey));
        Assert.Equal("run", task.GetTagItem(SeyirTracing.RunIdKey));
        Assert.Equal(7L, task.GetTagItem("queue.task.id"));
        task.Stop();
    }
}
