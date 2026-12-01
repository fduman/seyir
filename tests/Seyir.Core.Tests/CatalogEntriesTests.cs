using Seyir.Core.Flows;
using Seyir.Core.Queues;
using Seyir.Core.Visibility;
using Seyir.Protocol.Persistence;

namespace Seyir.Core.Tests;

/// <summary>
/// Görünürlük kaydı: görünür durumu değiştiren yazılar tek bir catalog görevi taşır; child kökünü ebeveyninden alır
/// (Temporal: root execution, en üst ata); çalışan run'da geçmiş uzunluğu ve süre yazılmaz.
/// </summary>
public sealed class CatalogEntriesTests
{
    private static readonly DateTimeOffset T0 = new(2026, 11, 29, 9, 0, 0, TimeSpan.Zero);
    private static readonly RealmId Realm = RealmNames.IdOf("default");

    private static FlowMachine Start(string id, FlowParent? parent = null) =>
        FlowMachine.Start(new FlowStartRequest(Realm, id, "req-" + id, "OrderFlow", "orders", null, null, TimeSpan.FromSeconds(10), "client")
        {
            Parent = parent,
        }, Guid.NewGuid(), Guid.NewGuid(), T0);

    private static int CatalogTasks(FlowChanges changes) => changes.Tasks.Count(t => t.Kind == CellQueueKind.Catalog);

    [Fact]
    public void Start_and_close_each_write_one_catalog_task()
    {
        var m = Start("a");
        var started = m.TakeChanges();
        Assert.Equal(1, CatalogTasks(started));
        var record = (CatalogRecord)started.Tasks.Single(t => t.Kind == CellQueueKind.Catalog).Record;
        Assert.Equal(m.Info.RunId, record.RunId);

        var running = CatalogEntries.Of(m, 1, SearchAttributeSchema.Empty);
        Assert.Null(running.CloseTime);
        Assert.Null(running.HistoryLength);
        Assert.Null(running.ExecutionDurationNanos);
        Assert.Equal("a", running.RootFlowId); // kök kendisi
        Assert.Equal(m.Info.RunId, running.RootRunId);

        Assert.Equal(FlowOpResult.Ok, m.Terminate("bitti", null, "client", T0.AddSeconds(3)));
        Assert.Equal(1, CatalogTasks(m.TakeChanges()));
        var closed = CatalogEntries.Of(m, 2, SearchAttributeSchema.Empty);
        Assert.Equal(T0.AddSeconds(3), closed.CloseTime);
        Assert.True(closed.HistoryLength > 0);
        Assert.Equal(3_000_000_000L, closed.ExecutionDurationNanos);
    }

    [Fact]
    public void Child_takes_the_root_of_its_parent()
    {
        var parentRun = Guid.NewGuid().ToString();
        var child = Start("child", new FlowParent(Realm.ToString(), "default", "parent", parentRun, 5));
        Assert.Equal(("parent", parentRun), (CatalogEntries.Of(child, 1, SearchAttributeSchema.Empty).RootFlowId, CatalogEntries.Of(child, 1, SearchAttributeSchema.Empty).RootRunId));

        var rootRun = Guid.NewGuid().ToString();
        var grandchild = Start("grandchild", new FlowParent(Realm.ToString(), "default", "child", child.Info.RunId, 7, "root", rootRun));
        var entry = CatalogEntries.Of(grandchild, 1, SearchAttributeSchema.Empty);
        Assert.Equal(("root", rootRun), (entry.RootFlowId, entry.RootRunId));
        Assert.Equal("child", entry.ParentFlowId);
        // Ebeveyn bilgisi (kök dahil) zincirde taşınır: continue-as-new ve cron ardılları aynı kökü alır.
        Assert.Equal(("root", rootRun), (FlowMachine.ParentOf(grandchild.Info)!.RootFlowId, FlowMachine.ParentOf(grandchild.Info)!.RootRunId));
    }
}
