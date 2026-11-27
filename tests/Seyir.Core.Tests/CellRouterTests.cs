using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Queues;

namespace Seyir.Core.Tests;

public sealed class CellRouterTests
{
    private static readonly RealmId Realm = new(Guid.Parse("6f1d2c3b-4a59-4e6f-8a7b-9c0d1e2f3a4b"));

    [Fact]
    public void Same_flow_always_routes_to_same_cell()
    {
        var router = new CellRouter(4096);
        Assert.Equal(router.Route(Realm, "order-42"), router.Route(Realm, "order-42"));
    }

    [Fact]
    public void Cells_are_one_based_and_within_range()
    {
        var router = new CellRouter(16);
        for (int i = 0; i < 10_000; i++)
        {
            int cell = router.Route(Realm, $"flow-{i}").Value;
            Assert.InRange(cell, 1, 16);
        }
    }

    [Fact]
    public void Distribution_is_roughly_uniform()
    {
        var router = new CellRouter(64);
        var counts = new int[65];
        const int flows = 64_000;
        for (int i = 0; i < flows; i++)
        {
            counts[router.Route(Realm, $"flow-{i}").Value]++;
        }
        // Her cell beklenen 1000'in ±%20'si içinde.
        for (int cell = 1; cell <= 64; cell++)
        {
            Assert.InRange(counts[cell], 800, 1200);
        }
    }

    [Fact]
    public void Long_flow_ids_use_pooled_buffer_and_still_route()
    {
        var router = new CellRouter(128);
        string longId = new('x', 10_000);
        Assert.Equal(router.Route(Realm, longId), router.Route(Realm, longId));
    }

    [Fact]
    public void Route_does_not_allocate()
    {
        var router = new CellRouter(4096);
        router.Route(Realm, "warm-up");
        long before = GC.GetAllocatedBytesForCurrentThread();
        for (int i = 0; i < 1000; i++)
        {
            router.Route(Realm, "order-42");
        }
        Assert.Equal(0, GC.GetAllocatedBytesForCurrentThread() - before);
    }
}

public sealed class TaskIdBlockTests
{
    [Fact]
    public void Different_epochs_never_overlap()
    {
        var first = new TaskIdBlock(new Epoch(1), 4);
        var second = new TaskIdBlock(new Epoch(2), 4);
        var ids = new HashSet<long>();
        while (first.TryNext(out long id)) { Assert.True(ids.Add(id)); }
        while (second.TryNext(out long id)) { Assert.True(ids.Add(id)); }
        Assert.Equal(32, ids.Count);
    }

    [Fact]
    public void Reserve_fails_when_block_is_too_small()
    {
        var block = new TaskIdBlock(new Epoch(1), 3);
        Assert.True(block.TryReserve(6, out long start));
        Assert.Equal(8, start);
        Assert.False(block.TryReserve(3, out _));
    }

    [Fact]
    public void Queue_keys_order_by_fire_time_then_task_id()
    {
        var keys = new[] { new QueueKey(5, 1), new QueueKey(1, 9), new QueueKey(1, 2) };
        Array.Sort(keys);
        Assert.Equal(new[] { new QueueKey(1, 2), new QueueKey(1, 9), new QueueKey(5, 1) }, keys);
    }
}
