using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Queues;

namespace Seyir.Core.Tests;

/// <summary>Küme analizinin iç sinyalleri: kuyruk işleyicisi gecikmesi ve düğüm sayaçları.</summary>
public sealed class NodeCountersTests
{
    [Fact]
    public void Queue_lag_grows_while_busy_and_resets_when_idle()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 3, 12, 0, 0, TimeSpan.Zero));
        var lag = new QueueLag(time);
        Assert.Equal(TimeSpan.Zero, lag.Behind);

        lag.Busy();
        time.Advance(TimeSpan.FromSeconds(3));
        lag.Busy(); // sürmekte olan meşguliyet başlangıcı değiştirmez
        Assert.Equal(TimeSpan.FromSeconds(3), lag.Behind);

        lag.Idle();
        Assert.Equal(TimeSpan.Zero, lag.Behind);

        // Alarm: işlenen ilk alarmın zamanı geçmişteyse gecikme ondan sayılır.
        lag.Busy(time.GetUtcNow().AddSeconds(-40).UtcTicks);
        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Equal(TimeSpan.FromSeconds(41), lag.Behind);
        lag.Idle();
        Assert.Equal(TimeSpan.Zero, lag.Behind);
    }

    [Fact]
    public void Counter_snapshots_subtract_to_an_interval()
    {
        var counters = new NodeCounters();
        counters.WriteTicketWaited(TimeSpan.FromMilliseconds(5));
        var before = counters.Read();
        counters.WriteTicketWaited(TimeSpan.FromMilliseconds(150));
        counters.FlowCacheLookup(hit: true);
        counters.FlowCacheLookup(hit: false);
        counters.FlowCacheEvicted(3);
        counters.SqliteWriterWaited(TimeSpan.FromMilliseconds(2));
        var interval = counters.Read() - before;
        Assert.Equal(new NodeCountersSnapshot(1, TimeSpan.FromMilliseconds(150).Ticks, 1, 1, 1, 3, 1, TimeSpan.FromMilliseconds(2).Ticks), interval);
    }
}
