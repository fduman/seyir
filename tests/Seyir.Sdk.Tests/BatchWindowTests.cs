using Seyir.Features.Batch;

namespace Seyir.Sdk.Tests;

/// <summary>Batch işinin eşzamanlılık penceresi (AIMD): hızlı işlemlerle büyür, yavaşlama ya da yeniden denemeyle küçülür.</summary>
public sealed class BatchWindowTests
{
    private sealed class Clock : TimeProvider
    {
        public long Ticks;

        public override long TimestampFrequency => TimeSpan.TicksPerSecond;

        public override long GetTimestamp() => Ticks;

        public void Advance(TimeSpan by) => Ticks += by.Ticks;
    }

    private static readonly TimeSpan Fast = TimeSpan.FromMilliseconds(3);

    [Fact]
    public void Window_grows_by_one_per_full_window_of_fast_operations_up_to_the_maximum()
    {
        var window = new BatchWindow(6, new Clock());
        Assert.Equal(BatchWindow.Initial, window.Limit);
        for (int i = 0; i < 4; i++)
        {
            window.Record(Fast, retried: false);
        }
        Assert.Equal(5, window.Limit);
        for (int i = 0; i < 100; i++)
        {
            window.Record(Fast, retried: false);
        }
        Assert.Equal(6, window.Limit);
        Assert.Equal(1, new BatchWindow(1).Limit);
    }

    [Fact]
    public void Fast_failures_do_not_lower_the_floor_or_shrink_the_window()
    {
        // Kapanmış hedefin NotFound'u çok hızlı döner; taban olsaydı gerçek sonlandırmaların hepsi yavaş sayılırdı.
        var clock = new Clock();
        var window = new BatchWindow(64, clock);
        var normal = TimeSpan.FromMilliseconds(5);
        for (int i = 0; i < 500; i++)
        {
            window.Record(TimeSpan.FromMilliseconds(0.2), retried: false, failed: true);
            window.Record(normal, retried: false);
            clock.Advance(TimeSpan.FromMilliseconds(1));
        }
        Assert.True(window.Limit > BatchWindow.Initial, $"window {window.Limit}");
    }

    [Fact]
    public void Slow_or_retried_operations_shrink_the_window_at_most_once_per_interval()
    {
        var clock = new Clock();
        var window = new BatchWindow(64, clock);
        for (int i = 0; i < 3000; i++)
        {
            window.Record(Fast, retried: false);
        }
        Assert.Equal(64, window.Limit);
        clock.Advance(BatchWindow.DecreaseEvery);

        var slow = Fast * 2 + BatchWindow.Slack + TimeSpan.FromMilliseconds(1);
        window.Record(slow, retried: false);
        Assert.Equal(48, window.Limit);
        window.Record(slow, retried: false); // aynı yavaşlama: hemen yeniden küçülmez
        Assert.Equal(48, window.Limit);
        clock.Advance(BatchWindow.DecreaseEvery);
        window.Record(Fast, retried: true);
        Assert.Equal(36, window.Limit);
        window.Record(Fast * 2 + BatchWindow.Slack, retried: false); // eşikte: yavaş sayılmaz
        Assert.Equal(36, window.Limit);

        for (int i = 0; i < 20; i++)
        {
            clock.Advance(BatchWindow.DecreaseEvery);
            window.Record(slow, retried: false);
        }
        Assert.Equal(1, window.Limit); // en az bir
    }

    [Fact]
    public void An_old_floor_is_relaxed_so_a_lucky_sample_does_not_pin_the_window()
    {
        var clock = new Clock();
        var window = new BatchWindow(64, clock);
        window.Record(TimeSpan.FromMilliseconds(1), retried: false); // taban 1 ms
        var normal = TimeSpan.FromMilliseconds(40);
        clock.Advance(BatchWindow.FloorAge);
        for (int i = 0; i < 8; i++)
        {
            clock.Advance(BatchWindow.FloorAge);
            window.Record(normal, retried: false); // taban her seferinde ikiye katlanır
        }
        int before = window.Limit;
        for (int i = 0; i < 200; i++)
        {
            window.Record(normal, retried: false);
        }
        Assert.True(window.Limit > before, $"{window.Limit} > {before}");
    }

    [Fact]
    public void Rate_is_uncapped_by_default_and_capped_by_the_cluster_setting_when_given()
    {
        Assert.True(double.IsPositiveInfinity(BatchRunner.RateOf(0, 0))); // varsayılan: tavan yok
        Assert.Equal(100, BatchRunner.RateOf(100, 0)); // istekteki tavan
        Assert.Equal(2500, BatchRunner.RateOf(0, 2500)); // küme tavanı
        Assert.Equal(2500, BatchRunner.RateOf(10_000, 2500)); // istek küme tavanını aşamaz
        Assert.Equal(10, BatchRunner.RateOf(10, 2500));
        Assert.Equal(0, new Seyir.Features.Node.BatchOptions().MaxOperationsPerSecond);
    }
}
