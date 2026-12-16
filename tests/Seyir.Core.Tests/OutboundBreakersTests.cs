using Microsoft.Extensions.Time.Testing;
using Seyir.Core.Queues;

namespace Seyir.Core.Tests;

/// <summary>Giden çağrı hedeflerinin devre kesicisi: açılma eşiği, tek deneme çağrısı, eski sonuçların yok sayılması.</summary>
public sealed class OutboundBreakersTests
{
    private static readonly OutboundDestination Slow = new("realm", "slow");
    private static readonly OutboundDestination Other = new("realm", "other");

    private readonly FakeTimeProvider _time = new();

    private static void Call(OutboundBreakers breakers, OutboundDestination destination, BreakerReport report)
    {
        Assert.Equal(BreakerDecision.Allow, breakers.TryAcquire(destination, out long permit));
        breakers.Report(destination, permit, report);
    }

    private OutboundBreakers Tripped()
    {
        var breakers = new OutboundBreakers(_time);
        for (int i = 0; i < 6; i++)
        {
            Call(breakers, Slow, BreakerReport.Failure);
        }
        return breakers;
    }

    [Fact]
    public void It_opens_after_more_than_five_consecutive_failures_and_only_for_that_destination()
    {
        var breakers = new OutboundBreakers(_time);
        for (int i = 0; i < 5; i++)
        {
            Call(breakers, Slow, BreakerReport.Failure);
        }
        Call(breakers, Slow, BreakerReport.Success); // art arda değil
        for (int i = 0; i < 5; i++)
        {
            Call(breakers, Slow, BreakerReport.Failure);
            Call(breakers, Slow, BreakerReport.Neutral); // ne sayar ne sıfırlar
        }
        Assert.False(breakers.IsOpen(Slow));
        Call(breakers, Slow, BreakerReport.Failure);
        Assert.True(breakers.IsOpen(Slow));
        Assert.Equal(BreakerDecision.Reject, breakers.TryAcquire(Slow, out _));
        Assert.Equal(BreakerDecision.Allow, breakers.TryAcquire(Other, out _));
    }

    [Fact]
    public void One_probe_passes_after_the_open_period_and_decides()
    {
        var breakers = Tripped();
        _time.Advance(TimeSpan.FromSeconds(60));
        Assert.Equal(BreakerDecision.Allow, breakers.TryAcquire(Slow, out long probe));
        Assert.Equal(BreakerDecision.Wait, breakers.TryAcquire(Slow, out _));
        breakers.Report(Slow, probe, BreakerReport.Failure);
        Assert.Equal(BreakerDecision.Reject, breakers.TryAcquire(Slow, out _));

        _time.Advance(TimeSpan.FromSeconds(60));
        Assert.Equal(BreakerDecision.Allow, breakers.TryAcquire(Slow, out probe));
        breakers.Report(Slow, probe, BreakerReport.Neutral); // hedefe ulaşmadı: sıradaki dener
        Call(breakers, Slow, BreakerReport.Success);
        Call(breakers, Slow, BreakerReport.Failure);
        Assert.False(breakers.IsOpen(Slow)); // sayaç sıfırdan başladı
    }

    [Fact]
    public void Results_of_calls_started_before_it_opened_are_ignored()
    {
        var breakers = new OutboundBreakers(_time);
        Assert.Equal(BreakerDecision.Allow, breakers.TryAcquire(Slow, out long early));
        for (int i = 0; i < 6; i++)
        {
            Call(breakers, Slow, BreakerReport.Failure);
        }
        breakers.Report(Slow, early, BreakerReport.Success);
        Assert.True(breakers.IsOpen(Slow));

        _time.Advance(TimeSpan.FromSeconds(60));
        Assert.Equal(BreakerDecision.Allow, breakers.TryAcquire(Slow, out _));
        breakers.Report(Slow, early, BreakerReport.Failure);
        Assert.Equal(BreakerDecision.Wait, breakers.TryAcquire(Slow, out _)); // deneme sürüyor
    }

    [Fact]
    public void The_defer_delay_doubles_up_to_three_minutes_and_never_ends_before_the_breaker_does()
    {
        var open = TimeSpan.FromSeconds(60);
        Assert.Equal(TimeSpan.FromSeconds(1), OutboundProcessor.DeferDelay(OutboundDeferral.QueueFull, 0, open, 0));
        Assert.Equal(TimeSpan.FromSeconds(8), OutboundProcessor.DeferDelay(OutboundDeferral.QueueFull, 3, open, 0));
        Assert.Equal(open, OutboundProcessor.DeferDelay(OutboundDeferral.BreakerOpen, 0, open, 0));
        Assert.Equal(TimeSpan.FromSeconds(72), OutboundProcessor.DeferDelay(OutboundDeferral.BreakerOpen, 0, open, 1));
        Assert.Equal(TimeSpan.FromSeconds(1), OutboundProcessor.DeferDelay(OutboundDeferral.Unreachable, 0, open, 0));
        Assert.Equal(TimeSpan.FromSeconds(30), OutboundProcessor.DeferDelay(OutboundDeferral.Unreachable, 9, open, 0));
        Assert.Equal(TimeSpan.FromMinutes(3), OutboundProcessor.DeferDelay(OutboundDeferral.BreakerOpen, int.MaxValue, open, 0));
    }

    [Fact]
    public void Describe_sees_the_breaker_as_tripped_until_the_trial_call_succeeds()
    {
        var breakers = Tripped();
        Assert.True(breakers.IsTripped(Slow));
        Assert.False(breakers.IsTripped(Other));
        _time.Advance(TimeSpan.FromSeconds(61));
        Assert.True(breakers.IsTripped(Slow)); // deneme çağrısı henüz yapılmadı
        Call(breakers, Slow, BreakerReport.Success);
        Assert.False(breakers.IsTripped(Slow));
    }
}
