using Seyir.Testing;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>Lane gözlemi (DescribeTaskQueue): poll eden worker'ların geçmişi, süresi ve üst sınırı.</summary>
public sealed class LaneDescribeTests
{
    private static readonly LaneKey Key = new(new RealmId(Guid.Parse("1f2e3d4c-5b6a-4978-8867-564534231201")), "orders", LaneKind.Step);

    private sealed class NoStarter : ITaskStarter
    {
        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct) =>
            throw new InvalidOperationException("No task expected.");
    }

    private static async Task PollAsync(Lane lane, string identity, double rate = 0) =>
        Assert.Null(await lane.PollAsync(new PollRequest(identity, Guid.NewGuid().ToString()) { RatePerSecond = rate }, TimeSpan.Zero, Ct));

    [Fact]
    public async Task Pollers_are_listed_newest_first_and_forgotten_after_the_history_window()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero));
        using var lane = new Lane(Key, new StickyLaneStore(), new NoStarter(), new LaneOptions { Time = time });

        await PollAsync(lane, "w1", rate: 5);
        time.Advance(TimeSpan.FromSeconds(1));
        await PollAsync(lane, "w2");
        var described = lane.Describe(backlogCount: 7);
        Assert.Equal(["w2", "w1"], described.Pollers.Select(p => p.Identity));
        Assert.Equal(5, described.Pollers[1].RatePerSecond);
        Assert.Equal(time.GetUtcNow(), described.Pollers[0].LastAccess);
        Assert.Equal(7, described.BacklogCount);
        Assert.Equal(0, described.DispatchRate);
        // Teşhis: son poll'dan beri geçen süre; iş verilmediği için son verme yok, bekleyen poll yok (süre sıfırdı).
        Assert.Equal((0, TimeSpan.Zero, null), (described.WaitingPollers, described.SinceLastPoll, described.SinceLastDispatch));

        time.Advance(TimeSpan.FromMinutes(5)); // w1'in son poll'u 5 dk 1 sn önce
        Assert.Equal(["w2"], lane.Describe(0).Pollers.Select(p => p.Identity));
        time.Advance(TimeSpan.FromSeconds(1));
        Assert.Empty(lane.Describe(0).Pollers);
    }

    [Fact]
    public async Task The_oldest_poller_is_forgotten_when_the_history_is_full()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero));
        using var lane = new Lane(Key, new StickyLaneStore(), new NoStarter(), new LaneOptions { Time = time, MaxPollerHistory = 2 });
        foreach (string identity in new[] { "w1", "w2", "w1", "w3" })
        {
            await PollAsync(lane, identity);
            time.Advance(TimeSpan.FromSeconds(1));
        }
        Assert.Equal(["w3", "w1"], lane.Describe(0).Pollers.Select(p => p.Identity));
    }

    [Fact]
    public async Task Waiting_pollers_and_the_time_since_the_last_poll_are_observed()
    {
        var time = new FakeTimeProvider(new DateTimeOffset(2026, 12, 1, 9, 0, 0, TimeSpan.Zero));
        using var lane = new Lane(Key, new StickyLaneStore(), new NoStarter(), new LaneOptions { Time = time });
        Assert.Equal((0, (TimeSpan?)null, 0L), (lane.Describe(0).WaitingPollers, lane.Describe(0).SinceLastPoll, lane.Describe(0).BusyTotal));

        using var stop = new CancellationTokenSource();
        var waiting = lane.PollAsync(new PollRequest("w1", Guid.NewGuid().ToString()), TimeSpan.FromMinutes(5), stop.Token).AsTask();
        await WaitForAsync(() => lane.Describe(0).WaitingPollers == 1);
        time.Advance(TimeSpan.FromSeconds(90));
        Assert.Equal(TimeSpan.FromSeconds(90), lane.Describe(0).SinceLastPoll);
        await stop.CancelAsync();
        try
        {
            Assert.Null(await waiting);
        }
        catch (OperationCanceledException)
        {
        }
        Assert.Equal(0, lane.Describe(0).WaitingPollers);
    }

    private static async Task WaitForAsync(Func<bool> condition)
    {
        for (int i = 0; i < 500 && !condition(); i++)
        {
            await Task.Delay(10, Ct);
        }
        Assert.True(condition());
    }
}
