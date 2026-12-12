using Seyir.Testing;
using Microsoft.Extensions.Time.Testing;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>Poll yanıtlarındaki poller ölçekleme önerileri (Temporal: PollerScalingDecision).</summary>
public sealed class LanePollerScalingTests
{
    private static readonly LaneKey Key = new(new RealmId(Guid.Parse("6a1b2c3d-4e5f-4061-8273-94a5b6c7d8e9")), "orders", LaneKind.Turn);

    private readonly FakeTimeProvider _time = new(new DateTimeOffset(2026, 12, 8, 9, 0, 0, TimeSpan.Zero));

    /// <summary>İşi başlatılmış sayar; flow kimliği "stale" ile başlayan iş bayattır (null).</summary>
    private sealed class Starter(FakeTimeProvider time) : ITaskStarter
    {
        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct) =>
            ValueTask.FromResult<StartedTask?>(record.FlowId.StartsWith("stale", StringComparison.Ordinal) ? null
                : new StartedTurn(FlowTaskStarter.FlowOf(record), "wf", 2, 3, 1, 0, time.GetUtcNow(), time.GetUtcNow(), []));
    }

    private static DispatchRecord Record(string flowId) => new()
    {
        RealmId = Key.Realm.Value.ToString("N"),
        FlowId = flowId,
        RunId = Guid.NewGuid().ToString(),
        TaskQueue = "orders",
        Turn = new TurnDispatch { ScheduledEventId = 2, Attempt = 1 },
    };

    private Lane NewLane(LaneOptions? options = null) =>
        new(Key, new StickyLaneStore(), new Starter(_time), (options ?? new LaneOptions()) with { Time = _time });

    private static async Task<StartedTask> PollAsync(Lane lane, string identity = "w1") =>
        (await lane.PollAsync(new PollRequest(identity, Guid.NewGuid().ToString()), TimeSpan.FromMinutes(1), Ct))!;

    [Fact]
    public async Task A_task_that_waited_in_the_backlog_suggests_more_pollers_and_a_fresh_one_does_not()
    {
        using var lane = NewLane();
        await lane.OfferAsync(Record("f1"), Ct); // poller yok: backlog'a
        Assert.Equal(0, (await PollAsync(lane)).ScalingDelta); // hemen alındı

        await lane.OfferAsync(Record("f2"), Ct);
        _time.Advance(TimeSpan.FromMilliseconds(250));
        Assert.Equal(1, (await PollAsync(lane)).ScalingDelta); // lane'de 250 ms bekledi
    }

    [Fact]
    public async Task A_poll_that_waited_long_for_a_sync_match_suggests_fewer_pollers()
    {
        using var lane = NewLane();
        var poll = PollAsync(lane);
        await WaitForAsync(() => lane.Describe(0).WaitingPollers == 1);
        _time.Advance(TimeSpan.FromSeconds(1));
        await lane.OfferAsync(Record("f1"), Ct); // bekleyen poll'a senkron eşleşir
        Assert.Equal(-1, (await poll).ScalingDelta);

        poll = PollAsync(lane);
        await WaitForAsync(() => lane.Describe(0).WaitingPollers == 1);
        _time.Advance(TimeSpan.FromMilliseconds(500));
        await lane.OfferAsync(Record("f2"), Ct);
        Assert.Equal(0, (await poll).ScalingDelta); // kısa bekleme: öneri yok
    }

    [Fact]
    public async Task Scale_up_decisions_are_rate_limited_per_worker()
    {
        using var lane = NewLane();
        for (int i = 0; i < 15; i++)
        {
            await lane.OfferAsync(Record($"f{i}"), Ct);
        }
        _time.Advance(TimeSpan.FromSeconds(1)); // hepsi bekledi; kova zaten dolu (10 jeton)
        var deltas = new List<int>();
        for (int i = 0; i < 15; i++)
        {
            deltas.Add((await PollAsync(lane)).ScalingDelta);
        }
        Assert.Equal(10, deltas.Count(d => d == 1)); // tek worker: saniyede 10 karar

        await lane.OfferAsync(Record("late"), Ct);
        _time.Advance(TimeSpan.FromMilliseconds(300)); // üç jeton doldu, iş 300 ms bekledi
        Assert.Equal(1, (await PollAsync(lane)).ScalingDelta);
    }

    [Fact]
    public async Task More_workers_allow_more_decisions()
    {
        using var lane = NewLane();
        for (int i = 0; i < 15; i++)
        {
            await lane.OfferAsync(Record($"f{i}"), Ct);
        }
        _time.Advance(TimeSpan.FromSeconds(1));
        var deltas = new List<int>();
        for (int i = 0; i < 15; i++)
        {
            deltas.Add((await PollAsync(lane, i % 2 == 0 ? "w1" : "w2")).ScalingDelta);
        }
        Assert.All(deltas, d => Assert.Equal(1, d)); // iki worker: karar başına yarım jeton
    }

    [Fact]
    public async Task Stale_tasks_count_as_consumed_for_the_add_to_dispatch_ratio()
    {
        using var lane = NewLane();
        var deltas = new List<int>();
        for (int i = 0; i < 20; i++)
        {
            await lane.OfferAsync(Record($"stale{i}"), Ct); // backlog'da bayat çıkacak
            await lane.OfferAsync(Record($"f{i}"), Ct);
            deltas.Add((await PollAsync(lane)).ScalingDelta); // bayatı atar, geçerliyi verir
        }
        // Eklenen = verilen + atılan: backlog büyümüyor, öneri yok (bayatlar sayılmasa oran 2 olurdu).
        Assert.All(deltas, d => Assert.Equal(0, d));
    }

    [Fact]
    public async Task Adding_faster_than_consuming_suggests_more_pollers_once_there_are_enough_samples()
    {
        using var lane = NewLane();
        var deltas = new List<int>();
        for (int i = 0; i < 12; i++)
        {
            await lane.OfferAsync(Record($"a{i}"), Ct);
            await lane.OfferAsync(Record($"b{i}"), Ct); // her turda iki iş gelir, biri verilir
            deltas.Add((await PollAsync(lane)).ScalingDelta);
        }
        Assert.All(deltas.Take(9), d => Assert.Equal(0, d)); // pencerede 10'dan az iş verildi
        Assert.Equal(1, deltas[9]); // 20 eklendi, 10 verildi
        Assert.All(deltas.Skip(10), d => Assert.Equal(0, d)); // kova boşaldı: sonuç 0 olsa da her karar jeton harcar (Temporal gibi)
    }

    [Fact]
    public async Task No_suggestions_when_poller_scaling_is_disabled()
    {
        using var lane = NewLane(new LaneOptions { PollerScaling = false });
        await lane.OfferAsync(Record("f1"), Ct);
        _time.Advance(TimeSpan.FromSeconds(5));
        Assert.Equal(0, (await PollAsync(lane)).ScalingDelta);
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
