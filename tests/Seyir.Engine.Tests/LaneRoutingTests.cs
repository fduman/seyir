using Microsoft.Extensions.Time.Testing;
using Seyir.Cluster.Membership;
using Seyir.Core;
using Seyir.Core.Lanes;
using Seyir.Core.Ports;
using Seyir.Features.Node;
using Seyir.Protocol.Persistence;

namespace Seyir.Engine.Tests;

/// <summary>
/// Lane yönlendirmesi: dispatch lane'in sahibine gider (yerel, uzak ya da bilinmiyorsa geçici hata); denetleyici
/// başka düğüme düşen lane'i kapatır, kalanların sahipliğini üyelik değişince yeniden doğrulatır ve store'u düzenli
/// aralıklarla yeniden okutur.
/// </summary>
public sealed class LaneRoutingTests
{
    private static readonly RealmId Realm = new(Guid.Parse("0f1e2d3c-4b5a-4968-8776-655443322110"));
    private static readonly TimeSpan ShortPoll = TimeSpan.FromMilliseconds(50);

    private static LaneKey Lane(string name) => new(Realm, name, LaneKind.Turn);

    private static DispatchRecord Record(string queue) => new()
    {
        RealmId = Realm.Value.ToString("N"),
        FlowId = "flow-1",
        RunId = Guid.NewGuid().ToString(),
        TaskQueue = queue,
        Turn = new TurnDispatch { ScheduledEventId = 2 },
    };

    private static MembershipView View(long version) => new(new CellRing([new ClusterMember("self", "self:1")]), version, SelfLive: true, LastSuccessTimestamp: 0);

    [Fact]
    public async Task Dispatch_goes_to_the_remote_owner_with_the_chosen_partition()
    {
        var peers = new RecordingPeers();
        using var lanes = new LaneRegistry(new CountingLaneStore(), new NeverStarter());
        var sink = new RoutedDispatchSink(lanes, _ => LaneRoute.Remote("other:7233"), peers);

        await sink.DispatchAsync(Record("orders"), Ct);

        var (address, lane) = Assert.Single(peers.Offers);
        Assert.Equal("other:7233", address);
        Assert.Equal(Lane("orders"), lane);
        Assert.Empty(lanes.Snapshot()); // yerelde lane açılmadı
    }

    [Fact]
    public async Task Dispatch_without_a_known_owner_is_a_transient_failure()
    {
        using var lanes = new LaneRegistry(new CountingLaneStore(), new NeverStarter());
        var sink = new RoutedDispatchSink(lanes, _ => LaneRoute.Unknown, new RecordingPeers());
        await Assert.ThrowsAsync<LaneUnavailableException>(() => sink.DispatchAsync(Record("orders"), Ct).AsTask());
        // Uzak sahip var ama taşıma yok (tek düğüm kurulumu): yine geçici.
        var local = new RoutedDispatchSink(lanes, _ => LaneRoute.Remote("other:7233"), peers: null);
        await Assert.ThrowsAsync<LaneUnavailableException>(() => local.DispatchAsync(Record("orders"), Ct).AsTask());
    }

    [Fact]
    public async Task Controller_closes_moved_lanes_refreshes_on_change_and_rechecks_periodically()
    {
        var store = new CountingLaneStore();
        using var lanes = new LaneRegistry(store, new NeverStarter());
        var owned = new HashSet<string> { "mine", "moving" };
        var time = new FakeTimeProvider();
        var controller = new LaneController(lanes, k => owned.Contains(k.Name) ? LaneRoute.Local : LaneRoute.Remote("other:1"), TimeSpan.FromSeconds(10), time);

        var mine = lanes.Get(Lane("mine"));
        var moving = lanes.Get(Lane("moving"));
        Assert.Null(await mine.PollAsync(new PollRequest("w", "p1"), ShortPoll, Ct)); // epoch alındı, store okundu
        Assert.Equal((1, 1), (store.Acquires(Lane("mine")), store.Reads(Lane("mine"))));

        controller.Reconcile(View(1), fresh: true); // ilk görüntü: değişiklik -> yeniden doğrula
        Assert.Null(await mine.PollAsync(new PollRequest("w", "p2"), ShortPoll, Ct));
        Assert.Equal((2, 2), (store.Acquires(Lane("mine")), store.Reads(Lane("mine"))));

        controller.Reconcile(View(1), fresh: true); // değişiklik yok, aralık dolmadı: store'a dokunulmaz
        Assert.Null(await mine.PollAsync(new PollRequest("w", "p3"), ShortPoll, Ct));
        Assert.Equal((2, 2), (store.Acquires(Lane("mine")), store.Reads(Lane("mine"))));

        time.Advance(TimeSpan.FromSeconds(10));
        controller.Reconcile(View(1), fresh: true); // düzenli yoklama: yeniden okunur, epoch alınmaz
        Assert.Null(await mine.PollAsync(new PollRequest("w", "p4"), ShortPoll, Ct));
        Assert.Equal((2, 3), (store.Acquires(Lane("mine")), store.Reads(Lane("mine"))));

        owned.Remove("moving");
        var waiting = moving.PollAsync(new PollRequest("w", "p5"), TimeSpan.FromSeconds(10), Ct).AsTask();
        await WaitForAsync(() => moving.WaitingPollers == 1);
        controller.Reconcile(View(2), fresh: true);
        Assert.Null(await waiting); // kapatılan lane'in poller'ı boş döner
        Assert.DoesNotContain(lanes.Snapshot(), l => l.Key == Lane("moving"));
        Assert.Contains(lanes.Snapshot(), l => ReferenceEquals(l, mine));

        // Kapatılmış lane'e gecikmiş bir teklif kabul edilmez (yazsaydı iş kimsenin belleğine girmezdi).
        await Assert.ThrowsAsync<LaneUnavailableException>(() => moving.OfferAsync(Record("moving"), Ct).AsTask());
    }

    private static async Task WaitForAsync(Func<bool> condition)
    {
        var deadline = DateTime.UtcNow.AddSeconds(10);
        while (!condition() && DateTime.UtcNow < deadline)
        {
            await Task.Delay(10, Ct);
        }
        Assert.True(condition());
    }

    private sealed class RecordingPeers : IPeerNodes
    {
        public List<(string Address, LaneKey Lane)> Offers { get; } = [];

        public ValueTask OfferAsync(string address, LaneKey lane, DispatchRecord record, CancellationToken ct)
        {
            Offers.Add((address, lane));
            return ValueTask.CompletedTask;
        }

        public ValueTask<StartedTask?> StartAsync(string address, DispatchRecord record, PollRequest poll, CancellationToken ct) =>
            throw new NotSupportedException();

        public ValueTask<Protocol.Node.DeliverResponse> DeliverAsync(string address, Protocol.Node.Delivery delivery, CancellationToken ct) =>
            throw new NotSupportedException();
    }

    private sealed class NeverStarter : ITaskStarter
    {
        public ValueTask<StartedTask?> TryStartAsync(DispatchRecord record, PollRequest poll, CancellationToken ct) =>
            throw new NotSupportedException();
    }

    /// <summary>Boş, sayan lane store'u: kaç kez epoch alındığı ve okunduğu.</summary>
    private sealed class CountingLaneStore : ILaneStore
    {
        public ValueTask<int> DeleteRealmAsync(RealmId realm, int limit, CancellationToken ct) => ValueTask.FromResult(0);

        private readonly Dictionary<LaneKey, (int Acquires, int Reads)> _counts = [];
        private readonly Lock _lock = new();

        public int Acquires(LaneKey lane)
        {
            lock (_lock)
            {
                return _counts.GetValueOrDefault(lane).Acquires;
            }
        }

        public int Reads(LaneKey lane)
        {
            lock (_lock)
            {
                return _counts.GetValueOrDefault(lane).Reads;
            }
        }

        public ValueTask<Epoch> AcquireAsync(LaneKey lane, CancellationToken ct)
        {
            lock (_lock)
            {
                var c = _counts.GetValueOrDefault(lane);
                _counts[lane] = (c.Acquires + 1, c.Reads);
                return ValueTask.FromResult(new Epoch(c.Acquires + 1));
            }
        }

        public ValueTask<bool> AppendAsync(LaneKey lane, Epoch epoch, IReadOnlyList<LaneTask> tasks, CancellationToken ct) => ValueTask.FromResult(true);

        public ValueTask<IReadOnlyList<LaneTask>> ReadAsync(LaneKey lane, short subqueue, LaneCursor after, int limit, CancellationToken ct)
        {
            lock (_lock)
            {
                var c = _counts.GetValueOrDefault(lane);
                _counts[lane] = (c.Acquires, c.Reads + 1);
            }
            return ValueTask.FromResult<IReadOnlyList<LaneTask>>([]);
        }

        public ValueTask<bool> CompleteAsync(LaneKey lane, Epoch epoch, IReadOnlyCollection<LaneTaskId> taskNos, CancellationToken ct) => ValueTask.FromResult(true);
    }
}
