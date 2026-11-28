using Seyir.Cluster.Membership;
using Seyir.Core;
using Seyir.Core.Ports;

namespace Seyir.Engine.Tests;

/// <summary>Halka: lane'ler de cell'ler gibi düğümlere yayılır; aynı üyelikte her düğüm aynı sahibi görür.</summary>
public sealed class CellRingTests
{
    private static readonly RealmId Realm = new(Guid.Parse("0f1e2d3c-4b5a-4968-8776-655443322110"));

    private static CellRing Ring(params string[] nodes) => new(nodes.Select(n => new ClusterMember(n, $"{n}:7233")));

    [Fact]
    public void Lanes_spread_over_the_members_and_agree_across_ring_instances()
    {
        var one = Ring("a", "b", "c");
        var other = Ring("c", "a", "b");
        var lanes = Enumerable.Range(0, 300).Select(i => new LaneKey(Realm, $"queue-{i}", i % 2 == 0 ? LaneKind.Turn : LaneKind.Step)).ToList();

        var owners = lanes.Select(l => one.OwnerOf(l)!.Value.NodeId).ToList();
        Assert.Equal(owners, lanes.Select(l => other.OwnerOf(l)!.Value.NodeId));
        Assert.All(new[] { "a", "b", "c" }, n => Assert.True(owners.Count(o => o == n) > 50, $"{n} owns too few lanes"));
    }

    [Fact]
    public void Lane_owner_depends_on_realm_kind_and_name()
    {
        var ring = Ring("a", "b", "c", "d");
        var lanes = Enumerable.Range(0, 64).Select(i => new LaneKey(Realm, $"q-{i}", LaneKind.Turn)).ToList();
        // Tür ve realm anahtarı değiştirir: hepsi aynı düğüme düşmez.
        Assert.Contains(lanes, l => ring.OwnerOf(l) != ring.OwnerOf(l with { Kind = LaneKind.Step }));
        Assert.Contains(lanes, l => ring.OwnerOf(l) != ring.OwnerOf(l with { Realm = new RealmId(Guid.NewGuid()) }));
        // Uzun adlar da (yığın tamponunu aşan) çalışır.
        Assert.NotNull(ring.OwnerOf(new LaneKey(Realm, new string('x', 2000), LaneKind.Step)));
    }

    [Fact]
    public void Empty_ring_has_no_owner()
    {
        var ring = Ring();
        Assert.Null(ring.OwnerOf(new LaneKey(Realm, "q", LaneKind.Turn)));
        Assert.Null(ring.OwnerOf(new CellId(1)));
    }
}
