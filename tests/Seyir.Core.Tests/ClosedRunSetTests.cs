using Seyir.Core.Flows;

namespace Seyir.Core.Tests;

public sealed class ClosedRunSetTests
{
    [Fact]
    public void Keeps_only_the_most_recent_runs_up_to_its_capacity()
    {
        var set = new ClosedRunSet(3);
        var ids = Enumerable.Range(0, 5).Select(_ => Guid.NewGuid()).ToArray();
        foreach (var id in ids)
        {
            set.Add(id);
            set.Add(id); // tekrar eklemek sırayı ve sayıyı değiştirmez
        }
        Assert.Equal(3, set.Count);
        Assert.False(set.Contains(ids[0]));
        Assert.False(set.Contains(ids[1]));
        Assert.True(set.Contains(ids[2]) && set.Contains(ids[3]) && set.Contains(ids[4]));
    }

    [Fact]
    public void Zero_capacity_remembers_nothing()
    {
        var set = new ClosedRunSet(0);
        set.Add(Guid.NewGuid());
        Assert.Equal(0, set.Count);
    }
}
