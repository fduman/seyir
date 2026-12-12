using Seyir.Core.Flows;
using Temporalio.Api.Common.V1;

namespace Seyir.Core.Tests;

/// <summary>Öncelik birleştirme ve doğrulama (Temporal: <c>common/priorities</c>).</summary>
public sealed class PrioritiesTests
{
    [Fact]
    public void Merge_takes_each_set_field_from_the_override()
    {
        var run = new Priority { PriorityKey = 2, FairnessKey = "kiracı", FairnessWeight = 3 };
        Assert.Same(run, Priorities.Merge(run, null));
        Assert.Same(run, Priorities.Merge(null, run));
        Assert.Null(Priorities.Merge(null, null));
        Assert.Equal(new Priority { PriorityKey = 5, FairnessKey = "kiracı", FairnessWeight = 3 },
            Priorities.Merge(run, new Priority { PriorityKey = 5 }));
        Assert.Equal(new Priority { PriorityKey = 2, FairnessKey = "başka", FairnessWeight = 0.5f },
            Priorities.Merge(run, new Priority { FairnessKey = "başka", FairnessWeight = 0.5f }));
        Assert.Equal(2, run.PriorityKey); // girdi değişmez
    }

    [Fact]
    public void Validate_matches_temporal_messages()
    {
        Assert.Null(Priorities.Validate(null));
        Assert.Null(Priorities.Validate(new Priority { PriorityKey = 99, FairnessKey = new string('a', 64) })); // kırpılır, hata değil
        Assert.Equal("priority key can't be negative", Priorities.Validate(new Priority { PriorityKey = -1 }));
        Assert.Equal("fairness key length exceeds limit", Priorities.Validate(new Priority { FairnessKey = new string('ş', 33) })); // 66 bayt
        Assert.Equal("must be greater than zero", Priorities.Validate(new Priority { FairnessWeight = -0.1f }));
    }
}
