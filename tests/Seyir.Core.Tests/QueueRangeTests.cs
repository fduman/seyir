using Seyir.Core.Queues;

namespace Seyir.Core.Tests;

/// <summary>Mongo plugin dersi: sınırsız ya da boş aralık silme reddedilmeli, hiçbir şey silinmemeli.</summary>
public sealed class QueueRangeTests
{
    [Fact]
    public void Default_upper_bound_is_rejected() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => QueueRange.Validate(QueueKey.Min, default));

    [Fact]
    public void Max_upper_bound_is_rejected() =>
        Assert.Throws<ArgumentOutOfRangeException>(() => QueueRange.Validate(QueueKey.Min, QueueKey.Max));

    [Fact]
    public void Empty_or_inverted_range_is_rejected()
    {
        Assert.Throws<ArgumentOutOfRangeException>(() => QueueRange.Validate(new QueueKey(0, 10), new QueueKey(0, 10)));
        Assert.Throws<ArgumentOutOfRangeException>(() => QueueRange.Validate(new QueueKey(0, 10), new QueueKey(0, 5)));
    }

    [Fact]
    public void Bounded_range_is_accepted() =>
        QueueRange.Validate(new QueueKey(0, 1), new QueueKey(0, 100));
}
