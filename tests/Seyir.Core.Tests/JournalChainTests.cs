using Seyir.Core.Ports;

namespace Seyir.Core.Tests;

public sealed class JournalChainTests
{
    private static readonly Blob Empty = new(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));

    private static JournalRow R(long node, long txn, long prev) => new(node, txn, prev, Empty);

    [Fact]
    public void Highest_valid_txn_wins_per_node()
    {
        var rows = new[] { R(1, 10, 0), R(3, 30, 10), R(3, 20, 10), R(5, 40, 30) };
        Assert.Equal(new long[] { 10, 30, 40 }, JournalChain.Select(rows, 0).Select(r => r.TxnId));
    }

    [Fact]
    public void Higher_txn_that_does_not_link_is_skipped_for_a_lower_one_that_does()
    {
        var rows = new[] { R(1, 10, 0), R(2, 50, 77), R(2, 20, 10) };
        Assert.Equal(new long[] { 10, 20 }, JournalChain.Select(rows, 0).Select(r => r.TxnId));
    }

    [Fact]
    public void Chain_ends_at_the_first_node_without_a_valid_write()
    {
        var rows = new[] { R(1, 10, 0), R(2, 20, 99), R(3, 30, 20) };
        Assert.Single(JournalChain.Select(rows, 0));
    }

    [Fact]
    public void Continuation_uses_the_previous_page_txn()
    {
        var rows = new[] { R(4, 40, 30), R(5, 50, 40) };
        Assert.Equal(2, JournalChain.Select(rows, previousTxnId: 30).Count);
        Assert.Empty(JournalChain.Select(rows, previousTxnId: 0));
    }
}
