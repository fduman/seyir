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
        var (selected, broken) = JournalChain.Select(rows, 0);
        Assert.Equal(new long[] { 10, 30, 40 }, selected.Select(r => r.TxnId));
        Assert.False(broken);
    }

    [Fact]
    public void Higher_txn_that_does_not_link_is_skipped_for_a_lower_one_that_does()
    {
        var rows = new[] { R(1, 10, 0), R(2, 50, 77), R(2, 20, 10) };
        Assert.Equal(new long[] { 10, 20 }, JournalChain.Select(rows, 0).Selected.Select(r => r.TxnId));
    }

    [Fact]
    public void Node_without_a_linking_write_is_skipped()
    {
        // Çok düğümlü başarısız yazının sahipsiz düğümü (2) zinciri kırmaz; geçerli zincir 1 -> 3 sürer.
        var rows = new[] { R(1, 10, 0), R(2, 20, 99), R(3, 30, 10) };
        var (selected, broken) = JournalChain.Select(rows, 0);
        Assert.Equal(new long[] { 10, 30 }, selected.Select(r => r.TxnId));
        Assert.False(broken);
    }

    [Fact]
    public void Without_an_anchor_the_first_node_takes_its_highest_txn()
    {
        var rows = new[] { R(4, 41, 30), R(4, 40, 30), R(5, 50, 41) };
        Assert.Equal(new long[] { 41, 50 }, JournalChain.Select(rows, anchorTxnId: null).Selected.Select(r => r.TxnId));
    }

    [Fact]
    public void Anchor_continues_the_chain_across_pages()
    {
        var rows = new[] { R(4, 40, 30), R(5, 50, 40) };
        Assert.Equal(2, JournalChain.Select(rows, anchorTxnId: 30).Selected.Count);
        Assert.Empty(JournalChain.Select(rows, anchorTxnId: 7).Selected);
    }

    [Fact]
    public void Full_raw_page_defers_its_last_node_to_the_next_page()
    {
        var read = new JournalRead(new CellId(1), Guid.Empty, Guid.Empty, 1, 100, PageSize: 10);
        var rows = new[] { R(1, 10, 0), R(2, 20, 10), R(3, 30, 20) };
        var page = JournalPaging.Page(rows, rawPageFull: true, read);
        Assert.Equal(new long[] { 1, 2 }, page.Nodes.Select(n => n.NodeId));
        Assert.Equal(new JournalCursor(3, 20), page.Next);
    }
}
