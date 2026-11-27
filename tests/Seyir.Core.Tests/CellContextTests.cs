using Seyir.Core.Cells;
using Seyir.Core.Ports;
using Seyir.Core.Queues;
using Seyir.Testing;

namespace Seyir.Core.Tests;

/// <summary>Doğruluk kuralları 1 ve 3'ün testleri. Bellek içi sahte store ile, deterministik.</summary>
public sealed class CellContextTests
{
    private static readonly Blob Empty = new(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));
    private static readonly CellId Cell = new(7);

    [Fact]
    public async Task Reader_cannot_pass_an_uncommitted_write()
    {
        var store = new InMemoryCellLeaseStore();
        await using var ctx = (await CellContext.AcquireAsync(Cell, store, () => Empty, default))!;

        var slow = (await ctx.BeginWriteAsync(1, default))!.Value;   // küçük ID, henüz commit edilmedi
        var fast = (await ctx.BeginWriteAsync(1, default))!.Value;   // büyük ID
        await ctx.CompleteWriteAsync(fast, outcomeKnown: true, default);

        // Okuyucu yavaş yazının anahtarını geçemez.
        Assert.Equal(slow.MinKey, ctx.DispatchReadLimit());

        await ctx.CompleteWriteAsync(slow, outcomeKnown: true, default);
        Assert.True(ctx.DispatchReadLimit() > fast.MinKey);
    }

    [Fact]
    public async Task Unknown_outcome_bumps_epoch_before_releasing_reader()
    {
        var store = new InMemoryCellLeaseStore();
        await using var ctx = (await CellContext.AcquireAsync(Cell, store, () => Empty, default))!;
        var epochBefore = ctx.Epoch;

        var ticket = (await ctx.BeginWriteAsync(1, default))!.Value;
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: false, default);

        Assert.True(ctx.Epoch > epochBefore);
        Assert.True(ticket.Epoch < ctx.Epoch); // geciken yazı artık fence'e takılır
    }

    [Fact]
    public async Task Renewal_never_steals_back_from_a_new_owner()
    {
        var store = new InMemoryCellLeaseStore();
        await using var first = (await CellContext.AcquireAsync(Cell, store, () => Empty, default))!;
        await using var second = (await CellContext.AcquireAsync(Cell, store, () => Empty, default))!;

        // İlk sahip ID bloğunu bitirip yenilemeye çalışırsa kaybettiğini anlamalı, geri çalmamalı.
        var ticket = (await first.BeginWriteAsync(1, default))!.Value;
        await first.CompleteWriteAsync(ticket, outcomeKnown: false, default);

        Assert.False(first.IsOwned);
        Assert.Equal(second.Epoch, store.EpochOf(Cell));
    }

    [Theory]
    [InlineData(Fault.LostBeforeCommit)]
    [InlineData(Fault.LostAfterCommit)]
    public async Task Ambiguous_lease_write_is_resolved_not_reported_as_lost(Fault fault)
    {
        var store = new FaultInjectingCellLeaseStore(new InMemoryCellLeaseStore());
        await using var ctx = (await CellContext.AcquireAsync(Cell, store, () => Empty, default))!;
        var epochBefore = ctx.Epoch;

        store.InjectNext(fault);
        var ticket = (await ctx.BeginWriteAsync(1, default))!.Value;
        await ctx.CompleteWriteAsync(ticket, outcomeKnown: false, default); // kira yenilemesi tetiklenir

        Assert.True(ctx.IsOwned);
        Assert.Equal(epochBefore.Next(), ctx.Epoch);
    }

    [Fact]
    public async Task Different_epochs_never_share_task_ids()
    {
        var store = new InMemoryCellLeaseStore();
        await using var ctx = (await CellContext.AcquireAsync(Cell, store, () => Empty, default))!;
        var a = (await ctx.BeginWriteAsync(3, default))!.Value;
        await ctx.CompleteWriteAsync(a, outcomeKnown: false, default); // epoch artar
        var b = (await ctx.BeginWriteAsync(3, default))!.Value;
        Assert.True(b.Start >= a.End);
        Assert.NotEqual(a.Epoch, b.Epoch);
    }
}
