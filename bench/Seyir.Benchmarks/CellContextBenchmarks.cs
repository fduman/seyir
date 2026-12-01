using BenchmarkDotNet.Attributes;
using Seyir.Core;
using Seyir.Core.Cells;
using Seyir.Core.Ports;

namespace Seyir.Benchmarks;

/// <summary>
/// Her flow yazısının ödediği bedel: task ID ayırma + bekleyen yazı kaydı + tamamlama.
/// Bütçe ilk gece ölçümünden sonra eng/allocation-budget.json'a yazılacak.
/// </summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
public class CellContextBenchmarks
{
    private static readonly Blob Empty = new(ReadOnlyMemory<byte>.Empty, new BlobFormat(BlobFormat.Protobuf, 1));
    private CellContext _ctx = null!;

    [GlobalSetup]
    public async Task SetupAsync() =>
        _ctx = (await CellContext.AcquireAsync(new CellId(1), new NoopLeaseStore(), () => Empty, null, default))!;

    [Benchmark]
    public async Task BeginAndCompleteWrite()
    {
        var ticket = (await _ctx.BeginWriteAsync(2, default))!.Value;
        await _ctx.CompleteWriteAsync(ticket, outcomeKnown: true);
    }

    /// <summary>Kira store'u ölçüme dahil olmasın diye her şeyi kabul eden sahte store.</summary>
    private sealed class NoopLeaseStore : ICellLeaseStore
    {
        public ValueTask<CellLease> GetOrCreateAsync(CellId cell, Func<Blob> initialState, CancellationToken ct) =>
            ValueTask.FromResult(new CellLease(cell, new Epoch(0), Guid.Empty, initialState()));

        public ValueTask<LeaseResult> UpdateAsync(CellId cell, Epoch expected, Epoch next, Guid owner, Blob state, CancellationToken ct) =>
            ValueTask.FromResult(LeaseResult.Held(next));

        public ValueTask<LeaseResult> AssertLeaseAsync(CellId cell, Epoch expected, Guid owner, CancellationToken ct) =>
            ValueTask.FromResult(LeaseResult.Held(expected));
    }
}
