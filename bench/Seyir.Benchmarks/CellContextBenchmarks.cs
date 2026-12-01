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
}
