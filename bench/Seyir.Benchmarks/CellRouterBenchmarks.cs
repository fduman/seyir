using BenchmarkDotNet.Attributes;
using Seyir.Core;
using Seyir.Core.Cells;

namespace Seyir.Benchmarks;

/// <summary>Bütçe: 0 B (eng/allocation-budget.json).</summary>
[MemoryDiagnoser]
[BenchmarkCategory("Core")]
[InProcess] // BenchmarkDotNet'in ürettiği ara proje kökteki derleme kurallarını devralıp kırılmasın
public class CellRouterBenchmarks
{
    private readonly CellRouter _router = new(4096);
    private readonly RealmId _realm = new(Guid.NewGuid());

    [Params("order-42", "a-much-longer-flow-identifier-with-tenant-prefix-and-uuid-6f1d2c3b-4a59-4e6f")]
    public string FlowId { get; set; } = "";

    [Benchmark]
    public CellId Route() => _router.Route(_realm, FlowId);
}
