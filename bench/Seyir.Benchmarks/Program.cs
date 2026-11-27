using BenchmarkDotNet.Attributes;
using BenchmarkDotNet.Running;
using Seyir.Core;
using Seyir.Core.Cells;

// Sıcak yol benchmark'ları. CI, MemoryDiagnoser'ın "Allocated" sütununu bütçeyle karşılaştırır:
// Route için bütçe 0 B.
BenchmarkSwitcher.FromAssembly(typeof(CellRouterBenchmarks).Assembly).Run(args);

[MemoryDiagnoser]
public class CellRouterBenchmarks
{
    private readonly CellRouter _router = new(4096);
    private readonly RealmId _realm = new(Guid.NewGuid());

    [Params("order-42", "a-much-longer-flow-identifier-with-tenant-prefix-and-uuid-6f1d2c3b-4a59-4e6f")]
    public string FlowId { get; set; } = "";

    [Benchmark]
    public CellId Route() => _router.Route(_realm, FlowId);
}
