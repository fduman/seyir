using BenchmarkDotNet.Attributes;
using Seyir.Core.Visibility;

namespace Seyir.Benchmarks.Core;

/// <summary>List/Count isteklerinin sorgu dili çevirisi (her istekte bir kez, store'dan önce).</summary>
[MemoryDiagnoser]
[InProcess]
[BenchmarkCategory("Core")]
public class VisibilityQueryBenchmarks
{
    [Params("Simple", "Complex")]
    public string Shape { get; set; } = "";

    private string _query = "";

    [GlobalSetup]
    public void Setup() => _query = Shape switch
    {
        "Simple" => "WorkflowType = 'OrderFlow' AND ExecutionStatus = 'Running'",
        _ => "(WorkflowType = 'OrderFlow' OR WorkflowType = 'RefundFlow') AND ExecutionStatus IN ('Completed', 'Failed') "
            + "AND StartTime BETWEEN '2026-11-01T00:00:00Z' AND '2026-12-01T00:00:00Z' AND WorkflowId STARTS_WITH 'order-'",
    };

    [Benchmark]
    public VisibilityQuery Parse() => VisibilityQueries.Parse(_query, null, BenchData.T0);
}
