using BenchmarkDotNet.Running;

// Sıcak yol benchmark'ları. Gece CI'ı MemoryDiagnoser'ın "Allocated" değerini eng/allocation-budget.json ile karşılaştırır.
BenchmarkSwitcher.FromAssembly(typeof(Seyir.Benchmarks.CellRouterBenchmarks).Assembly).Run(args);
