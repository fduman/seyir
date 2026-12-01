using BenchmarkDotNet.Running;

// Sıcak yol benchmark'ları. Gece CI'ı allocation'ı eng/allocation-budget.json ile ve önceki geceyle karşılaştırır.
// Bir benchmark başarısız olursa (doğrulama hatası, GlobalSetup istisnası, Docker yok) çıkış kodu 1: CI sessizce geçmesin.
var summaries = BenchmarkSwitcher.FromAssembly(typeof(Seyir.Benchmarks.CellRouterBenchmarks).Assembly).Run(args);
return summaries.Any(s => s.HasCriticalValidationErrors || s.Reports.Any(r => !r.Success)) ? 1 : 0;
