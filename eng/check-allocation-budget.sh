#!/usr/bin/env bash
# BenchmarkDotNet JSON sonuçlarını eng/allocation-budget.json ile karşılaştırır.
set -euo pipefail
RESULTS="${1:?kullanım: eng/check-allocation-budget.sh <BenchmarkDotNet results klasörü>}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
python3 - "$RESULTS" "$ROOT/eng/allocation-budget.json" <<'PY'
import glob, json, sys
results, budget_file = sys.argv[1], sys.argv[2]
budget = {k: v for k, v in json.load(open(budget_file)).items() if not k.startswith("_")}
failed = False
seen = set()
for path in glob.glob(f"{results}/*-report-full-compressed.json") + glob.glob(f"{results}/*-report-full.json"):
    for b in json.load(open(path)).get("Benchmarks", []):
        key = f'{b["Type"]}.{b["Method"]}'
        if key not in budget:
            continue
        seen.add(key)
        memory = b.get("Memory")
        if not memory or "BytesAllocatedPerOperation" not in memory:
            print(f"EKSİK: {key} için bellek ölçümü yok ([MemoryDiagnoser] eksik mi?)")
            failed = True
            continue
        allocated = memory["BytesAllocatedPerOperation"]
        status = "OK" if allocated <= budget[key] else "BÜTÇE AŞILDI"
        print(f"{status}: {key} {b.get('Parameters','')} -> {allocated} B (bütçe {budget[key]} B)")
        failed |= allocated > budget[key]
for key in budget:
    if key not in seen:
        print(f"EKSİK: bütçedeki {key} sonuçlarda bulunamadı")
        failed = True
sys.exit(1 if failed else 0)
PY
