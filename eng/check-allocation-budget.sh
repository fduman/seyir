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
for path in glob.glob(f"{results}/*-report-full-compressed.json") + glob.glob(f"{results}/*-report-full.json"):
    for b in json.load(open(path)).get("Benchmarks", []):
        key = f'{b["Type"]}.{b["Method"]}'
        if key not in budget:
            continue
        allocated = (b.get("Memory") or {}).get("BytesAllocatedPerOperation", 0)
        status = "OK" if allocated <= budget[key] else "BÜTÇE AŞILDI"
        print(f"{status}: {key} {b.get('Parameters','')} -> {allocated} B (bütçe {budget[key]} B)")
        failed |= allocated > budget[key]
sys.exit(1 if failed else 0)
PY
