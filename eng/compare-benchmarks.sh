#!/usr/bin/env bash
# İki BenchmarkDotNet JSON sonuç klasörünü karşılaştırır (önceki gece -> bu koşu).
# - Allocation (bayt/işlem) %5'ten ve 64 bayttan fazla artarsa: Core benchmark'larında hata, Store'da uyarı
#   (sürücü ve veritabanı allocation'ı koşudan koşuya oynar).
# - Ortalama süre %25'ten fazla artarsa: uyarı (paylaşımlı CI makinesinde süre gürültülüdür, build'i kırmaz).
# Sonuç tablosu $GITHUB_STEP_SUMMARY varsa oraya da yazılır.
set -euo pipefail
BASE="${1:?kullanım: eng/compare-benchmarks.sh <önceki results klasörü> <yeni results klasörü>}"
NEW="${2:?kullanım: eng/compare-benchmarks.sh <önceki results klasörü> <yeni results klasörü>}"
python3 - "$BASE" "$NEW" <<'PY'
import glob, json, os, sys

ALLOC_RATIO, ALLOC_BYTES, TIME_RATIO = 1.05, 64, 1.25

def load(folder):
    out = {}
    for path in glob.glob(f"{folder}/*-report-full-compressed.json") + glob.glob(f"{folder}/*-report-full.json"):
        for b in json.load(open(path)).get("Benchmarks", []):
            if ": Dry" in b.get("DisplayInfo", ""):
                continue
            key = f'{b["Type"]}.{b["Method"]}' + (f'({b["Parameters"]})' if b.get("Parameters") else "")
            out[key] = {
                "store": b.get("Namespace", "").endswith(".Store"),
                "mean": (b.get("Statistics") or {}).get("Mean"),
                "alloc": (b.get("Memory") or {}).get("BytesAllocatedPerOperation"),
            }
    return out

base, new = load(sys.argv[1]), load(sys.argv[2])
failed = False
rows = []
for key in sorted(new):
    n, b = new[key], base.get(key)
    if b is None:
        rows.append((key, "yeni", "", ""))
        continue
    notes = []
    if n["alloc"] is not None and b["alloc"] is not None:
        grew = n["alloc"] - b["alloc"]
        if n["alloc"] > b["alloc"] * ALLOC_RATIO and grew > ALLOC_BYTES:
            level = "warning" if n["store"] else "error"
            print(f"::{level}::{key}: allocation {b['alloc']} B -> {n['alloc']} B")
            notes.append("allocation arttı")
            failed |= level == "error"
    if n["mean"] and b["mean"] and n["mean"] > b["mean"] * TIME_RATIO:
        print(f"::warning::{key}: süre {b['mean']:.0f} ns -> {n['mean']:.0f} ns")
        notes.append("yavaşladı")
    def fmt(v, unit):
        return "" if v is None else f"{v:,.0f} {unit}"
    rows.append((key, ", ".join(notes) or "ok",
                 f"{fmt(b['mean'], 'ns')} -> {fmt(n['mean'], 'ns')}",
                 f"{fmt(b['alloc'], 'B')} -> {fmt(n['alloc'], 'B')}"))
for key in sorted(set(base) - set(new)):
    print(f"::warning::{key}: önceki gecede vardı, bu koşuda sonuç yok (kaldırıldı ya da koşmadı)")
    rows.append((key, "kaldırıldı", "", ""))

table = ["| Benchmark | Durum | Süre | Allocation |", "|---|---|---|---|"]
table += [f"| `{k}` | {s} | {t} | {a} |" for k, s, t, a in rows]
print("\n".join(table))
summary = os.environ.get("GITHUB_STEP_SUMMARY")
if summary:
    with open(summary, "a") as f:
        f.write("## Benchmark karşılaştırması (önceki gece -> bu koşu)\n\n" + "\n".join(table) + "\n")
sys.exit(1 if failed else 0)
PY
