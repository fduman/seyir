#!/usr/bin/env bash
# Yük testi: ortamı kaldırır (yoksa), yük üreticisini koşturur, raporu eng/load/results altına yazar.
#
# Kullanım: eng/load/run.sh [postgres|sqlite] [LoadGen ayarları...]
#   eng/load/run.sh postgres --Scenario=activity --Rate=200 --Duration=00:02:00
#   eng/load/run.sh sqlite --Scenario=timer --Rate=100
# Ortam: SEYIR_ADDR verilirse ortam kaldırılmaz, o adrese yük verilir (ör. Temporal sunucusu).
#        FRESH=1 önce ortamı verisiyle kaldırır (önceki koşuların workflow'ları ölçümü etkilemesin).
# Doyma taraması: --Rates=50,100,200,400 (her basamak --Duration kadar; rapor basamak listesi).
# Canlı izleme: http://localhost:18888 (Aspire Dashboard; sunucu ve yük üreticisinin metrikleri).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
store=${1:-postgres}; shift || true
compose=(docker compose -f "$root/eng/load/compose.yaml")
case "$store" in
  postgres) addr=${SEYIR_ADDR:-localhost:7233}; profile=() ;;
  sqlite) addr=${SEYIR_ADDR:-localhost:7243}; profile=(--profile sqlite) ;;
  *) echo "depo postgres ya da sqlite olmalı: $store" >&2; exit 2 ;;
esac
if [ -z "${SEYIR_ADDR:-}" ]; then
  if [ "${FRESH:-}" = 1 ]; then
    "${compose[@]}" --profile '*' down -v --remove-orphans
  fi
  "${compose[@]}" ${profile[@]+"${profile[@]}"} up -d --build --wait
fi
mkdir -p "$root/eng/load/results"
commit=$(git -C "$root" rev-parse --short HEAD)$(git -C "$root" diff --quiet HEAD -- src || echo "+kirli")
if [ -n "${SEYIR_ADDR:-}" ]; then
  label="dış sunucu $SEYIR_ADDR"
else
  label="$store seyir=$commit seyir_cpus=${SEYIR_CPUS:-4} pg_cpus=${PG_CPUS:-4}"
fi
run_id=$(date -u +%Y%m%d-%H%M%S)
dotnet run -c Release --project "$root/bench/Seyir.LoadGen" -- \
  --Address="$addr" --OtlpEndpoint=http://localhost:4317 --RunId="$run_id" \
  --Label="$label" \
  --Output="$root/eng/load/results/$run_id-$store.json" "$@"
