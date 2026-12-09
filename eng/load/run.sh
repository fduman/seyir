#!/usr/bin/env bash
# Yük testi: ortamı kaldırır (yoksa), yük üreticisini koşturur, raporu eng/load/results altına yazar.
#
# Kullanım: eng/load/run.sh [postgres|sqlite|mongodb|memory] [LoadGen ayarları...]
#   eng/load/run.sh postgres --Scenario=activity --Rate=200 --Duration=00:02:00
#   eng/load/run.sh sqlite --Scenario=timer --Rate=100
# Ortam: SEYIR_ADDR verilirse ortam kaldırılmaz, o adrese yük verilir (ör. Temporal sunucusu).
#        FRESH=1 önce ortamı verisiyle kaldırır (mongodb'de yalnızca MongoDB servislerini) (önceki koşuların workflow'ları ölçümü etkilemesin); memory'de yalnızca
#        bellek sunucusunu yeniden yaratır. memory'de veri koşular arasında birikir: ayrı ölçümler için FRESH=1 verin.
# Doyma taraması: --Rates=50,100,200,400 (her basamak --Duration kadar; rapor basamak listesi).
# Canlı izleme: http://localhost:18888 (Aspire Dashboard; sunucu ve yük üreticisinin metrikleri).
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
store=${1:-postgres}; shift || true
compose=(docker compose -f "$root/eng/load/compose.yaml")
case "$store" in
  postgres) addr=${SEYIR_ADDR:-localhost:7233}; profile=() ;;
  sqlite) addr=${SEYIR_ADDR:-localhost:7243}; profile=(--profile sqlite) ;;
  mongodb) addr=${SEYIR_ADDR:-localhost:7273}; profile=(--profile mongodb) ;;
  memory) addr=${SEYIR_ADDR:-localhost:7263}; profile=(--profile memory) ;;
  *) echo "depo postgres, sqlite, mongodb ya da memory olmalı: $store" >&2; exit 2 ;;
esac
if [ -z "${SEYIR_ADDR:-}" ]; then
  if [ "$store" = mongodb ] && [ "${FRESH:-}" = 1 ]; then
    # Yalnızca MongoDB servisleri (veri konteynerin içinde): PostgreSQL ortamına dokunulmaz.
    "${compose[@]}" "${profile[@]}" rm -sfv mongo seyir-mongo
  elif [ "$store" != memory ] && [ "${FRESH:-}" = 1 ]; then
    "${compose[@]}" --profile '*' down -v --remove-orphans
  fi
  if [ "$store" = memory ]; then
    recreate=(); [ "${FRESH:-}" = 1 ] && recreate=(--force-recreate)
    "${compose[@]}" "${profile[@]}" up -d --build --wait ${recreate[@]+"${recreate[@]}"} seyir-memory aspire
  elif [ "$store" = mongodb ]; then
    # Yalnızca MongoDB'li sunucu: PostgreSQL'li Seyir aynı makinede CPU paylaşmasın diye kaldırılmaz, ama yük almaz.
    "${compose[@]}" "${profile[@]}" up -d --build --wait mongo seyir-mongo aspire
  else
    "${compose[@]}" ${profile[@]+"${profile[@]}"} up -d --build --wait
  fi
fi
mkdir -p "$root/eng/load/results"
commit=$(git -C "$root" rev-parse --short HEAD)$(git -C "$root" diff --quiet HEAD -- src || echo "+kirli")
if [ -n "${SEYIR_ADDR:-}" ]; then
  label="dış sunucu $SEYIR_ADDR"
else
  label="$store seyir=$commit seyir_cpus=${SEYIR_CPUS:-4} pg_cpus=${PG_CPUS:-4}"
  if [ "$store" = mongodb ]; then label="$label stripes=${SEYIR_MONGO_STRIPES:-64} pool=${SEYIR_MONGO_POOL:-100}"; fi
fi
run_id=$(date -u +%Y%m%d-%H%M%S)
dotnet run -c Release --project "$root/bench/Seyir.LoadGen" -- \
  --Address="$addr" --OtlpEndpoint=http://localhost:4317 --RunId="$run_id" \
  --Label="$label" \
  --Output="$root/eng/load/results/$run_id-$store.json" "$@"
