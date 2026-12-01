#!/usr/bin/env bash
# Temporal'ın resmî yük aracı omes ile yük: Go worker'ı ve senaryoyu compose ağında koşturur, sonucu
# eng/load/results altına yazar. Seyir'in kendi aracıyla (eng/load/run.sh) aynı yükü Temporal sunucusuna da vermek için.
#
# Kullanım: eng/load/omes.sh <omes senaryosu> [omes run-scenario bayrakları...]
#   eng/load/omes.sh workflow_with_single_noop_activity --duration 2m --max-iterations-per-second 100 --max-concurrent 1000
# Ortam: OMES_SERVER (varsayılan seyir:7233, compose ağındaki adres). Verilirse Seyir ortamı kaldırılmaz.
#
# omes eşzamanlılığı sınırlı kapalı döngüdür (--max-concurrent; --max-iterations-per-second yalnızca tavan): gecikmeleri
# Seyir.LoadGen'in açık döngü rakamlarıyla yan yana konmaz, verimler karşılaştırılır. omes worker'ı compose'un içinde
# (OMES_CPUS, varsayılan 2), LoadGen host'ta koşar.
#
# Seyir.LoadGen senaryolarının omes karşılıkları (birebir aynı değil; omes "kitchen sink" workflow'u kullanır) ve
# Seyir'e karşı durumları (1 Aralık 2026, omes go-latest, 3 iterasyon):
#   activity  -> workflow_with_single_noop_activity   geçiyor
#   timer     -> workflow_with_many_timers            geçiyor
#   signal    -> out_of_order_signals                 geçiyor
#   history   -> workflow_with_many_actions           yalnızca --max-concurrent 1 ile: child ID'leri iterasyona değil koşuya
#                                                     bağlı (omes-<koşu>-child-wf-N); eşzamanlı iterasyonlar aynı ID'yi
#                                                     başlatır, çalışan child'a ChildWorkflowExecutionAlreadyStarted doğru yanıt
#   karışık (child, signal, query, update, continue-as-new) -> throughput_stress   GEÇMİYOR: ExecuteMultiOperation
#                                                     (update-with-start) Seyir'de yok (Unimplemented), iterasyonlar bitmez
set -euo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
scenario=${1:?omes senaryosu gerekli (docker run --rm temporaliotest/omes:cli-latest list-scenarios)}; shift
run_id=omes-$(date -u +%Y%m%d-%H%M%S)
compose=(docker compose -f "$root/eng/load/compose.yaml")
export OMES_SCENARIO="$scenario" OMES_RUN_ID="$run_id"
if [ -z "${OMES_SERVER:-}" ]; then
  export OMES_SERVER=seyir:7233
  "${compose[@]}" up -d --build --wait
fi
mkdir -p "$root/eng/load/results"
"${compose[@]}" --profile omes up -d --force-recreate omes-worker
trap '"${compose[@]}" --profile omes stop omes-worker > /dev/null' EXIT
"${compose[@]}" --profile omes-cli run --rm omes run-scenario --scenario "$scenario" --run-id "$run_id" \
  --server-address "$OMES_SERVER" --export-result-file "/results/$run_id-$scenario.json" "$@"
