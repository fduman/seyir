#!/bin/bash
# Küme analizinin kurallarını hata oluşturarak doğrular: ortamı senaryonun ayarıyla kaldırır, yük verir, analizi izler.
# Kullanım: eng/load/diagnose/run.sh <senaryo>
#   baseline  sağlıklı, 20 poller (bulgu beklenmez)
#   pollers   SDK varsayılan poller'ları, 200/sn → node.schedule_to_start_high (workflow task'ları, "Sunucu rahat": worker tarafı)
#   pool      bağlantı havuzu 3              → node.db_pool_exhausted
#   pause     PostgreSQL 25 sn duraklatılır  → node.store_slow, node.db_pool_exhausted, node.queue_behind, node.store_errors,
#                                              node.task_errors, cluster.membership_stale, cluster.view_unavailable
#   sqlite    SQLite deposuna 300/sn         → node.sqlite_writer_busy, node.queue_behind
#   cache     MaxCachedFlows=10, uzun timer  → node.flow_cache_churn
# Çıktı: eng/load/results/diagnose-<senaryo>.log (izleyici) ve diagnose-<senaryo>-load.log (yük üreticisi).
# Ortamı kaldırmak: docker compose -p seyir-diag -f eng/load/diagnose/compose.yaml --profile sqlite down -v
set -u
R=$(cd "$(dirname "$0")/../../.." && pwd); D=$R/eng/load/diagnose; O=$R/eng/load/results; mkdir -p $O
C=(docker compose -p seyir-diag -f $D/compose.yaml)
s=$1
addr=localhost:7333
# Worker'ın kendisi darboğaz olmasın (SDK varsayılan poller'ları ~180/sn'de doyar): pollers senaryosu dışında 20 poller.
load=(--Scenario=activity --Rate=150 --Duration=00:01:30 --Warmup=00:00:05 --Drain=00:00:30 --WorkflowPollers=20 --ActivityPollers=20)
watch=150
case "$s" in
  baseline) env=() ;;
  pollers) env=(); load=(--Scenario=activity --Rate=200 --Duration=00:01:30 --Warmup=00:00:05 --Drain=00:00:30) ;;
  pool) env=(DIAG_POOL=3) ;;
  pause) env=() ;;
  cache) env=(DIAG_CACHE=10); load=(--Scenario=timer --Timer=00:00:20 --Rate=150 --Duration=00:01:30 --Warmup=00:00:05 --Drain=00:00:40 --WorkflowPollers=20 --ActivityPollers=20) ;;
  sqlite) env=(); addr=localhost:7343; load=(--Scenario=activity --Rate=300 --Duration=00:01:30 --Warmup=00:00:05 --Drain=00:00:30 --WorkflowPollers=20 --ActivityPollers=20) ;;
  *) echo "bilinmeyen senaryo $s"; exit 2 ;;
esac
"${C[@]}" --profile sqlite down -v >/dev/null 2>&1
"${C[@]}" build seyir > $O/diagnose-$s-build.log 2>&1 || { tail -20 $O/diagnose-$s-build.log; exit 1; }
if [ "$s" = sqlite ]; then
  env "${env[@]+"${env[@]}"}" "${C[@]}" --profile sqlite up -d --wait seyir-sqlite > $O/diagnose-$s-up.log 2>&1
else
  env "${env[@]+"${env[@]}"}" "${C[@]}" up -d --wait postgres seyir > $O/diagnose-$s-up.log 2>&1
fi
(dotnet run $D/watch.cs -- $addr $watch > $O/diagnose-$s.log 2>&1) &
wpid=$!
sleep 8
if [ "$s" = pause ]; then
  (sleep 45; docker pause seyir-diag-postgres-1; sleep 25; docker unpause seyir-diag-postgres-1) &
fi
dotnet run -c Release --project $R/bench/Seyir.LoadGen -- --Address=$addr --RunId=diag-$s-$(date +%H%M%S) "${load[@]}" > $O/diagnose-$s-load.log 2>&1
wait $wpid
tail -40 $O/diagnose-$s.log
