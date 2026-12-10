#!/usr/bin/env bash
# Rolling deploy ölçümü (R0, docs/plan-kesintisiz-deploy.md): üç düğüm, önünde Envoy (gRPC health'e göre dağıtır),
# karışık yük. İstemciler SDK'nın VARSAYILAN yeniden deneme ayarıyla koşar (--RetryFor yok): kullanıcının göreceği hata
# sayısı ölçülür. Kapı yoktur; doğruluk denetimi bilgi amaçlıdır (başarısız iterasyonlar beklenir).
#
# Modlar:
#   rolling  sırayla n1, n2, n3: docker stop -t 30 (SIGTERM, Kubernetes'in 30 sn'lik süresi), hemen yeniden başlat,
#            sağlıklı olunca 40 sn bekle.
#   kill     n2 SIGKILL, 10 sn sonra başlar; 110 sn sonra n1 SIGKILL, 10 sn sonra başlar.
#   replace  n3 docker stop -t 30, yerine yeni NodeId'li seyir4 (n4) başlar (Kubernetes Deployment'taki yeni pod adı).
#   pgpause  arıza yok; PostgreSQL her 60 sn'de 2 sn dondurulur (docker pause). Yanlış "öldü" kararı (üyelik değişimi,
#            cell kaybı) olmamalı. Süre SEYIR_CHAOS_DURATION (varsayılan 5 dk; ölçüt koşusu 00:30:00).
#
# Kullanım: eng/load/chaos5.sh <rolling|kill|replace|pgpause> [etiket]
# Çıktı: BenchmarkDotNet.Artifacts/<etiket>.out, <etiket>/ (yük raporları, ham örnekler raw-*.csv, olaylar events.csv,
# düğüm logları node-*.log, analiz analysis.txt).
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
mode=${1:?mod: rolling, kill, replace ya da pgpause}
duration=${SEYIR_CHAOS_DURATION:-00:05:00}
tag=${2:-chaos5-$mode}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
rm -rf "$dir"; mkdir -p "$dir"
nodes=(seyir seyir2 seyir3)
. eng/load/chaos-lib.sh
c=(docker compose -p $project -f eng/load/compose.yaml -f eng/load/compose.rolling.yaml)
events=$dir/events.csv
echo "unix_ms,event" > "$events"
ev() { echo "$(python3 -c 'import time; print(int(time.time()*1000))'),$1" >> "$events"; echo "=== $(date +%T) $1"; }
healthy() { # $1 servis; sağlıklı olana kadar en çok 120 sn
  local i
  for i in $(seq 240); do
    [ "$(docker inspect -f '{{.State.Health.Status}}' $project-$1-1 2>/dev/null)" = healthy ] && return 0
    sleep 0.5
  done
  return 1
}
graceful() { ev "stop-begin $1"; docker stop -t 30 $project-$1-1 > /dev/null; ev "stop-end $1"; }
start() { ev "start-begin $1"; docker start $project-$1-1 > /dev/null; healthy $1; ev "healthy $1"; }
kill9() { ev "kill $1"; docker kill -s KILL $project-$1-1 > /dev/null; }

load() { # $1 süre
  local s
  for s in "${scenarios[@]}"; do
    # shellcheck disable=SC2046
    SEYIR_LOADGEN_RAW=$dir/raw-$s.csv lg --Address=localhost:7300 --Scenario=$s $(scenario_args $s) \
      --Duration=$1 --Warmup=00:00:00 --Drain=00:03:00 --RunId=$tag-$s --Output=$dir/$s.json > $dir/$s.log 2>&1 &
  done
}

{
  chaos_up || exit 1
  sleep 5
  ev load-start
  load $duration
  case $mode in
    rolling)
      sleep 40
      for n in "${nodes[@]}"; do graceful $n; start $n; sleep 40; done ;;
    kill)
      sleep 40; kill9 seyir2; sleep 10; start seyir2
      sleep 110; kill9 seyir; sleep 10; start seyir ;;
    replace)
      sleep 40; graceful seyir3; ev "start-begin seyir4"; "${c[@]}" --profile spare up -d --no-deps seyir4; healthy seyir4; ev "healthy seyir4" ;;
    pgpause)
      end=$(( $(date +%s) + $(echo "$duration" | awk -F: '{print $1*3600+$2*60+$3}') - 30 ))
      while [ "$(date +%s)" -lt "$end" ]; do
        sleep 58; ev "pause postgres"; docker pause $project-postgres-1 > /dev/null; sleep 2
        docker unpause $project-postgres-1 > /dev/null; ev "unpause postgres"
      done ;;
    *) echo "bilinmeyen mod $mode"; exit 2 ;;
  esac
  ev faults-done
  for job in $(jobs -p); do wait "$job"; done
  ev load-done
  for n in seyir seyir2 seyir3 seyir4; do docker logs -t $project-$n-1 > $dir/node-$n.log 2>&1 || true; done
  echo "--- yük raporları (senaryo Attempted Started Completed Failed Incomplete hatalar)"
  for s in "${scenarios[@]}"; do
    python3 -c "import json; r=json.load(open('$dir/$s.json'))[0]; print('$s', r['Attempted'], r['Started'], r['Completed'], r['Failed'], r['Incomplete'], r['Errors'])" 2>&1
  done
  echo "--- veritabanı: açık run, geride kalan kuyruk görevi, lane görevi"
  sleep 20
  db_gate running; db_gate due; db_gate lane; db_gate statuses
  echo "--- geçmiş doğrulaması (bilgi; bulunamayan = başlatması hata almış)"
  for s in "${scenarios[@]}"; do
    n=$(python3 -c "import json; print(json.load(open('$dir/$s.json'))[0]['Attempted'])")
    extra=(); [ "$s" = signal ] && extra=(--Signals=5)
    lg --Address=localhost:7233 --Mode=verify --Scenario=$s --RunId=$tag-$s --VerifyCount="$n" ${extra[@]+"${extra[@]}"} > $dir/verify-$s.log 2>&1
    grep -E "^verify|^SORUN" $dir/verify-$s.log | head -10
  done
  python3 eng/load/analyze-rolling.py "$dir" | tee $dir/analysis.txt
} > "$out" 2>&1
echo done >> "$out"
