#!/usr/bin/env bash
# Çökme testi (iki düğüm): karışık yük altında zombi sahip, belirsiz commit ve çökme enjekte edilir; sonra her
# workflow'un geçmişi doğrulanır (bench/Seyir.LoadGen --Mode=verify).
#
# Hata takvimi (yük başladıktan sonra, saniye):
#   25  seyir2 docker pause ile 25 sn dondurulur (üyelik süresi 10 sn): cell'leri seyir'e geçer; çözülünce kira kaybını
#       henüz bilmeyen zombi sahip olarak çalışır.
#   65  PostgreSQL'deki Seyir bağlantıları 10 sn boyunca her saniye sonlandırılır: commit'i süren bağlantılar sonucu
#       belirsiz yazı üretir.
#   90  seyir2 SIGKILL, 5 sn sonra yeniden başlar.
#   110 PostgreSQL SIGKILL (çökme kurtarması), hemen yeniden başlar.
#   140 seyir2 yeniden 20 sn dondurulur.
# Yük: activity, signal, child, history (continue-as-new) ve timer senaryoları paralel, 2 dk. İstemci geçici hatalarda
# 3 dk'ya kadar yeniden dener (--RetryFor): her iterasyon tamamlanmalı, her ID'nin workflow'u bulunmalı.
#
# Kullanım: eng/load/chaos2.sh [etiket]   (çıktı: BenchmarkDotNet.Artifacts/<etiket>.out ve <etiket>/ dizini)
# Çıkış kodu 0 yalnızca bütün kapılar geçerse: iterasyonların hepsi tamamlandı, açık run, zamanı gelmiş kuyruk görevi ve
# lane görevi yok, run sayısı beklenene eşit (yinelenen run yok), geçmiş doğrulaması temiz.
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
c=(docker compose -f eng/load/compose.yaml -f eng/load/compose.chaos.yaml)
tag=${1:-chaos2}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
mkdir -p "$dir"
q() { docker exec seyir-load-postgres-1 psql -U postgres -d seyir -X -A -t -c "$1"; }
lg() { dotnet bench/Seyir.LoadGen/bin/Release/net11.0/Seyir.LoadGen.dll --Address=localhost:7233 "$@"; }
now_ticks="(EXTRACT(EPOCH FROM now()) * 10000000)::bigint + 621355968000000000"
{
  "${c[@]}" --profile '*' down -v --remove-orphans; docker network rm seyir-load_default 2>/dev/null
  "${c[@]}" up -d --build --wait || exit 1
  dotnet build bench/Seyir.LoadGen -c Release -v q -nologo || exit 1

  common=(--Duration=00:02:00 --Warmup=00:00:00 --Drain=00:05:00 --RetryFor=00:03:00)
  lg --Scenario=activity --Rate=40 "${common[@]}" --RunId=$tag-activity --Output=$dir/activity.json > $dir/activity.log 2>&1 &
  lg --Scenario=signal --Rate=15 --Signals=5 "${common[@]}" --RunId=$tag-signal --Output=$dir/signal.json > $dir/signal.log 2>&1 &
  lg --Scenario=child --Rate=5 --Children=5 "${common[@]}" --RunId=$tag-child --Output=$dir/child.json > $dir/child.log 2>&1 &
  lg --Scenario=history --Rate=5 --Activities=20 --ContinueAsNewEvery=5 "${common[@]}" --RunId=$tag-history --Output=$dir/history.json > $dir/history.log 2>&1 &
  lg --Scenario=timer --Rate=20 "${common[@]}" --RunId=$tag-timer --Output=$dir/timer.json > $dir/timer.log 2>&1 &

  (
    sleep 25; echo "=== $(date +%T) pause seyir2"; docker pause seyir-load-seyir2-1
    sleep 25; echo "=== $(date +%T) unpause seyir2"; docker unpause seyir-load-seyir2-1
    sleep 15; echo "=== $(date +%T) PostgreSQL bağlantıları sonlandırılıyor"
    for _ in $(seq 10); do
      q "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = 'seyir' AND backend_type = 'client backend' AND pid <> pg_backend_pid() AND application_name NOT LIKE 'psql%'" | sed 's/^/terminated /'
      sleep 1
    done
    sleep 15; echo "=== $(date +%T) kill seyir2"; docker kill -s KILL seyir-load-seyir2-1; sleep 5; docker start seyir-load-seyir2-1
    sleep 15; echo "=== $(date +%T) kill postgres"; docker kill -s KILL seyir-load-postgres-1; docker start seyir-load-postgres-1
    sleep 30; echo "=== $(date +%T) pause seyir2"; docker pause seyir-load-seyir2-1
    sleep 20; echo "=== $(date +%T) unpause seyir2"; docker unpause seyir-load-seyir2-1
  ) &
  faults=$!
  wait $faults
  for job in $(jobs -p); do wait "$job"; done
  echo "=== $(date +%T) yük bitti"
  sleep 30

  echo "--- yük raporları (Attempted Started Completed Failed Incomplete hatalar)"
  for s in activity signal child history timer; do
    python3 -c "import json,sys; r=json.load(open('$dir/$s.json'))[0]; print('$s', r['Attempted'], r['Started'], r['Completed'], r['Failed'], r['Incomplete'], r['Errors'])" 2>&1
  done
  echo "--- çalışan run (0 olmalı)"
  running=$(q "SELECT count(*) FROM flow_run WHERE status <> 2" 2>&1); echo "$running"
  q "SELECT status, count(*) FROM flow_run GROUP BY 1 ORDER BY 1"
  echo "--- zamanı gelmiş kuyruk görevi (0 olmalı) ve gelecek alarmlar"
  q "SELECT queue_kind, fire_at <= $now_ticks AS due, count(*) FROM cell_queue GROUP BY 1, 2 ORDER BY 1, 2"
  due=$(q "SELECT count(*) FROM cell_queue WHERE fire_at <= $now_ticks" 2>&1)
  echo "--- lane görevi (0 olmalı)"
  lane=$(q "SELECT count(*) FROM lane_task" 2>&1); echo "$lane"
  echo "--- run sayısı (beklenen: activity + signal + child x (1 + 5) + history x 4 + timer)"
  runs=$(q "SELECT count(*) FROM flow_run" 2>&1)
  expected=$(python3 -c "
import json
n = {s: json.load(open('$dir/' + s + '.json'))[0]['Attempted'] for s in ['activity', 'signal', 'child', 'history', 'timer']}
print(n['activity'] + n['signal'] + n['child'] * 6 + n['history'] * 4 + n['timer'])")
  echo "runs=$runs expected=$expected"
  failed=$(python3 -c "
import json
print(sum(r['Failed'] + r['Incomplete'] for s in ['activity', 'signal', 'child', 'history', 'timer'] for r in json.load(open('$dir/' + s + '.json'))))")
  echo "--- kuyruk işleyici hataları (istisna türüne göre)"
  for n in seyir seyir2; do
    docker logs seyir-load-$n-1 2>&1 | grep -A1 "queue processing failed" | sed -E 's/^ +//' \
      | grep -oE '^[A-Za-z.]+(Exception|Error)( \(0x[0-9A-Fa-f]+\))?(: [0-9A-Z]{5})?' | sed -E 's/ \(0x[0-9A-Fa-f]+\)//' | sort | uniq -c | sed "s/^/$n /"
    docker logs seyir-load-$n-1 2>&1 | grep -c "parked" | sed "s/^/$n parked-log-lines /"
  done

  echo "--- geçmiş doğrulaması"
  verify_exit=0
  for s in activity signal child history timer; do
    n=$(python3 -c "import json; print(json.load(open('$dir/$s.json'))[0]['Attempted'])")
    extra=()
    [ "$s" = signal ] && extra=(--Signals=5)
    lg --Mode=verify --RetryFor=00:03:00 --Scenario=$s --RunId=$tag-$s --VerifyCount="$n" ${extra[@]+"${extra[@]}"} > $dir/verify-$s.log 2>&1 || verify_exit=1
    grep -E "^verify|^SORUN" $dir/verify-$s.log | head -20
  done
  echo "verify-exit=$verify_exit"
  result=0
  [ "$failed" = 0 ] || { echo "KAPI: başarısız ya da bitmeyen iterasyon $failed"; result=1; }
  [ "$running" = 0 ] || { echo "KAPI: açık run $running"; result=1; }
  [ "$due" = 0 ] || { echo "KAPI: zamanı gelmiş kuyruk görevi $due"; result=1; }
  [ "$lane" = 0 ] || { echo "KAPI: lane görevi $lane"; result=1; }
  [ "$runs" = "$expected" ] || { echo "KAPI: run sayısı $runs, beklenen $expected"; result=1; }
  [ "$verify_exit" = 0 ] || { echo "KAPI: geçmiş doğrulaması"; result=1; }
  echo "chaos-result=$result"
} > "$out" 2>&1
echo done >> "$out"
grep -q "^chaos-result=0" "$out"
