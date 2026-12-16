#!/usr/bin/env bash
# Çökme testi (iki düğüm): karışık yük altında zombi sahip, belirsiz commit ve çökme enjekte edilir; sonra her
# workflow'un geçmişi doğrulanır (bench/Seyir.LoadGen --Mode=verify).
#
# Hata takvimi (yük başladıktan sonra, saniye):
#   25  seyir2 docker pause ile 25 sn dondurulur (üyelik süresi 10 sn): cell'leri seyir'e geçer; çözülünce kira kaybını
#       henüz bilmeyen zombi sahip olarak çalışır.
#   65  Commit'ler bozulur (chaos_break_commits). PostgreSQL'deki Seyir bağlantıları 10 sn boyunca her saniye sonlandırılır: commit'i süren bağlantılar sonucu
#       belirsiz yazı üretir.
#   90  seyir2 SIGKILL, 5 sn sonra yeniden başlar.
#   82  (yalnızca MongoDB) birincil 5 sn görevi bırakır (replSetStepDown): yazılar seçim bitene kadar reddedilir.
#   110 Veritabanı SIGKILL (çökme kurtarması), hemen yeniden başlar.
#   140 seyir2 yeniden 20 sn dondurulur.
# Yük: activity, signal, child, history (continue-as-new), timer, nexus ve nexusasync senaryoları paralel, 2 dk. İstemci geçici hatalarda
# 3 dk'ya kadar yeniden dener (--RetryFor): her iterasyon tamamlanmalı, her ID'nin workflow'u bulunmalı.
#
# Kullanım: [CHAOS_STORE=mongodb] eng/load/chaos2.sh [etiket]   (çıktı: BenchmarkDotNet.Artifacts/<etiket>.out ve <etiket>/ dizini)
# Çıkış kodu 0 yalnızca bütün kapılar geçerse: iterasyonların hepsi tamamlandı, açık run, zamanı gelmiş kuyruk görevi ve
# lane görevi yok, run sayısı beklenene eşit (yinelenen run yok), geçmiş doğrulaması temiz.
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
nodes=(seyir seyir2)
tag=${1:-chaos2}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
mkdir -p "$dir"
. eng/load/chaos-lib.sh
chaos_compose chaos
db=$project-postgres-1; [ "$store" = mongodb ] && db=$project-mongo-1
{
  chaos_up || exit 1
  chaos_load 00:02:00

  (
    sleep 25; echo "=== $(date +%T) pause seyir2"; docker pause $project-seyir2-1
    sleep 25; echo "=== $(date +%T) unpause seyir2"; docker unpause $project-seyir2-1
    sleep 15; echo "=== $(date +%T) veritabanı bağlantıları ve commit'ler bozuluyor"; chaos_break_commits
    sleep 7
    if [ "$store" = mongodb ]; then
      echo "=== $(date +%T) MongoDB birincili bırakıyor (stepDown)"
      m 'const r = db.adminCommand({replSetStepDown: 5, secondaryCatchUpPeriodSecs: 0, force: true}); print("stepDown ok", r.ok)'
    fi
    sleep 8; echo "=== $(date +%T) kill seyir2"; docker kill -s KILL $project-seyir2-1; sleep 5; docker start $project-seyir2-1
    sleep 15; echo "=== $(date +%T) kill veritabanı"; docker kill -s KILL $db; docker start $db
    sleep 30; echo "=== $(date +%T) pause seyir2"; docker pause $project-seyir2-1
    sleep 20; echo "=== $(date +%T) unpause seyir2"; docker unpause $project-seyir2-1
  ) &
  faults=$!
  wait $faults
  for job in $(jobs -p); do wait "$job"; done
  echo "=== $(date +%T) yük bitti"
  sleep 30
  chaos_gates
} > "$out" 2>&1
echo done >> "$out"
grep -q "^chaos-result=0" "$out"
