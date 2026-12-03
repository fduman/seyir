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
nodes=(seyir seyir2)
tag=${1:-chaos2}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
mkdir -p "$dir"
. eng/load/chaos-lib.sh
{
  chaos_up || exit 1
  chaos_load 00:02:00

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
  chaos_gates
} > "$out" 2>&1
echo done >> "$out"
grep -q "^chaos-result=0" "$out"
