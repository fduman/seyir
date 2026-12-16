#!/usr/bin/env bash
# Ağ kaos testi (üç düğüm, Faz 7): karışık yük altında Toxiproxy ile ağ hataları ve giriş düğümü çökmesi enjekte edilir;
# sonra chaos2.sh'in kapıları denetlenir (eng/load/chaos-lib.sh).
#
# Ortam: compose.yaml + compose.chaos3.yaml. Düğümlerin veritabanı (pg-nX) ve gelen düğümler arası (in-nX) trafiği
# Toxiproxy'den geçer. Senaryolar düğümlere dağıtılır: activity ve history seyir'e (7233), signal, timer ve nexus seyir2'ye
# (7235), child ve nexusasync seyir3'e (7236); her senaryonun worker'ı da aynı düğümde poll eder.
#
# Hata takvimi (yük başladıktan sonra, saniye):
#   20  seyir2 veritabanından kopar (pg-n2 kapalı), 20 sn: üyeliği ve kirası yenilenemez, cell'leri diğerlerine geçer;
#       kendini çitlemeli, bağlantı dönünce kira kaybını görüp eski sahip olarak yazamamalı.
#   55  seyir3'e gelen düğümler arası trafik kesilir (in-n3 kapalı), 20 sn: seyir3 veritabanını görür, sahipliğini korur;
#       ona iletilen istekler ve iç çağrılar ulaşmaz (sahte devralma olmamalı, istemci yeniden denemeyle tamamlanmalı).
#   90  seyir'in veritabanı yavaşlar (pg-n1 yanıtlarına 300 ± 200 ms gecikme), 25 sn.
#   125 seyir (giriş düğümü, iki senaryonun istemcisi ve worker'ı ona bağlı) SIGKILL, 5 sn sonra başlar.
#   150 seyir2 tam bölünme, kara delik (pg-n2 ve in-n2'ye timeout=0: bağlantı kapanmaz, veri iletilmez), 25 sn; iyileşince
#       proxy'ler kapatılıp açılarak askıdaki bağlantılar kesilir.
#   190 seyir3'e giden yanıtlar kaybolur, istekler ulaşır (in-n3 downstream timeout=0), 20 sn: iletilen istek yürütülür
#       ama çağıran sonucu alamaz (tekrarın tekilleştirilmesi sınanır).
#   225 seyir3'ün duvar saati 90 sn ileri (Seyir:Chaos:Enabled, POST /seyir/chaos/clock), 20 sn sonra geri alınır.
#   260 seyir2'nin duvar saati 90 sn geri, 20 sn sonra geri alınır. Üyelik ve kira veritabanı saatiyle hesaplanır;
#       kayan düğümde etkilenen, onun yazdığı zaman damgaları ve alarm (timer, zaman aşımı) zamanlarıdır.
# Yük 5 dk; istemciler geçici hatalarda 3 dk'ya kadar yeniden dener (--RetryFor).
#
# Kullanım: [CHAOS_STORE=mongodb] eng/load/chaos3.sh [etiket]   (çıktı: BenchmarkDotNet.Artifacts/<etiket>.out ve <etiket>/ dizini)
# Çıkış kodu 0 yalnızca bütün kapılar geçerse (chaos2.sh ile aynı kapılar).
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
nodes=(seyir seyir2 seyir3)
tag=${1:-chaos3}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
mkdir -p "$dir"
. eng/load/chaos-lib.sh
chaos_compose chaos3

# Toxiproxy API'si: tp <yöntem> <yol> [json]
tp() {
  if [ $# -ge 3 ]; then
    curl -fsS -X "$1" "http://localhost:8474$2" -H 'Content-Type: application/json' -d "$3" > /dev/null
  else
    curl -fsS -X "$1" "http://localhost:8474$2" > /dev/null
  fi || echo "toxiproxy: $1 $2 başarısız"
}
proxy() { tp POST "/proxies/$1" "{\"enabled\": $2}"; }
# Kara delik: veri iletilmez, bağlantı kapanmaz. $1 proxy, $2 yön (upstream | downstream).
blackhole() { tp POST "/proxies/$1/toxics" "{\"name\": \"bh-$2\", \"type\": \"timeout\", \"stream\": \"$2\", \"attributes\": {\"timeout\": 0}}"; }
# Düğümün duvar saatini kaydırır: clock <host portu> <ms>
clock() { curl -fsS --http2-prior-knowledge -X POST "http://localhost:$1/seyir/chaos/clock?offsetMs=$2" || echo "saat: $1 $2 başarısız"; }
heal() {
  local t
  # Olmayan toxic 404 döner: sessizce geç.
  for t in bh-upstream bh-downstream lat; do curl -sS -o /dev/null -X DELETE "http://localhost:8474/proxies/$1/toxics/$t"; done
  # Kara delikte askıda kalan bağlantıları kes (gerçek ağda TCP keepalive'ın yapacağını kısaltır).
  proxy "$1" false; proxy "$1" true
}

addr_activity=localhost:7233
addr_history=localhost:7233
addr_signal=localhost:7235
addr_timer=localhost:7235
addr_child=localhost:7236
addr_nexus=localhost:7235
addr_nexusasync=localhost:7236
{
  chaos_up || exit 1
  chaos_load 00:05:00

  (
    sleep 20; echo "=== $(date +%T) seyir2 veritabanından koptu (pg-n2 kapalı)"; proxy pg-n2 false
    sleep 20; echo "=== $(date +%T) pg-n2 açık"; proxy pg-n2 true
    sleep 15; echo "=== $(date +%T) seyir3'e gelen iç trafik kesildi (in-n3 kapalı)"; proxy in-n3 false
    sleep 20; echo "=== $(date +%T) in-n3 açık"; proxy in-n3 true
    sleep 15; echo "=== $(date +%T) seyir'in veritabanı yavaş (pg-n1 +300±200 ms)"
    tp POST /proxies/pg-n1/toxics '{"name": "lat", "type": "latency", "stream": "downstream", "attributes": {"latency": 300, "jitter": 200}}'
    sleep 25; echo "=== $(date +%T) pg-n1 gecikmesi kalktı"; tp DELETE /proxies/pg-n1/toxics/lat
    sleep 10; echo "=== $(date +%T) kill seyir (giriş düğümü)"; docker kill -s KILL $project-seyir-1; sleep 5; docker start $project-seyir-1
    sleep 20; echo "=== $(date +%T) seyir2 tam bölünme, kara delik (pg-n2, in-n2)"
    for p in pg-n2 in-n2; do blackhole $p upstream; blackhole $p downstream; done
    sleep 25; echo "=== $(date +%T) seyir2 bölünmesi iyileşti"; heal pg-n2; heal in-n2
    sleep 15; echo "=== $(date +%T) seyir3'ün yanıtları kayboluyor (in-n3 downstream kara delik)"; blackhole in-n3 downstream
    sleep 20; echo "=== $(date +%T) in-n3 iyileşti"; heal in-n3
    sleep 15; echo "=== $(date +%T) seyir3'ün saati 90 sn ileri"; clock 7236 90000
    sleep 20; echo "=== $(date +%T) seyir3'ün saati düzeldi"; clock 7236 0
    sleep 15; echo "=== $(date +%T) seyir2'nin saati 90 sn geri"; clock 7235 -90000
    sleep 20; echo "=== $(date +%T) seyir2'nin saati düzeldi"; clock 7235 0
  ) &
  faults=$!
  wait $faults
  for job in $(jobs -p); do wait "$job"; done
  echo "=== $(date +%T) yük bitti"
  echo "--- toxiproxy son durum"
  curl -fsS http://localhost:8474/proxies | python3 -c "import json,sys; [print(n, p['enabled'], [t['name'] for t in p['toxics']]) for n, p in sorted(json.load(sys.stdin).items())]"
  sleep 30
  chaos_gates
} > "$out" 2>&1
echo done >> "$out"
grep -q "^chaos-result=0" "$out"
