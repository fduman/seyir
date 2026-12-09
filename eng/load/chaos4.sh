#!/usr/bin/env bash
# Birincil geçişi testi (yalnızca MongoDB): iki Seyir düğümü, üç üyeli replica set. Karışık yük altında birincil
# değiştirilir; özellikle henüz çoğunluğa ulaşmamış (w:1, eşzamansız) commit'lerin geri alınması (rollback) tetiklenir.
#
# "Çoğaltma durdurma": ikincillerde stopReplProducer hata noktası. 3 sn boyunca birincil w:1 commit'leri kabul eder ama
# ikinciller almaz; birincil o anda düşerse yeni birincilde o yazılar yoktur, eskisi dönünce onları geri alır.
#
# Hata takvimi (yük başladıktan sonra, saniye; yaklaşık):
#   25   çoğaltma 3 sn durur, birincil dondurulur (pause); 25 sn sonra çözülür (eski birincil: geri alma).
#   75   çoğaltma 3 sn durur, birincil SIGKILL; 15 sn sonra başlar.
#   115  birincil görevi bırakır (replSetStepDown).
#   135  çoğaltma 3 sn durur, birincil ağdan koparılır (network disconnect); 25 sn sonra bağlanır.
#   180  birincil ve seyir2 aynı anda SIGKILL; 10 sn sonra başlar.
#   210  commit'ler bozulur (chaos_break_commits).
# Yük 4 dk. Kapılar chaos2.sh ile aynı; ayrıca en az bir gerçek geri alma görülmeli (yoksa test sınamamış demektir).
#
# Kullanım: eng/load/chaos4.sh [etiket]   (çıktı: BenchmarkDotNet.Artifacts/<etiket>.out ve <etiket>/ dizini)
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
CHAOS_STORE=mongodb
nodes=(seyir seyir2)
tag=${1:-chaos4}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
mkdir -p "$dir"
. eng/load/chaos-lib.sh
chaos_compose chaos
c+=(-f eng/load/compose.chaos4.mongodb.yaml)
mongo_uri="mongodb://mongo:27017,mongo2:27017,mongo3:27017/seyir?replicaSet=rs0"
members=(mongo mongo2 mongo3)

at() { docker exec $project-$1-1 mongosh --quiet --eval "$2"; }   # tek üyede, doğrudan
# Birincil olan servisin adı; 30 sn içinde yoksa boş.
primary() {
  local n i
  for i in $(seq 30); do
    for n in "${members[@]}"; do
      [ "$(docker inspect -f '{{.State.Status}}' $project-$n-1)" = running ] || continue
      [ "$(at $n 'print(db.hello().isWritablePrimary)' 2>/dev/null)" = true ] && { echo $n; return; }
    done
    sleep 1
  done
}
# $1: birincil; ikincillerde çoğaltmayı $2 = alwaysOn | off
replication() {
  local n
  for n in "${members[@]}"; do
    [ $n = "$1" ] || at $n "const r = db.adminCommand({configureFailPoint: 'stopReplProducer', mode: '$2'}); print('$n stopReplProducer $2', r.ok)" &
  done
  wait $!; sleep 0.3
}
# Her üyenin kaydedilmiş geri alma sayısı (günlükten; geri alma dosyaları ayrıca).
rollbacks() {
  local n
  for n in "${members[@]}"; do
    docker logs $project-$n-1 2>&1 | grep '"msg":"Rollback summary"' | grep -oE '"rollbackCommandCounts":\{[^}]*\}' | sed "s/^/$n: /"
    echo "$n: geri alma özeti $(docker logs $project-$n-1 2>&1 | grep -c '"msg":"Rollback summary"'), dosya $(docker exec $project-$n-1 sh -c 'find /data/db/rollback -type f 2>/dev/null | wc -l')"
  done
}
say() { echo "=== $(date +%T) $*"; }
{
  chaos_up || exit 1
  chaos_load 00:04:00

  (
    sleep 25; p=$(primary); say "çoğaltma durdu, birincil $p"; replication $p alwaysOn; sleep 3
    say "pause $p"; docker pause $project-$p-1; replication $p off
    sleep 25; say "yeni birincil: $(primary); unpause $p"; docker unpause $project-$p-1
    sleep 20; p=$(primary); say "çoğaltma durdu, birincil $p"; replication $p alwaysOn; sleep 3
    say "kill $p"; docker kill -s KILL $project-$p-1; replication $p off
    sleep 15; say "yeni birincil: $(primary); start $p"; docker start $project-$p-1
    sleep 20; p=$(primary); say "stepDown $p"
    at $p 'db.adminCommand({replSetStepDown: 20, secondaryCatchUpPeriodSecs: 5})' | head -3
    sleep 20; p=$(primary); say "çoğaltma durdu, birincil $p"; replication $p alwaysOn; sleep 3
    say "ağdan koparıldı: $p"; docker network disconnect ${project}_default $project-$p-1; replication $p off
    sleep 25; say "yeni birincil: $(primary); ağa bağlandı: $p"; docker network connect --alias $p ${project}_default $project-$p-1
    sleep 20; p=$(primary); say "kill $p ve seyir2"; docker kill -s KILL $project-$p-1 $project-seyir2-1
    sleep 10; docker start $project-$p-1 $project-seyir2-1
    sleep 20; say "commit'ler bozuluyor, birincil $(primary)"; chaos_break_commits
  ) &
  faults=$!
  wait $faults
  for job in $(jobs -p); do wait "$job"; done
  say "yük bitti"
  sleep 30
  echo "--- replica set"
  m 'rs.status().members.forEach(x => print(x.name, x.stateStr, x.health))'
  echo "--- geri almalar"
  rb=$(rollbacks); echo "$rb"
  chaos_gates
  gates=$?
  # Boru yok: pipefail altında grep -q'nun erken çıkışı rollbacks'i SIGPIPE ile düşürüp kapıyı yanlış kapatırdı.
  if [[ "$rb" =~ özeti\ [1-9] ]]; then echo "chaos4-result=$gates"; else echo "KAPI: hiç geri alma olmadı"; echo "chaos4-result=1"; fi
} > "$out" 2>&1
echo done >> "$out"
grep -q "^chaos4-result=0" "$out"
