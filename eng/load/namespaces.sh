#!/usr/bin/env bash
# Karışık namespace yük testi: üç düğümlü küme (PostgreSQL), önünde Envoy (compose.rolling.yaml + compose.namespaces.yaml).
# Beş senaryo (chaos-lib.sh) ve iki Nexus senaryosu (hemen dönen ve arkasında workflow çalışan işlem) aynı anda, her biri --Namespaces ile bütün namespace'lere dağılır: aynı task queue adları ve
# aynı workflow ID'leri her namespace'te bulunur. Görev jetonu namespace denetimi zorlanır.
#
# Kapılar (chaos_gates'e ek olarak):
#   - namespace başına run sayısı, yük raporlarının namespace payından beklenenle aynı;
#   - her namespace'te aynı workflow ID'leri var (bilgi);
#   - düğüm loglarında görev jetonu namespace uyuşmazlığı yok; yük raporlarında NamespaceLeak yok.
# Doğrulama (--Mode=verify) her namespace'i ayrı doğrular, işaretleri ve run kimliği tekrarını denetler.
#
# Kullanım: eng/load/namespaces.sh [etiket]
# Ortam: SEYIR_NAMESPACES (varsayılan default,tenant-a,tenant-b), SEYIR_NS_DURATION (varsayılan 01:00:00),
#        SEYIR_NS_RATE_X (hız çarpanı, varsayılan 4), SEYIR_NS_RETRY_PERCENT (10), SEYIR_NS_FAIL_PERCENT (2),
#        SEYIR_NS_KEEP=1: koşudan sonra küme kalır (arayüzle incelemek için; kapatma: docker compose -p seyir-ns down -v).
# Çıktı: BenchmarkDotNet.Artifacts/<etiket>.out ve <etiket>/.
# İzleme: Seyir arayüzü host'ta (ör. Seyir__Ui__Endpoint=http://localhost:27300), Aspire http://localhost:28888.
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
tag=${1:-namespaces}
namespaces=${SEYIR_NAMESPACES:-default,tenant-a,tenant-b}
duration=${SEYIR_NS_DURATION:-01:00:00}
dir=BenchmarkDotNet.Artifacts/$tag
out=BenchmarkDotNet.Artifacts/$tag.out
rm -rf "$dir"; mkdir -p "$dir"
nodes=(seyir seyir2 seyir3)
CHAOS_STORE=postgres
. eng/load/chaos-lib.sh
project=seyir-ns
c=(docker compose -p $project -f eng/load/compose.yaml -f eng/load/compose.rolling.yaml -f eng/load/compose.namespaces.yaml)
lg_args=(--Namespaces=$namespaces --RetryPercent=${SEYIR_NS_RETRY_PERCENT:-10} --FailPercent=${SEYIR_NS_FAIL_PERCENT:-2})
scenarios+=(nexus nexusasync)
verify_addr=localhost:27300
for s in "${scenarios[@]}"; do eval "addr_$s=localhost:27300"; done
# Hız çarpanı: senaryo hızları (chaos-lib.sh) SEYIR_NS_RATE_X ile çarpılır (varsayılan 4: toplam ~340 başlatma/sn).
rate_x=${SEYIR_NS_RATE_X:-4}
eval "$(declare -f scenario_args | sed '1s/scenario_args/base_scenario_args/')"
scenario_args() { base_scenario_args "$1" | awk -v x="$rate_x" '{for (i = 1; i <= NF; i++) if ($i ~ /^--Rate=/) { split($i, p, "="); $i = "--Rate=" p[2] * x } print}'; }
nscount=$(echo "$namespaces" | tr ',' '\n' | grep -c .)

{
  echo "=== $(date +%T) küme kuruluyor ($project, namespace'ler $namespaces, süre $duration)"
  # İmaj compose'un bake'i yerine doğrudan derlenir (compose build bu ortamda takılabiliyor), sonra --build'siz kaldırılır.
  "${c[@]}" --profile '*' down -v --remove-orphans
  docker build -q -f eng/load/Dockerfile -t seyir-server:load . || exit 1
  "${c[@]}" up -d --wait || exit 1
  dotnet build bench/Seyir.LoadGen -c Release -v q -nologo || exit 1
  sleep 5
  echo "=== $(date +%T) yük başladı"
  chaos_load "$duration"
  for job in $(jobs -p); do wait "$job"; done
  echo "=== $(date +%T) yük bitti"
  sleep 20
  chaos_gates; result=$?

  echo "--- namespace başına run (gerçek | beklenen)"
  actual=$(q "SELECT n.name, count(*) FROM flow_run r JOIN namespaces n ON n.id = r.realm_id GROUP BY 1 ORDER BY 1")
  echo "$actual"
  ns_ok=$(python3 - "$dir" "$actual" "$runs_per" "${scenarios[@]}" <<'EOF'
import json, sys
d, actual = sys.argv[1], sys.argv[2]
per = eval(sys.argv[3])
mult = {s: per.get(s, 1) for s in sys.argv[4:]}
exp = {}
for s, m in mult.items():
    for r in json.load(open(f'{d}/{s}.json')):
        for ns, cnt in (r.get('Namespaces') or {}).items():
            exp[ns] = exp.get(ns, 0) + cnt['Attempted'] * m
got = dict(line.split('|') for line in actual.splitlines() if '|' in line)
ok = True
for ns, e in sorted(exp.items()):
    g = int(got.get(ns, 0))
    print(f'{ns}: {g} | {e}', file=sys.stderr)
    ok &= g == e
print(1 if ok else 0)
EOF
)
  echo "--- her namespace'te bulunan workflow ID'si (bilgi; en az bir namespace'te olan)"
  q "SELECT count(*) FILTER (WHERE k = $nscount), count(*) FROM (SELECT flow_id, count(DISTINCT realm_id) AS k FROM flow_current GROUP BY 1) x"
  echo "--- görev jetonu namespace uyuşmazlığı (0 olmalı)"
  mismatch=0
  for n in "${nodes[@]}"; do
    docker logs $project-$n-1 > $dir/node-$n.log 2>&1
    k=$(grep -c "with a task token of namespace" $dir/node-$n.log); echo "$n $k"; mismatch=$((mismatch + k))
  done
  echo "--- NamespaceLeak (0 olmalı)"
  leak=$(grep -h -o '"NamespaceLeak": [0-9]*' $dir/*.json | awk '{s += $2} END {print s + 0}'); echo "$leak"
  [ "$ns_ok" = 1 ] || { echo "KAPI: namespace başına run sayısı"; result=1; }
  [ "$mismatch" = 0 ] || { echo "KAPI: jeton namespace uyuşmazlığı $mismatch"; result=1; }
  [ "$leak" = 0 ] || { echo "KAPI: NamespaceLeak $leak"; result=1; }
  echo "namespaces-result=$result"
  [ "${SEYIR_NS_KEEP:-0}" = 1 ] || "${c[@]}" --profile '*' down -v --remove-orphans
} > "$out" 2>&1
echo done >> "$out"
