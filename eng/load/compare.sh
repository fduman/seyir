#!/usr/bin/env bash
# Seyir ile Temporal'ı aynı ortamda, aynı yük ve aynı worker ayarlarıyla karşılaştırır; sunucunun ve PostgreSQL'in işlemci
# ve bellek kullanımını docker stats ile örnekler (2-3 sn'de bir).
#
# Kullanım: bash eng/load/compare.sh [etiket] [sunucular]     (sunucular: varsayılan "seyir temporal seyir-sqlite";
#   seyir-ra: runtime async ile derlenmiş Seyir, SEYIR_RUNTIME_ASYNC=true)
# COMPARE_CASES="timer signal" yalnızca adı verilen senaryoları koşturur (varsayılan hepsi).
# Çıktı: eng/load/results/<etiket>/ (her koşunun LoadGen raporu, docker stats örnekleri) ve <etiket>/report.md.
#
# Sunucular sırayla, her biri temiz bir ortamda koşar; o sırada diğer sunucu kapalıdır (işlemciyi paylaşmasınlar).
# İkisi aynı PostgreSQL konteynerini (ayrı veritabanları) ve aynı kaynak sınırlarını (SEYIR_CPUS/SEYIR_MEMORY,
# PG_CPUS/PG_MEMORY) kullanır. Temporal 1.32.2, dinamik ayarlar boş (Temporal'ın varsayılanları), 16 shard.
# Worker: her senaryoda 20 workflow ve 20 activity poller'ı (SDK varsayılanları ~180/sn'de worker'ı darboğaz yapar).
# Senaryolar: activity doyma taraması (her basamak 60 sn), diğerleri tek hızda 60 sn.
set -uo pipefail
root=$(cd "$(dirname "$0")/../.." && pwd)
cd "$root"
tag=${1:-compare-$(date +%Y%m%d-%H%M%S)}
servers=${2:-"seyir temporal seyir-sqlite"}
dir=eng/load/results/$tag
mkdir -p "$dir"
c=(docker compose -f eng/load/compose.yaml)
workers=(--WorkflowPollers=20 --ActivityPollers=20)
common=(--Duration=00:01:00 --Warmup=00:00:10 --Drain=00:01:00)
cases=(
  "activity|--Scenario=activity --Rates=50,100,150,200,300,400"
  "timer|--Scenario=timer --Rate=100"
  "signal|--Scenario=signal --Rate=50"
  "child|--Scenario=child --Rate=20"
  "history|--Scenario=history --Rate=10"
  "update|--Scenario=update --Rate=50"
)
sqlite_cases=("activity|--Scenario=activity --Rates=50,100,150,200,300")

dotnet build bench/Seyir.LoadGen -c Release -v q -nologo > "$dir/build.log" 2>&1 || { tail -20 "$dir/build.log"; exit 1; }
lg() { dotnet bench/Seyir.LoadGen/bin/Release/net11.0/Seyir.LoadGen.dll "$@"; }

# docker stats örnekleyicisi: <zaman>,<konteyner>,<cpu %>,<bellek>
sample() {
  while :; do
    docker stats --no-stream --format '{{.Name}},{{.CPUPerc}},{{.MemUsage}}' "$@" 2>/dev/null | sed "s/^/$(date +%s),/"
    sleep 1
  done
}

selected() { [ -z "${COMPARE_CASES:-}" ] || [[ " $COMPARE_CASES " == *" $1 "* ]]; }

for server in $servers; do
  "${c[@]}" --profile '*' down -v --remove-orphans > /dev/null 2>&1
  docker network rm seyir-load_default > /dev/null 2>&1
  case $server in
    seyir) addr=localhost:7233; container=seyir-load-seyir-1; up=(up -d --build --wait postgres seyir aspire); list=("${cases[@]}")
      export SEYIR_RUNTIME_ASYNC=false ;;
    seyir-ra) addr=localhost:7233; container=seyir-load-seyir-1; up=(up -d --build --wait postgres seyir aspire); list=("${cases[@]}")
      export SEYIR_RUNTIME_ASYNC=true ;;
    seyir-sqlite) addr=localhost:7243; container=seyir-load-seyir-sqlite-1; up=(--profile sqlite up -d --build --wait seyir-sqlite aspire); list=("${sqlite_cases[@]}")
      export SEYIR_RUNTIME_ASYNC=false ;;
    temporal) addr=localhost:7253; container=seyir-load-temporal-1
      up=(--profile temporal up -d --wait temporal aspire); list=("${cases[@]}") ;;
    *) echo "bilinmeyen sunucu $server"; exit 2 ;;
  esac
  echo "=== $(date +%T) $server"
  "${c[@]}" "${up[@]}" > "$dir/$server-up.log" 2>&1 || { tail -20 "$dir/$server-up.log"; exit 1; }
  if [ "$server" = temporal ]; then
    # Namespace kaydı tek seferlik bir konteyner: --wait'e konmaz (çıkışını hata sayar), ayrıca koşturulur.
    "${c[@]}" --profile temporal run --rm temporal-namespace >> "$dir/$server-up.log" 2>&1 || { tail -20 "$dir/$server-up.log"; exit 1; }
  fi
  sleep 5
  pg=seyir-load-postgres-1; [ "$server" = seyir-sqlite ] && pg=""
  for entry in "${list[@]}"; do
    name=${entry%%|*}; args=${entry#*|}
    selected "$name" || continue
    echo "--- $(date +%T) $server $name"
    sample $container $pg > "$dir/$server-$name.stats" &
    sampler=$!
    # shellcheck disable=SC2086
    lg --Address=$addr $args "${common[@]}" "${workers[@]}" --RunId=$tag-$server-$name --Label="$server $name" \
      --Output="$root/$dir/$server-$name.json" > "$dir/$server-$name.log" 2>&1
    echo "exit=$?" >> "$dir/$server-$name.log"
    kill $sampler 2>/dev/null; wait $sampler 2>/dev/null
  done
done
"${c[@]}" --profile '*' down -v --remove-orphans > /dev/null 2>&1
python3 eng/load/compare-report.py "$dir" > "$dir/report.md"
cat "$dir/report.md"
