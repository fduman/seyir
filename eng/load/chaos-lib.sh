# Çökme ve kaos testlerinin ortak parçaları (eng/load/chaos2.sh, eng/load/chaos3.sh tarafından source edilir).
# Kullanmadan önce: root (depo kökü), tag, dir, c (docker compose komutu, dizi) ve nodes (Seyir servis adları, dizi).

q() { docker exec seyir-load-postgres-1 psql -U postgres -d seyir -X -A -t -c "$1"; }
lg() { dotnet bench/Seyir.LoadGen/bin/Release/net11.0/Seyir.LoadGen.dll "$@"; }
now_ticks="(EXTRACT(EPOCH FROM now()) * 10000000)::bigint + 621355968000000000"
scenarios=(activity signal child history timer)

# Ortamı temiz kaldırır ve LoadGen'i derler.
chaos_up() {
  "${c[@]}" --profile '*' down -v --remove-orphans; docker network rm seyir-load_default 2>/dev/null
  "${c[@]}" up -d --build --wait || return 1
  dotnet build bench/Seyir.LoadGen -c Release -v q -nologo || return 1
}

# Senaryonun yük ayarları (macOS'un bash 3.2'sinde ilişkisel dizi yok).
scenario_args() {
  case $1 in
    activity) echo "--Rate=40" ;;
    signal) echo "--Rate=15 --Signals=5" ;;
    child) echo "--Rate=5 --Children=5" ;;
    history) echo "--Rate=5 --Activities=20 --ContinueAsNewEvery=5" ;;
    timer) echo "--Rate=20" ;;
  esac
}

# Beş senaryoyu arka planda başlatır. $1: süre (hh:mm:ss). Senaryonun bağlandığı adres addr_<senaryo> değişkeninden,
# yoksa localhost:7233.
chaos_load() {
  local duration=$1 s a
  local common=(--Duration=$duration --Warmup=00:00:00 --Drain=00:05:00 --RetryFor=00:03:00)
  for s in "${scenarios[@]}"; do
    a=addr_$s; a=${!a:-localhost:7233}
    # shellcheck disable=SC2046
    lg --Address=$a --Scenario=$s $(scenario_args $s) "${common[@]}" --RunId=$tag-$s --Output=$dir/$s.json > $dir/$s.log 2>&1 &
  done
}

# Yük bittikten sonra kapıları denetler; chaos-result=<0|1> basar ve aynı değerle döner.
chaos_gates() {
  local s n
  echo "--- yük raporları (Attempted Started Completed Failed Incomplete hatalar)"
  for s in "${scenarios[@]}"; do
    python3 -c "import json,sys; r=json.load(open('$dir/$s.json'))[0]; print('$s', r['Attempted'], r['Started'], r['Completed'], r['Failed'], r['Incomplete'], r['Errors'])" 2>&1
  done
  echo "--- çalışan run (0 olmalı)"
  local running; running=$(q "SELECT count(*) FROM flow_run WHERE status <> 2" 2>&1); echo "$running"
  q "SELECT status, count(*) FROM flow_run GROUP BY 1 ORDER BY 1"
  echo "--- zamanı 10 sn'den uzun süre önce gelmiş kuyruk görevi (0 olmalı) ve gelecek alarmlar"
  # Yeni zamanı gelen görev (ör. biten activity'nin bayat zaman aşımı alarmı) bir sonraki okumayı bekleyebilir; geride kalmak
  # 10 sn'den eski görevdir. Varsa görev kalmayana kadar en çok 2 dk izlenir: yavaşlık mı, takılma mı ayırt edilir.
  local behind="fire_at <= $now_ticks - 100000000"
  q "SELECT queue_kind, fire_at <= $now_ticks AS due, count(*) FROM cell_queue GROUP BY 1, 2 ORDER BY 1, 2"
  local due; due=$(q "SELECT count(*) FROM cell_queue WHERE $behind" 2>&1)
  if [ "$due" != 0 ]; then
    q "SELECT cell_no, queue_kind, count(*), (($now_ticks) - min(fire_at)) / 10000000 AS oldest_s FROM cell_queue WHERE $behind GROUP BY 1, 2 ORDER BY 4 DESC LIMIT 20"
    local waited=0 left=$due
    while [ "$left" != 0 ] && [ $waited -lt 120 ]; do sleep 5; waited=$((waited + 5)); left=$(q "SELECT count(*) FROM cell_queue WHERE $behind" 2>&1); done
    echo "geride kalan görev $waited sn sonra: $left"
  fi
  echo "--- lane görevi (0 olmalı)"
  local lane; lane=$(q "SELECT count(*) FROM lane_task" 2>&1); echo "$lane"
  echo "--- run sayısı (beklenen: activity + signal + child x (1 + 5) + history x 4 + timer)"
  local runs; runs=$(q "SELECT count(*) FROM flow_run" 2>&1)
  local expected; expected=$(python3 -c "
import json
n = {s: json.load(open('$dir/' + s + '.json'))[0]['Attempted'] for s in ['activity', 'signal', 'child', 'history', 'timer']}
print(n['activity'] + n['signal'] + n['child'] * 6 + n['history'] * 4 + n['timer'])")
  echo "runs=$runs expected=$expected"
  local failed; failed=$(python3 -c "
import json
print(sum(r['Failed'] + r['Incomplete'] for s in ['activity', 'signal', 'child', 'history', 'timer'] for r in json.load(open('$dir/' + s + '.json'))))")
  echo "--- kuyruk işleyici hataları (istisna türüne göre)"
  for n in "${nodes[@]}"; do
    docker logs seyir-load-$n-1 2>&1 | grep -A1 "queue processing failed" | sed -E 's/^ +//' \
      | grep -oE '^[A-Za-z.]+(Exception|Error)( \(0x[0-9A-Fa-f]+\))?(: [0-9A-Z]{5})?' | sed -E 's/ \(0x[0-9A-Fa-f]+\)//' | sort | uniq -c | sed "s/^/$n /"
    docker logs seyir-load-$n-1 2>&1 | grep -c "parked" | sed "s/^/$n parked-log-lines /"
  done

  echo "--- geçmiş doğrulaması"
  local verify_exit=0 extra
  for s in "${scenarios[@]}"; do
    n=$(python3 -c "import json; print(json.load(open('$dir/$s.json'))[0]['Attempted'])")
    extra=()
    [ "$s" = signal ] && extra=(--Signals=5)
    lg --Address=localhost:7233 --Mode=verify --RetryFor=00:03:00 --Scenario=$s --RunId=$tag-$s --VerifyCount="$n" ${extra[@]+"${extra[@]}"} > $dir/verify-$s.log 2>&1 || verify_exit=1
    grep -E "^verify|^SORUN" $dir/verify-$s.log | head -20
  done
  echo "verify-exit=$verify_exit"
  local result=0
  [ "$failed" = 0 ] || { echo "KAPI: başarısız ya da bitmeyen iterasyon $failed"; result=1; }
  [ "$running" = 0 ] || { echo "KAPI: açık run $running"; result=1; }
  [ "$due" = 0 ] || { echo "KAPI: geride kalan kuyruk görevi $due"; result=1; }
  [ "$lane" = 0 ] || { echo "KAPI: lane görevi $lane"; result=1; }
  [ "$runs" = "$expected" ] || { echo "KAPI: run sayısı $runs, beklenen $expected"; result=1; }
  [ "$verify_exit" = 0 ] || { echo "KAPI: geçmiş doğrulaması"; result=1; }
  echo "chaos-result=$result"
  return $result
}
