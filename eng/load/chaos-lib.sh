# Çökme ve kaos testlerinin ortak parçaları (eng/load/chaos2.sh, eng/load/chaos3.sh tarafından source edilir).
# Kullanmadan önce: root (depo kökü), tag, dir, c (docker compose komutu, dizi; chaos_compose kurar) ve nodes (Seyir
# servis adları, dizi). İsteğe bağlı: lg_args (yük ve doğrulama çağrılarına eklenen LoadGen argümanları, dizi; ör.
# --Namespaces=...) ve verify_addr (doğrulamanın bağlandığı adres; varsayılan localhost:7233).
# CHAOS_STORE: postgres (varsayılan) ya da mongodb. Her biri kendi docker projesinde (seyir-chaos-pg, seyir-chaos-mongo) koşar:
# chaos_up'ın "down -v"si yük ortamının (seyir-load) verisine dokunmaz. Portlar ortaktır: ikisi aynı anda koşamaz.
store=${CHAOS_STORE:-postgres}
case "$store" in
  postgres) project=seyir-chaos-pg ;;
  mongodb) project=seyir-chaos-mongo ;;
  *) echo "CHAOS_STORE postgres ya da mongodb olmalı: $store" >&2; exit 2 ;;
esac

# $1: compose eki (chaos | chaos3). c dizisini kurar; MongoDB'de üstüne <ek>.mongodb eklenir.
chaos_compose() {
  c=(docker compose -p $project -f eng/load/compose.yaml -f eng/load/compose.$1.yaml)
  [ "$store" = mongodb ] && c+=(-f eng/load/compose.$1.mongodb.yaml)
  return 0
}

q() { docker exec $project-postgres-1 psql -U postgres -d seyir -X -A -t -c "$1"; }
# MongoDB'ye mongosh; mongo_uri verilirse (replica set) birincile bağlanır.
m() { docker exec $project-mongo-1 mongosh --quiet "${mongo_uri:-seyir}" --eval "$1"; }

# Depoya göre kapı sorguları: db_gate <running|statuses|queue|due|behind|lane|runs>
db_gate() {
  if [ "$store" = mongodb ]; then
    # Kuyruk anahtarı ikili _id: cell(4) tür(2) fire_at(8) task_no(8); büyük uçlu, işaret biti çevrilmiş (MongoIds.Queue).
    local js='const now = BigInt(Date.now()) * 10000n + 621355968000000000n, late = now - 100000000n;
      const rows = () => db.cell_queue.find({}, {_id: 1}).toArray().map(d => { const h = d._id.toString("hex");
        return {cell: (parseInt(h.slice(0, 8), 16) ^ 0x80000000), kind: parseInt(h.slice(8, 12), 16), fire: BigInt("0x" + h.slice(12, 28)) - (1n << 63n)}; });
      const group = (xs, f) => { const g = {}; xs.forEach(x => { const k = f(x); g[k] = (g[k] || 0) + 1; }); Object.keys(g).sort().forEach(k => print(k + "|" + g[k])); };'
    case $1 in
      running) m 'print(db.flow_run.countDocuments({st: {$ne: 2}}))' ;;
      statuses) m 'db.flow_run.aggregate([{$group: {_id: "$st", n: {$sum: 1}}}, {$sort: {_id: 1}}]).forEach(x => print(x._id + "|" + x.n))' ;;
      queue) m "$js group(rows(), x => x.kind + '|' + (x.fire <= now ? 't' : 'f'))" ;;
      due) m "$js print(rows().filter(x => x.fire <= late).length)" ;;
      behind) m "$js rows().filter(x => x.fire <= late).slice(0, 20).forEach(x => print(x.cell + '|' + x.kind + '|' + (now - x.fire) / 10000000n + ' sn'))" ;;
      lane) m 'print(db.lane_task.countDocuments({}))' ;;
      runs) m 'print(db.flow_run.countDocuments({}))' ;;
    esac
    return
  fi
  # Yeni zamanı gelen görev (ör. biten activity'nin bayat zaman aşımı alarmı) bir sonraki okumayı bekleyebilir; geride
  # kalmak 10 sn'den eski görevdir.
  local behind="fire_at <= $now_ticks - 100000000"
  case $1 in
    running) q "SELECT count(*) FROM flow_run WHERE status <> 2" ;;
    statuses) q "SELECT status, count(*) FROM flow_run GROUP BY 1 ORDER BY 1" ;;
    queue) q "SELECT queue_kind, fire_at <= $now_ticks AS due, count(*) FROM cell_queue GROUP BY 1, 2 ORDER BY 1, 2" ;;
    due) q "SELECT count(*) FROM cell_queue WHERE $behind" ;;
    behind) q "SELECT cell_no, queue_kind, count(*), (($now_ticks) - min(fire_at)) / 10000000 AS oldest_s FROM cell_queue WHERE $behind GROUP BY 1, 2 ORDER BY 4 DESC LIMIT 20" ;;
    lane) q "SELECT count(*) FROM lane_task" ;;
    runs) q "SELECT count(*) FROM flow_run" ;;
  esac
}

# 10 sn boyunca commit'leri ve bağlantıları bozar.
#   PostgreSQL: Seyir bağlantıları her saniye sonlandırılır.
#   MongoDB: her saniye bütün oturumlar öldürülür (killAllSessions); ayrıca failCommand ile commit'lerin %30'unda ilk 5 sn
#   bağlantı commit'ten ÖNCE kapanır, sonraki 5 sn commit UYGULANIR ama yanıt write concern hatasıdır (sonucu belirsiz).
chaos_break_commits() {
  local i fail
  for i in $(seq 10); do
    if [ "$store" = mongodb ]; then
      fail='closeConnection: true'; [ $i -gt 5 ] && fail='writeConcernError: {code: 91, errmsg: "chaos"}'
      m "db.adminCommand({configureFailPoint: 'failCommand', mode: {activationProbability: 0.3}, data: {failCommands: ['commitTransaction'], $fail}});
         db.adminCommand({killAllSessions: []}); print('sessions killed, failpoint: $(echo $fail | cut -d: -f1)')"
    else
      q "SELECT count(pg_terminate_backend(pid)) FROM pg_stat_activity WHERE datname = 'seyir' AND backend_type = 'client backend' AND pid <> pg_backend_pid() AND application_name NOT LIKE 'psql%'" | sed 's/^/terminated /'
    fi
    sleep 1
  done
  if [ "$store" = mongodb ]; then
    m "const r = db.adminCommand({configureFailPoint: 'failCommand', mode: 'off'}); print('failpoint off, isabet', r.count)"
  fi
}

lg() { dotnet bench/Seyir.LoadGen/bin/Release/net11.0/Seyir.LoadGen.dll "$@"; }
now_ticks="(EXTRACT(EPOCH FROM now()) * 10000000)::bigint + 621355968000000000"
scenarios=(activity signal child history timer) # namespaces.sh nexus ve nexusasync'i ekler
# Senaryonun iterasyon başına run sayısı (child: 1 + 5, history: 4, nexusasync: çağıran + handler'ın workflow'u).
runs_per="{'child': 6, 'history': 4, 'nexusasync': 2}"

# Ortamı temiz kaldırır ve LoadGen'i derler.
chaos_up() {
  "${c[@]}" --profile '*' down -v --remove-orphans; docker network rm ${project}_default 2>/dev/null
  if [ "$store" = mongodb ]; then
    # mongo profilde: adıyla istenir (seyir-mongo ve PostgreSQL kalkmaz). seyir2/seyir3 imajı seyir'inkidir: önce derlenir.
    "${c[@]}" build seyir || return 1
    "${c[@]}" up -d --wait mongo "${nodes[@]}" aspire || return 1
  else
    "${c[@]}" up -d --build --wait || return 1
  fi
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
    nexus) echo "--Rate=10" ;;
    nexusasync) echo "--Rate=5" ;;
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
    lg --Address=$a --Scenario=$s $(scenario_args $s) "${common[@]}" ${lg_args[@]+"${lg_args[@]}"} --RunId=$tag-$s --Output=$dir/$s.json > $dir/$s.log 2>&1 &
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
  local running; running=$(db_gate running 2>&1); echo "$running"
  db_gate statuses
  echo "--- zamanı 10 sn'den uzun süre önce gelmiş kuyruk görevi (0 olmalı) ve gelecek alarmlar"
  # Varsa görev kalmayana kadar en çok 2 dk izlenir: yavaşlık mı, takılma mı ayırt edilir.
  db_gate queue
  local due; due=$(db_gate due 2>&1)
  if [ "$due" != 0 ]; then
    db_gate behind
    local waited=0 left=$due
    while [ "$left" != 0 ] && [ $waited -lt 120 ]; do sleep 5; waited=$((waited + 5)); left=$(db_gate due 2>&1); done
    echo "geride kalan görev $waited sn sonra: $left"
  fi
  echo "--- lane görevi (0 olmalı)"
  local lane; lane=$(db_gate lane 2>&1); echo "$lane"
  echo "--- run sayısı (beklenen: senaryonun denemeleri x iterasyon başına run)"
  local runs; runs=$(db_gate runs 2>&1)
  local expected; expected=$(python3 -c "
import json
per = $runs_per
print(sum(json.load(open('$dir/' + s + '.json'))[0]['Attempted'] * per.get(s, 1) for s in '${scenarios[*]}'.split()))")
  echo "runs=$runs expected=$expected"
  # Enjekte edilen kalıcı hata (--FailPercent, Errors.InjectedFailure) beklenen sonuçtur.
  local failed; failed=$(python3 -c "
import json
print(sum(r['Failed'] - r['Errors'].get('InjectedFailure', 0) + r['Incomplete'] for s in '${scenarios[*]}'.split() for r in json.load(open('$dir/' + s + '.json'))))")
  echo "--- kuyruk işleyici hataları (istisna türüne göre)"
  for n in "${nodes[@]}"; do
    docker logs $project-$n-1 2>&1 | grep -A1 "queue processing failed" | sed -E 's/^ +//' \
      | grep -oE '^[A-Za-z.]+(Exception|Error)( \(0x[0-9A-Fa-f]+\))?(: [0-9A-Z]{5})?' | sed -E 's/ \(0x[0-9A-Fa-f]+\)//' | sort | uniq -c | sed "s/^/$n /"
    docker logs $project-$n-1 2>&1 | grep -c "parked" | sed "s/^/$n parked-log-lines /"
  done

  echo "--- geçmiş doğrulaması"
  local verify_exit=0 extra
  for s in "${scenarios[@]}"; do
    n=$(python3 -c "import json; print(json.load(open('$dir/$s.json'))[0]['Attempted'])")
    extra=()
    [ "$s" = signal ] && extra=(--Signals=5)
    lg --Address=${verify_addr:-localhost:7233} --Mode=verify --RetryFor=00:03:00 --Scenario=$s --RunId=$tag-$s --VerifyCount="$n" \
      ${extra[@]+"${extra[@]}"} ${lg_args[@]+"${lg_args[@]}"} > $dir/verify-$s.log 2>&1 || verify_exit=1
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
