#!/usr/bin/env bash
# Yük testi ortamındaki PostgreSQL'in bekleme olayı dağılımı: etkin oturumların neyi beklediği (CPU = beklemiyor, çalışıyor).
# Darboğazın türünü gösterir: satır kilidi ve MultiXact (Lock:tuple, LWLock:MultiXact*), sayfa çekişmesi
# (LWLock:BufferContent), WAL (LWLock:WALWrite, IO:WALSync), istemci (Client:ClientRead).
# Kullanım: eng/load/pgwait.sh [süre_sn] [aralık_ms]   # varsayılan 60 sn, 100 ms; yük sürerken arka planda koşturun
#   eng/load/pgwait.sh 60 > eng/load/results/<koşu>-pgwait.txt &
set -euo pipefail
seconds=${1:-60}
interval_ms=${2:-100}
samples=$(( seconds * 1000 / interval_ms ))
psql=(docker compose -f "$(cd "$(dirname "$0")" && pwd)/compose.yaml" exec -T postgres psql -U postgres -d seyir -X -q -P pager=off)
# Tek oturumda örneklenir. pg_stat_activity transaction başına bir kez anlık görüntülenir: her örnekte temizlenir.
"${psql[@]}" <<SQL
CREATE TEMP TABLE waits (ev text);
DO \$\$
BEGIN
  FOR i IN 1..${samples} LOOP
    PERFORM pg_stat_clear_snapshot();
    INSERT INTO waits
      SELECT coalesce(wait_event_type || ':' || wait_event, 'CPU')
      FROM pg_stat_activity
      WHERE datname = 'seyir' AND state = 'active' AND pid <> pg_backend_pid();
    PERFORM pg_sleep(${interval_ms} / 1000.0);
  END LOOP;
END
\$\$;
SELECT ev AS bekleme, count(*) AS ornek, round(100.0 * count(*) / sum(count(*)) OVER (), 1) AS yuzde,
       round(count(*)::numeric / ${samples}, 2) AS ort_oturum
FROM waits GROUP BY ev ORDER BY count(*) DESC LIMIT 25;
SQL
