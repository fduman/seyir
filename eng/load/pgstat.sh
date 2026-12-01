#!/usr/bin/env bash
# Yük testi ortamındaki PostgreSQL'in sorgu istatistikleri (pg_stat_statements).
# Kullanım: eng/load/pgstat.sh reset   # sayaçları sıfırla (yükten hemen önce)
#           eng/load/pgstat.sh [n]     # toplam süreye göre ilk n sorgu (varsayılan 20)
set -euo pipefail
psql=(docker compose -f "$(cd "$(dirname "$0")" && pwd)/compose.yaml" exec -T postgres psql -U postgres -d seyir -X -q)
"${psql[@]}" -c "CREATE EXTENSION IF NOT EXISTS pg_stat_statements;" > /dev/null
if [ "${1:-}" = reset ]; then
  "${psql[@]}" -c "SELECT pg_stat_statements_reset();" > /dev/null
  exit 0
fi
"${psql[@]}" -P pager=off -c "
SELECT calls, round(total_exec_time::numeric, 0) AS total_ms, round(mean_exec_time::numeric, 3) AS mean_ms,
       rows, left(regexp_replace(query, '\s+', ' ', 'g'), 140) AS query
FROM pg_stat_statements WHERE dbid = (SELECT oid FROM pg_database WHERE datname = 'seyir')
ORDER BY total_exec_time DESC LIMIT ${1:-20};"
