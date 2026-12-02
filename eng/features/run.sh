#!/bin/bash
# temporalio/features davranış testlerini çalışan bir Seyir sunucusuna karşı koşturur (dış sunucu modu).
#
# Kullanım: eng/features/run.sh <py|cs|go> [feature...]
#   Feature verilmezse o dilin varsayılan listesi koşulur (eng/features/<dil>.txt).
# Ortam:
#   FEATURES_DIR  temporalio/features checkout'u (varsayılan: ~/repos/temporal-features)
#   SEYIR_ADDR    konteynerden Seyir'in adresi (varsayılan: host.docker.internal:7233)
# Önkoşul: Docker ve 7233'te çalışan Seyir, ör.
#   dotnet run --project src/Seyir.Server -- --Seyir:Bind=any --Seyir:Sqlite:ConnectionString='Data Source=/tmp/seyir-features.db'
set -euo pipefail
here=$(cd "$(dirname "$0")" && pwd)
lang=${1:?dil gerekli: py, cs ya da go}; shift
features_dir=${FEATURES_DIR:-$HOME/repos/temporal-features}
addr=${SEYIR_ADDR:-host.docker.internal:7233}
if [ $# -eq 0 ]; then
  set -- $(grep -v '^#' "$here/$lang.txt" | xargs)
fi
docker build -q -t seyir-features "$here" > /dev/null
docker run --rm -v "$features_dir":/features -v seyir-features-go:/go -v seyir-features-cache:/root/.cache \
  --add-host=host.docker.internal:host-gateway seyir-features \
  go run . run --lang "$lang" --server "$addr" --namespace default "$@"
