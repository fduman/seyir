#!/usr/bin/env bash
# Temporal'ın public API proto'larını (MIT) sabit bir etikette protos/temporal altına kopyalar.
# Proto'lar depoya alınır; build çevrimdışı tekrarlanabilir. Yükseltmek için: eng/sync-temporal-api.sh v1.x.y
# google/protobuf altındaki well-known type'lar kopyalanmaz; Grpc.Tools kendi kopyasını kullanır.
set -euo pipefail
TAG="${1:?kullanım: eng/sync-temporal-api.sh <temporalio/api etiketi, örn. v1.64.3>}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
TMP="$(mktemp -d)"
trap 'rm -rf "$TMP"' EXIT
git clone --quiet --depth 1 --branch "$TAG" https://github.com/temporalio/api "$TMP/api"
rm -rf "$ROOT/protos/temporal"
mkdir -p "$ROOT/protos/temporal/google/api"
cp -r "$TMP/api/temporal" "$TMP/api/nexusannotations" "$ROOT/protos/temporal/"
cp "$TMP/api/google/api/"*.proto "$ROOT/protos/temporal/google/api/"
cp "$TMP/api/LICENSE" "$ROOT/protos/temporal/LICENSE"
echo "$TAG" > "$ROOT/protos/TEMPORAL_API_VERSION"
echo "Temporal API $TAG kopyalandı."
