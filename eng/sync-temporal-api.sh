#!/usr/bin/env bash
# Temporal'ın public API proto'larını (MIT) sabit bir sürümde protos/temporal altına çeker.
# Hedef sürüm açık karar; Temporal server'ın go.mod'undaki go.temporal.io/api sürümüyle eşleştirin.
set -euo pipefail
TAG="${1:?kullanım: eng/sync-temporal-api.sh <temporalio/api etiketi, örn. v1.x.y>}"
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
rm -rf "$ROOT/protos/temporal"
git clone --depth 1 --branch "$TAG" https://github.com/temporalio/api "$ROOT/protos/temporal"
rm -rf "$ROOT/protos/temporal/.git"
echo "$TAG" > "$ROOT/protos/TEMPORAL_API_VERSION"
