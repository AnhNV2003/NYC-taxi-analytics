#!/usr/bin/env bash
set -euo pipefail

# Connection settings (MinIO, Spark) come from .env via common.sh.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

"$PYTHON_BIN" "$PROJECT_ROOT/src/prepare_benchmark_datasets.py" \
  --source-bucket "${MINIO_BUCKET:-taxi-data}" \
  --source-prefix "${SOURCE_PREFIX:-}" \
  --source-format "${SOURCE_FORMAT:-parquet}" \
  --target-bucket "${MINIO_BUCKET:-taxi-data}" \
  --target-prefix "${TARGET_PREFIX:-bench}" \
  --zone-lookup-path "${ZONE_LOOKUP_PATH:-$PROJECT_ROOT/dataset/reference/taxi_zone_lookup.csv}" \
  --window-start "${WINDOW_START:-2025-01-01 00:00:00}" \
  --window-end "${WINDOW_END:-2026-01-01 00:00:00}" \
  --merge-schema
