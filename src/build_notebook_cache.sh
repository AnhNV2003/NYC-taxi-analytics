#!/usr/bin/env bash
set -euo pipefail

# Connection settings (MinIO, Spark) come from .env via common.sh.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

"$PYTHON_BIN" "$PROJECT_ROOT/src/build_notebook_cache.py" \
  --bucket "${MINIO_BUCKET:-taxi-data}" \
  --prefixes ${CACHE_PREFIXES:-2025}
