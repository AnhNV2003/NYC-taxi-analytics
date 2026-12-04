#!/usr/bin/env bash
set -euo pipefail

# Connection settings (MinIO) come from .env via common.sh.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

"$PYTHON_BIN" "$PROJECT_ROOT/src/upload_to_minio.py" \
  --from-year "${FROM_YEAR:-2016}" \
  --from-month "${FROM_MONTH:-1}" \
  --to-year "${TO_YEAR:-$(date +%Y)}" \
  --to-month "${TO_MONTH:-12}" \
  --skip-existing
