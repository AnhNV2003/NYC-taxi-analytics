#!/usr/bin/env bash
set -euo pipefail

# Connection settings (MinIO) come from .env via common.sh.
source "$(dirname "${BASH_SOURCE[0]}")/common.sh"

"$PYTHON_BIN" "$PROJECT_ROOT/src/upload_to_minio.py" \
  --from-year "${FROM_YEAR:-2025}" \
  --from-month "${FROM_MONTH:-1}" \
  --to-year "${TO_YEAR:-2025}" \
  --to-month "${TO_MONTH:-12}" \
  --skip-existing
