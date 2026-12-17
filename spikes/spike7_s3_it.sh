#!/usr/bin/env bash
# Spike 7: Run dse-state-s3 integration tests against local dev SeaweedFS S3.
set -euo pipefail

REPO_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
ENV_FILE="${REPO_DIR}/dev/.env"

if [[ ! -f "${ENV_FILE}" ]]; then
    echo "ERROR: ${ENV_FILE} not found. Run dev/scripts/up.sh s3 s3-init first." >&2
    exit 1
fi

set -a
# shellcheck disable=SC1090
source "${ENV_FILE}"
set +a

echo "[spike7] Running cargo test -p dse-state-s3 --features it against ${DSE_S3_ENDPOINT} (bucket=${DSE_S3_BUCKET})"
cd "${REPO_DIR}"
cargo test -p dse-state-s3 --features it -- --nocapture
