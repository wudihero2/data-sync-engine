#!/usr/bin/env bash
# Stop and remove doris-sync-engine dev containers (preserves volumes).
#
# Usage:
#   ./dev/scripts/down.sh
set -euo pipefail

# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_common.sh"
load_env

echo "[dse] Stopping containers for compose project '${PROJECT_NAME}' (volumes preserved)..."
dse_compose --profile multi-be down
echo "[dse] Stopped."
