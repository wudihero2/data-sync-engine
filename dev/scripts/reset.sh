#!/usr/bin/env bash
# Stop the dse stack and remove ONLY Docker volumes belonging to compose project "dse".
#
# Usage:
#   ./dev/scripts/reset.sh          # prompts for confirmation
#   ./dev/scripts/reset.sh --yes    # skips confirmation prompt
set -euo pipefail

# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_common.sh"
load_env

ASSUME_YES=false

while [[ $# -gt 0 ]]; do
    case "$1" in
        --yes|-y)
            ASSUME_YES=true
            shift
            ;;
        -h|--help)
            sed -n '2,6p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            echo "ERROR: Unknown option: $1" >&2
            exit 2
            ;;
    esac
done

# Discover volumes belonging strictly to compose project "dse"
DSE_VOLUMES=()
while IFS= read -r vol; do
    [[ -n "${vol}" ]] || continue
    # Double guard: both compose project label AND dse_ prefix
    if [[ "${vol}" == "${PROJECT_NAME}_"* ]]; then
        DSE_VOLUMES+=("${vol}")
    fi
done < <(docker volume ls -q --filter "label=com.docker.compose.project=${PROJECT_NAME}")

echo "[dse] This will stop all '${PROJECT_NAME}' containers and permanently delete ONLY '${PROJECT_NAME}' volumes:"
if [[ ${#DSE_VOLUMES[@]} -eq 0 ]]; then
    echo "  (no existing '${PROJECT_NAME}' volumes found)"
else
    for vol in "${DSE_VOLUMES[@]}"; do
        echo "  - ${vol}"
    done
fi

if [[ "${ASSUME_YES}" != "true" ]]; then
    read -r -p "Continue? [y/N] " reply
    case "${reply}" in
        y|Y|yes|YES) ;;
        *)
            echo "[dse] Aborted."
            exit 1
            ;;
    esac
fi

echo "[dse] Stopping '${PROJECT_NAME}' containers..."
dse_compose --profile multi-be down --remove-orphans

if [[ ${#DSE_VOLUMES[@]} -gt 0 ]]; then
    echo "[dse] Removing '${PROJECT_NAME}' volumes..."
    docker volume rm "${DSE_VOLUMES[@]}"
fi

echo "[dse] Reset complete."
