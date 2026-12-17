#!/usr/bin/env bash
# Start the doris-sync-engine local dev stack (compose project: dse).
#
# Usage:
#   ./dev/scripts/up.sh                         # default profile (~7 GiB)
#   ./dev/scripts/up.sh --profile multi-be      # add Doris be2 and be3 (+4 GiB)
#   ./dev/scripts/up.sh postgres s3 s3-init     # start only selected services
#   ./dev/scripts/up.sh --no-wait ...           # do not wait for readiness
set -euo pipefail

# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_common.sh"
load_env

PROFILES=()
SERVICES=()
WAIT=true
TIMEOUT=180

while [[ $# -gt 0 ]]; do
    case "$1" in
        --profile)
            [[ $# -ge 2 ]] || { echo "ERROR: --profile requires a value" >&2; exit 2; }
            PROFILES+=(--profile "$2")
            shift 2
            ;;
        --profile=*)
            PROFILES+=(--profile "${1#*=}")
            shift
            ;;
        --no-wait)
            WAIT=false
            shift
            ;;
        --timeout)
            [[ $# -ge 2 ]] || { echo "ERROR: --timeout requires a value" >&2; exit 2; }
            TIMEOUT="$2"
            shift 2
            ;;
        -h|--help)
            sed -n '2,9p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            SERVICES+=("$1")
            shift
            ;;
    esac
done

echo "[dse] Starting stack (project=${PROJECT_NAME}${PROFILES[*]:+, ${PROFILES[*]}}${SERVICES[*]:+, services=${SERVICES[*]}})..."
dse_compose ${PROFILES[@]+"${PROFILES[@]}"} up -d ${SERVICES[@]+"${SERVICES[@]}"}

if [[ "${WAIT}" == "true" ]]; then
    WAIT_ARGS=(--timeout "${TIMEOUT}")
    if [[ ${#PROFILES[@]} -gt 0 ]]; then
        WAIT_ARGS+=("${PROFILES[@]}")
    fi
    if [[ ${#SERVICES[@]} -gt 0 ]]; then
        WAIT_ARGS+=("${SERVICES[@]}")
    fi
    "${SCRIPTS_DIR}/wait-for.sh" "${WAIT_ARGS[@]}"
fi
