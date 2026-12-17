#!/usr/bin/env bash
# Wait for doris-sync-engine dev services to become ready.
#
# Usage:
#   ./dev/scripts/wait-for.sh [--timeout SEC] [--profile multi-be] [service ...]
set -euo pipefail

# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_common.sh"
load_env

TIMEOUT=180
MULTI_BE=false
SERVICES=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --timeout)
            [[ $# -ge 2 ]] || { echo "ERROR: --timeout requires a value" >&2; exit 2; }
            TIMEOUT="$2"
            shift 2
            ;;
        --profile)
            [[ $# -ge 2 ]] || { echo "ERROR: --profile requires a value" >&2; exit 2; }
            if [[ "$2" == "multi-be" ]]; then
                MULTI_BE=true
            fi
            shift 2
            ;;
        --profile=multi-be)
            MULTI_BE=true
            shift
            ;;
        -h|--help)
            sed -n '2,5p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            SERVICES+=("$1")
            shift
            ;;
    esac
done

if [[ ${#SERVICES[@]} -eq 0 ]]; then
    SERVICES=(oracle doris-fe doris-be doris-init postgres s3 s3-init)
    if [[ "${MULTI_BE}" == "true" ]]; then
        SERVICES+=(be2 be3)
    fi
fi

is_oneshot_done() {
    local container="$1"
    local status exit_code
    status="$(docker inspect -f '{{.State.Status}}' "${container}" 2>/dev/null | tr -d '\r\n' || true)"
    exit_code="$(docker inspect -f '{{.State.ExitCode}}' "${container}" 2>/dev/null | tr -d '\r\n' || true)"
    [[ "${status:-missing}" == "exited" && "${exit_code:-1}" == "0" ]]
}

check_service_ready() {
    local svc="$1"
    case "${svc}" in
        oracle)
            local h
            h="$(docker inspect -f '{{.State.Health.Status}}' dse-oracle 2>/dev/null | tr -d '\r\n' || true)"
            [[ "${h:-missing}" == "healthy" ]] && tcp_open 127.0.0.1 "${ORACLE_PORT:-11521}"
            ;;
        doris-fe)
            curl -sf "http://127.0.0.1:${DORIS_FE_HTTP_PORT:-18030}/api/bootstrap" 2>/dev/null | grep -q 'success' \
                && tcp_open 127.0.0.1 "${DORIS_FE_MYSQL_PORT:-19030}"
            ;;
        doris-be)
            curl -sf "http://127.0.0.1:${DORIS_BE_HTTP_PORT:-18040}/api/health" 2>/dev/null | grep -q 'OK'
            ;;
        be2)
            curl -sf "http://127.0.0.1:${DORIS_BE2_HTTP_PORT:-18041}/api/health" 2>/dev/null | grep -q 'OK'
            ;;
        be3)
            curl -sf "http://127.0.0.1:${DORIS_BE3_HTTP_PORT:-18042}/api/health" 2>/dev/null | grep -q 'OK'
            ;;
        doris-init)
            is_oneshot_done dse-doris-init
            ;;
        postgres)
            docker exec dse-postgres pg_isready -U "${POSTGRES_USER:-dse}" -d "${POSTGRES_DB:-dse}" >/dev/null 2>&1 \
                && tcp_open 127.0.0.1 "${POSTGRES_PORT:-15432}"
            ;;
        s3)
            curl -sf "http://127.0.0.1:${S3_PORT:-19000}/readyz" >/dev/null 2>&1
            ;;
        s3-init)
            is_oneshot_done dse-s3-init \
                && DSE_S3_ENDPOINT="${DSE_S3_ENDPOINT:-http://127.0.0.1:${S3_PORT:-19000}}" \
                   DSE_S3_BUCKET="${DSE_S3_BUCKET:-dse-state}" \
                   DSE_S3_ACCESS_KEY="${DSE_S3_ACCESS_KEY:-dseadmin}" \
                   DSE_S3_SECRET_KEY="${DSE_S3_SECRET_KEY:-dse_s3_secret_key}" \
                   python3 "${SCRIPTS_DIR}/s3_smoke.py" >/dev/null 2>&1
            ;;
        *)
            echo "ERROR: Unknown service '${svc}'" >&2
            return 2
            ;;
    esac
}

START_TS="$(date +%s)"
echo "[dse] Waiting up to ${TIMEOUT}s for: ${SERVICES[*]}"

for svc in "${SERVICES[@]}"; do
    while true; do
        if check_service_ready "${svc}"; then
            echo "[dse] Ready: ${svc}"
            break
        fi
        NOW_TS="$(date +%s)"
        ELAPSED=$(( NOW_TS - START_TS ))
        if [[ "${ELAPSED}" -ge "${TIMEOUT}" ]]; then
            echo "[dse] ERROR: Timed out after ${TIMEOUT}s waiting for '${svc}'" >&2
            exit 1
        fi
        sleep 2
    done
done

echo "[dse] All requested services are ready."
