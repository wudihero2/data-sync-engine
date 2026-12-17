#!/usr/bin/env bash
# Check health of doris-sync-engine dev endpoints and print a status table.
# Exits 0 if all checked endpoints are healthy, non-zero otherwise.
#
# Usage:
#   ./dev/scripts/health.sh                      # checks all default services
#   ./dev/scripts/health.sh --profile multi-be   # also checks be2 and be3
#   ./dev/scripts/health.sh postgres s3          # checks only selected services
set -euo pipefail

# shellcheck disable=SC1091
source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/_common.sh"
load_env

MULTI_BE=false
TARGETS=()

while [[ $# -gt 0 ]]; do
    case "$1" in
        --profile)
            [[ $# -ge 2 ]] || { echo "ERROR: --profile requires a value" >&2; exit 2; }
            [[ "$2" == "multi-be" ]] && MULTI_BE=true
            shift 2
            ;;
        --profile=multi-be)
            MULTI_BE=true
            shift
            ;;
        -h|--help)
            sed -n '2,8p' "$0" | sed 's/^# \{0,1\}//'
            exit 0
            ;;
        *)
            TARGETS+=("$1")
            shift
            ;;
    esac
done

if [[ ${#TARGETS[@]} -eq 0 ]]; then
    TARGETS=(oracle doris-fe doris-be postgres s3)
    if [[ "${MULTI_BE}" == "true" ]]; then
        TARGETS+=(be2 be3)
    else
        # Auto-include be2/be3 if those containers exist and are running
        if [[ "$(docker inspect -f '{{.State.Running}}' dse-doris-be2 2>/dev/null || echo false)" == "true" ]]; then
            TARGETS+=(be2)
        fi
        if [[ "$(docker inspect -f '{{.State.Running}}' dse-doris-be3 2>/dev/null || echo false)" == "true" ]]; then
            TARGETS+=(be3)
        fi
    fi
fi

FAILURES=0

print_row() {
    local svc="$1"
    local endpoint="$2"
    local status="$3"
    local detail="$4"
    printf "%-18s %-38s %-8s %s\n" "${svc}" "${endpoint}" "${status}" "${detail}"
    if [[ "${status}" != "UP" ]]; then
        FAILURES=$((FAILURES + 1))
    fi
}

check_oracle() {
    local port="${ORACLE_PORT:-11521}"
    local ep="127.0.0.1:${port} (MFGA/MFGB/MES)"
    local state
    state="$(docker inspect -f '{{.State.Health.Status}}' dse-oracle 2>/dev/null | tr -d '\r\n' || true)"
    state="${state:-not-running}"
    if [[ "${state}" == "healthy" ]] && tcp_open 127.0.0.1 "${port}"; then
        print_row "oracle" "${ep}" "UP" "container=healthy"
    elif tcp_open 127.0.0.1 "${port}"; then
        print_row "oracle" "${ep}" "WARN" "tcp=open, container=${state}"
    else
        print_row "oracle" "${ep}" "DOWN" "container=${state}"
    fi
}

check_doris_fe() {
    local http_port="${DORIS_FE_HTTP_PORT:-18030}"
    local mysql_port="${DORIS_FE_MYSQL_PORT:-19030}"
    local http_ep="http://127.0.0.1:${http_port}/api/bootstrap"
    local mysql_ep="127.0.0.1:${mysql_port}"

    if curl -sf "${http_ep}" 2>/dev/null | grep -q 'success'; then
        print_row "doris-fe-http" "${http_ep}" "UP" "bootstrap=success"
    else
        print_row "doris-fe-http" "${http_ep}" "DOWN" "unreachable"
    fi

    if tcp_open 127.0.0.1 "${mysql_port}"; then
        print_row "doris-fe-mysql" "${mysql_ep}" "UP" "tcp=open"
    else
        print_row "doris-fe-mysql" "${mysql_ep}" "DOWN" "tcp=closed"
    fi
}

check_doris_be() {
    local name="$1"
    local port="$2"
    local ep="http://127.0.0.1:${port}/api/health"
    if curl -sf "${ep}" 2>/dev/null | grep -q 'OK'; then
        print_row "${name}" "${ep}" "UP" "health=OK"
    else
        print_row "${name}" "${ep}" "DOWN" "unreachable"
    fi
}

check_postgres() {
    local port="${POSTGRES_PORT:-15432}"
    local db="${POSTGRES_DB:-dse}"
    local user="${POSTGRES_USER:-dse}"
    local ep="127.0.0.1:${port}/${db}"
    if tcp_open 127.0.0.1 "${port}" \
        && docker exec dse-postgres pg_isready -U "${user}" -d "${db}" >/dev/null 2>&1; then
        local ver
        ver="$(docker exec dse-postgres psql -U "${user}" -d "${db}" -tAc "SHOW server_version;" 2>/dev/null | head -n1 || true)"
        print_row "postgres" "${ep}" "UP" "PostgreSQL ${ver:-ready}"
    else
        print_row "postgres" "${ep}" "DOWN" "not ready"
    fi
}

check_s3() {
    local s3_port="${S3_PORT:-19000}"
    local filer_port="${S3_FILER_PORT:-19001}"
    local bucket="${DSE_S3_BUCKET:-dse-state}"
    local endpoint="${DSE_S3_ENDPOINT:-http://127.0.0.1:${s3_port}}"
    local ready_ep="${endpoint}/readyz"
    local filer_ep="http://127.0.0.1:${filer_port}"

    if curl -sf "${ready_ep}" >/dev/null 2>&1; then
        print_row "s3-api" "${endpoint}" "UP" "readyz=200 (SeaweedFS S3)"
    else
        print_row "s3-api" "${endpoint}" "DOWN" "unreachable"
    fi

    if tcp_open 127.0.0.1 "${filer_port}"; then
        print_row "s3-filer" "${filer_ep}" "UP" "tcp=open"
    else
        print_row "s3-filer" "${filer_ep}" "DOWN" "tcp=closed"
    fi

    local smoke_out
    if smoke_out="$(DSE_S3_ENDPOINT="${endpoint}" DSE_S3_BUCKET="${bucket}" \
        DSE_S3_ACCESS_KEY="${DSE_S3_ACCESS_KEY:-dseadmin}" \
        DSE_S3_SECRET_KEY="${DSE_S3_SECRET_KEY:-dse_s3_secret_key}" \
        python3 "${SCRIPTS_DIR}/s3_smoke.py" 2>&1)"; then
        print_row "s3-bucket" "s3://${bucket}" "UP" "${smoke_out}"
    else
        print_row "s3-bucket" "s3://${bucket}" "DOWN" "${smoke_out}"
    fi
}

printf "%-18s %-38s %-8s %s\n" "SERVICE" "ENDPOINT" "STATUS" "DETAIL"
printf "%-18s %-38s %-8s %s\n" "------------------" "--------------------------------------" "--------" "------------------------"

for target in "${TARGETS[@]}"; do
    case "${target}" in
        oracle)   check_oracle ;;
        doris-fe) check_doris_fe ;;
        doris-be) check_doris_be "doris-be" "${DORIS_BE_HTTP_PORT:-18040}" ;;
        be2)      check_doris_be "doris-be2" "${DORIS_BE2_HTTP_PORT:-18041}" ;;
        be3)      check_doris_be "doris-be3" "${DORIS_BE3_HTTP_PORT:-18042}" ;;
        postgres) check_postgres ;;
        s3)       check_s3 ;;
        *)
            echo "ERROR: Unknown service '${target}'" >&2
            exit 2
            ;;
    esac
done

echo ""
if [[ "${FAILURES}" -gt 0 ]]; then
    echo "[dse] Health check FAILED (${FAILURES} endpoint(s) unhealthy)."
    exit 1
fi

echo "[dse] Health check PASSED."
exit 0
