#!/usr/bin/env bash
# Shared helper functions for dev/scripts/*.sh

SCRIPTS_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
DEV_DIR="$(cd "${SCRIPTS_DIR}/.." && pwd)"
COMPOSE_FILE="${DEV_DIR}/docker-compose.yml"
ENV_FILE="${DEV_DIR}/.env"
ENV_EXAMPLE="${DEV_DIR}/.env.example"
PROJECT_NAME="dse"

ensure_env() {
    if [[ ! -f "${ENV_FILE}" ]]; then
        if [[ ! -f "${ENV_EXAMPLE}" ]]; then
            echo "ERROR: Neither ${ENV_FILE} nor ${ENV_EXAMPLE} exists." >&2
            exit 1
        fi
        cp "${ENV_EXAMPLE}" "${ENV_FILE}"
        echo "[dse] Created ${ENV_FILE} from ${ENV_EXAMPLE}"
    fi
}

load_env() {
    ensure_env
    set -a
    # shellcheck disable=SC1090
    source "${ENV_FILE}"
    set +a
}

dse_compose() {
    ensure_env
    if docker compose version >/dev/null 2>&1; then
        docker compose -p "${PROJECT_NAME}" --env-file "${ENV_FILE}" -f "${COMPOSE_FILE}" "$@"
    elif command -v docker-compose >/dev/null 2>&1; then
        docker-compose -p "${PROJECT_NAME}" --env-file "${ENV_FILE}" -f "${COMPOSE_FILE}" "$@"
    else
        echo "ERROR: Neither 'docker compose' nor 'docker-compose' was found in PATH." >&2
        exit 1
    fi
}

tcp_open() {
    local host="$1"
    local port="$2"
    nc -z -w 2 "${host}" "${port}" >/dev/null 2>&1
}
