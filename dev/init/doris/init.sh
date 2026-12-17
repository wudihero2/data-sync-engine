#!/usr/bin/env bash
# Initializes Apache Doris databases (log, raw, raw_v, dse_meta, dse_test) and user (dse).
# Runs inside dse-doris-init (apache/doris:fe-4.1.5) or standalone against any Doris FE.
set -euo pipefail

FE_HOST="${DORIS_FE_HOST:-127.0.0.1}"
FE_PORT="${DORIS_FE_MYSQL_PORT:-9030}"
ADMIN_USER="${DORIS_ADMIN_USER:-root}"
ADMIN_PASS="${DORIS_ADMIN_PASSWORD:-}"
DORIS_USER="${DORIS_USER:-dse}"
DORIS_PASSWORD="${DORIS_PASSWORD:-dse_doris_pass}"
DB_PREFIX="${DORIS_DB_PREFIX:-}"
SQL_TEMPLATE="${DORIS_INIT_SQL:-/opt/dse-init/init.sql}"

mysql_cmd=(mysql -h "${FE_HOST}" -P "${FE_PORT}" -u "${ADMIN_USER}" --connect-timeout=5)
if [[ -n "${ADMIN_PASS}" ]]; then
    mysql_cmd+=(-p"${ADMIN_PASS}")
fi

echo "[dse-doris-init] Waiting for Doris FE MySQL protocol at ${FE_HOST}:${FE_PORT}..."
for i in $(seq 1 60); do
    if "${mysql_cmd[@]}" -e "SELECT 1;" >/dev/null 2>&1; then
        break
    fi
    if [[ "$i" -eq 60 ]]; then
        echo "[dse-doris-init] ERROR: Timed out waiting for Doris FE at ${FE_HOST}:${FE_PORT}" >&2
        exit 1
    fi
    sleep 2
done

echo "[dse-doris-init] Waiting for at least one alive BE..."
for i in $(seq 1 60); do
    if "${mysql_cmd[@]}" -e "SHOW BACKENDS\G" 2>/dev/null | grep -q "Alive: true"; then
        break
    fi
    if [[ "$i" -eq 60 ]]; then
        echo "[dse-doris-init] WARNING: Proceeding without alive BE confirmation" >&2
        break
    fi
    sleep 2
done

echo "[dse-doris-init] Applying ${SQL_TEMPLATE} (prefix='${DB_PREFIX}', user='${DORIS_USER}')..."
sed \
    -e "s|__DB_PREFIX__|${DB_PREFIX}|g" \
    -e "s|__DORIS_USER__|${DORIS_USER}|g" \
    -e "s|__DORIS_PASSWORD__|${DORIS_PASSWORD}|g" \
    "${SQL_TEMPLATE}" | "${mysql_cmd[@]}"

echo "[dse-doris-init] Done. Databases:"
"${mysql_cmd[@]}" -e "SHOW DATABASES;"
