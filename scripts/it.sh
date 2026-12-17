#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
[[ -f dev/.env ]] || { echo 'Required dev/.env is missing' >&2; exit 1; }
set -a
source dev/.env
set +a
export DSE_IT_REQUIRED=1
export DSE_PG_URL
if [[ -z ${DSE_PG_URL:-} ]]; then
DSE_PG_URL="$(python3 -c 'import os,urllib.parse as u; e=os.environ; print("postgresql://"+u.quote(e["POSTGRES_USER"],safe="")+":"+u.quote(e["POSTGRES_PASSWORD"],safe="")+"@127.0.0.1:"+e.get("POSTGRES_PORT","15432")+"/"+u.quote(e["POSTGRES_DB"],safe=""))')"
fi
export DSE_S3_ENDPOINT DSE_S3_BUCKET DSE_S3_ACCESS_KEY DSE_S3_SECRET_KEY
export DSE_ORACLE_HOST=127.0.0.1
export DSE_ORACLE_PORT="${ORACLE_PORT:?}"
export DSE_ORACLE_USER="${DSE_ORACLE_USER:-DSE_READER}"
export DSE_ORACLE_PASSWORD="${ORACLE_READER_PASSWORD:?}"
export DSE_ORACLE_OWNER="${DSE_ORACLE_OWNER:-MFG}"
export DSE_ORACLE_OWNER_PASSWORD="${DSE_ORACLE_OWNER_PASSWORD:-$ORACLE_OWNER_PASSWORD}"
export DSE_ORACLE_DBA_USER="${DSE_ORACLE_DBA_USER:-DSE_READER_DBA}"
export DSE_ORACLE_DBA_PASSWORD="${DSE_ORACLE_DBA_PASSWORD:-$ORACLE_READER_DBA_PASSWORD}"
export DSE_ORACLE_SERVICE="${DSE_ORACLE_SERVICE:-MFGA}"
export DSE_ORACLE_DSN="${DSE_ORACLE_DSN:-${DSE_ORACLE_HOST}:${DSE_ORACLE_PORT}/${DSE_ORACLE_SERVICE}}"
# Health checks only inspect existing services; they do not start containers.
dev/scripts/health.sh postgres s3
if [[ -n ${DSE_DORIS_ENV_FILE:-} ]]; then
    set -a
    source "$DSE_DORIS_ENV_FILE"
    set +a
fi
export DSE_DORIS_MYSQL_HOST="${DSE_DORIS_MYSQL_HOST:-127.0.0.1}"
export DSE_DORIS_MYSQL_PORT="${DSE_DORIS_MYSQL_PORT:-9030}"
export DSE_DORIS_FE_HTTP="${DSE_DORIS_FE_HTTP:-http://127.0.0.1:8030}"
export DSE_DORIS_FE_MYSQL="${DSE_DORIS_MYSQL_HOST}:${DSE_DORIS_MYSQL_PORT}"
export DSE_DORIS_USER="${DSE_DORIS_USER:-root}"
export DSE_DORIS_PASSWORD="${DSE_DORIS_PASSWORD-}"
curl --fail --silent --show-error "${DSE_DORIS_FE_HTTP}/api/bootstrap" >/dev/null
python3 -c 'import os,socket; host,port=os.environ["DSE_DORIS_FE_MYSQL"].rsplit(":",1); socket.create_connection((host,int(port)),timeout=5).close()'
# Optional cargo selection arguments allow service-specific runs.
if [[ $# -gt 0 ]]; then
    cargo test --features it "$@"
else
    cargo test --workspace --exclude dse-source-oracle --exclude dse-dq --features it
    image="${DSE_ORACLE_IT_IMAGE:-ora2doris-dev}"
    network="${DSE_ORACLE_IT_NETWORK:-dse_dse-net}"
    if ! docker image inspect "$image" >/dev/null 2>&1 || ! docker network inspect "$network" >/dev/null 2>&1; then
        echo 'Skipping Oracle-dependent tests: the configured local test image or network is missing; nothing will be pulled or started.' >&2
        [[ ${DSE_IT_REQUIRED:-0} != 1 ]] || exit 1
    else
        dev/scripts/health.sh oracle
        # Container-local loopback is not the host. Use the published host ports
        # for the existing services, without changing their networks or settings.
        export DSE_ORACLE_IT_NETWORK="$network"
        export DSE_ORACLE_DSN="${DSE_ORACLE_CONTAINER_DSN:-host.docker.internal:${DSE_ORACLE_PORT}/${DSE_ORACLE_SERVICE}}"
        export DSE_DORIS_MYSQL_HOST="${DSE_DORIS_CONTAINER_HOST:-host.docker.internal}"
        export DSE_PG_URL
        DSE_PG_URL="$(python3 -c 'import os; print(os.environ["DSE_PG_URL"].replace("@127.0.0.1:","@host.docker.internal:"))')"
        dev/it/run-oracle-it.sh dse-source-oracle dse-dq
    fi
fi
