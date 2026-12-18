#!/usr/bin/env bash
# Run the end-to-end operator-flow system test (`crates/dse-systest`) using the real compiled
# binaries (`dse-server`, two `dse-worker` processes, `dse` CLI) inside the Oracle container runner
# (`dev/it/run-oracle-it.sh`), respecting the container IT lock and 4g memory cap.
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."

if [[ -z ${CARGO_HOME:-} && -d .cargo-home ]]; then
    export CARGO_HOME="$PWD/.cargo-home"
fi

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

if [[ ${DSE_IT_USE_DEV_ORACLE:-0} == 1 ]]; then
    export DSE_IT_ORACLE_CONTAINER="${DSE_IT_ORACLE_CONTAINER:-dse-oracle}"
    export DSE_IT_ORACLE_PDB="${DSE_IT_ORACLE_PDB:-MFGA}"
    export DSE_IT_ORACLE_HOST="${DSE_IT_ORACLE_HOST:-oracle}"
    export DSE_ORACLE_IT_NETWORK="${DSE_ORACLE_IT_NETWORK:-dse_dse-net}"
else
    export DSE_IT_ORACLE_CONTAINER="${DSE_IT_ORACLE_CONTAINER:-oracle}"
    export DSE_IT_ORACLE_PDB="${DSE_IT_ORACLE_PDB:-FREEPDB1}"
    export DSE_IT_ORACLE_HOST="${DSE_IT_ORACLE_HOST:-oracle}"
    export DSE_ORACLE_IT_NETWORK="${DSE_ORACLE_IT_NETWORK:-test_doris_pipeline_pipeline}"
fi

# Health-check existing PG, S3, and Doris services without starting or modifying containers.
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

image="${DSE_ORACLE_IT_IMAGE:-ora2doris-dev}"
network="${DSE_ORACLE_IT_NETWORK:-test_doris_pipeline_pipeline}"
if ! docker image inspect "$image" >/dev/null 2>&1 || ! docker network inspect "$network" >/dev/null 2>&1 || ! docker container inspect "$DSE_IT_ORACLE_CONTAINER" >/dev/null 2>&1; then
    echo "ERROR: Local test image '$image', network '$network', or Oracle container '$DSE_IT_ORACLE_CONTAINER' is missing." >&2
    exit 1
fi

export DSE_ORACLE_IT_NETWORK="$network"
if [[ $network == test_doris_pipeline_pipeline ]]; then
    default_doris_host="doris-fe"
else
    default_doris_host="host.docker.internal"
fi
export DSE_DORIS_MYSQL_HOST="${DSE_DORIS_CONTAINER_HOST:-$default_doris_host}"
export DSE_DORIS_FE_MYSQL="${DSE_DORIS_MYSQL_HOST}:${DSE_DORIS_MYSQL_PORT}"
export DSE_DORIS_FE_HTTP="${DSE_DORIS_CONTAINER_HTTP:-${DSE_DORIS_FE_HTTP/127.0.0.1/$DSE_DORIS_MYSQL_HOST}}"
export DSE_S3_ENDPOINT="${DSE_S3_ENDPOINT/127.0.0.1/host.docker.internal}"
DSE_PG_URL="$(python3 -c 'import os; print(os.environ["DSE_PG_URL"].replace("@127.0.0.1:","@host.docker.internal:"))')"
export DSE_PG_URL

exec crates/dse-source-oracle/it/with-oracle-users.sh \
    crates/dse-pipeline/it/as-mfgb.sh \
    crates/dse-source-oracle/it/with-oracle-users.sh \
    dev/it/run-oracle-it.sh dse-systest -- --test operator_flow_it -- --test-threads=1 --nocapture "$@"
