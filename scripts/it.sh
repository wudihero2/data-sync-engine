#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if [[ -z ${CARGO_HOME:-} && -d .cargo-home ]]; then export CARGO_HOME="$PWD/.cargo-home"; fi
RESULT_NAMES=()
RESULT_CODES=()
FAILED=0
run_step() {
    local name="$1" code=0
    shift
    "$@" || code=$?
    RESULT_NAMES+=("$name")
    RESULT_CODES+=("$code")
    if [[ $code -ne 0 ]]; then FAILED=1; fi
    return 0
}
summary() {
    local status=$? i
    printf '\n%-32s %s\n' Suite Result
    for ((i=0; i<${#RESULT_NAMES[@]}; i++)); do
        printf '%-32s exit=%s\n' "${RESULT_NAMES[$i]}" "${RESULT_CODES[$i]}"
    done
    if [[ $status -ne 0 || $FAILED -ne 0 ]]; then echo 'Integration run FAILED'; else echo 'Integration run PASSED'; fi
}
trap summary EXIT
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
run_step postgres-s3-health dev/scripts/health.sh postgres s3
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
    for arg in "$@"; do
        case "$arg" in
            dse-source-oracle|dse-dq|dse-reconcile|dse-worker|dse-pipeline|--workspace|--all)
                echo 'Use the default run to route Oracle-dependent packages safely' >&2; exit 2 ;;
        esac
    done
    run_step selected-host cargo test --features it "$@"
else
    # dse-purge-doris remains in the host workspace selection, including its IT.
    host_excludes=(--exclude dse-source-oracle --exclude dse-dq --exclude dse-reconcile --exclude dse-worker)
    pipeline_present=false
    if [[ -f crates/dse-pipeline/Cargo.toml ]]; then
        pipeline_present=true
        host_excludes+=(--exclude dse-pipeline)
    else
        echo 'Skipping dse-pipeline: its crate does not exist yet.'
        RESULT_NAMES+=(pipeline)
        RESULT_CODES+=(not-created)
    fi
    run_step host-workspace cargo test --workspace "${host_excludes[@]}" --features it
    run_step worker-unit cargo test -p dse-worker --features it --lib --bins
    for target in crates/dse-worker/tests/*.rs; do
        name="$(basename "$target" .rs)"
        [[ $name == dq_e2e_it || $name == purge_e2e_it ]] && continue
        run_step "worker-$name" cargo test -p dse-worker --features it --test "$name"
    done
    image="${DSE_ORACLE_IT_IMAGE:-ora2doris-dev}"
    network="${DSE_ORACLE_IT_NETWORK:-dse_dse-net}"
    if ! docker image inspect "$image" >/dev/null 2>&1 || ! docker network inspect "$network" >/dev/null 2>&1; then
        echo 'Skipping Oracle-dependent tests: the configured local test image or network is missing; nothing will be pulled or started.' >&2
        RESULT_NAMES+=(oracle-crates worker-dq-e2e worker-purge-e2e)
        RESULT_CODES+=(unavailable unavailable unavailable)
        if [[ $pipeline_present == true ]]; then
            RESULT_NAMES+=(pipeline)
            RESULT_CODES+=(unavailable)
        fi
        if [[ ${DSE_IT_REQUIRED:-0} == 1 ]]; then FAILED=1; fi
    else
        # Container-local loopback is not the host. Use the published host ports
        # for the existing services, without changing their networks or settings.
        export DSE_ORACLE_IT_NETWORK="$network"
        export DSE_ORACLE_DSN="${DSE_ORACLE_CONTAINER_DSN:-host.docker.internal:${DSE_ORACLE_PORT}/${DSE_ORACLE_SERVICE}}"
        export DSE_DORIS_MYSQL_HOST="${DSE_DORIS_CONTAINER_HOST:-host.docker.internal}"
        export DSE_DORIS_FE_MYSQL="${DSE_DORIS_MYSQL_HOST}:${DSE_DORIS_MYSQL_PORT}"
        export DSE_DORIS_FE_HTTP="${DSE_DORIS_CONTAINER_HTTP:-${DSE_DORIS_FE_HTTP/127.0.0.1/host.docker.internal}}"
        export DSE_PG_URL
        DSE_PG_URL="$(python3 -c 'import os; print(os.environ["DSE_PG_URL"].replace("@127.0.0.1:","@host.docker.internal:"))')"
        run_step oracle-crates dev/it/run-oracle-it.sh dse-source-oracle dse-dq dse-reconcile
        run_step worker-dq-e2e dev/it/run-oracle-it.sh dse-worker -- --test dq_e2e_it -- --test-threads=1
        run_step worker-purge-e2e dev/it/run-oracle-it.sh dse-worker -- --test purge_e2e_it -- --test-threads=1
        if [[ $pipeline_present == true ]]; then
            run_step pipeline dev/it/run-oracle-it.sh dse-pipeline
        fi
    fi
fi
exit "$FAILED"
