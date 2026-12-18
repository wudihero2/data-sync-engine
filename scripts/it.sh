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
# Use only existing Oracle containers; the dev Oracle is opt-in.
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
oracle_users=crates/dse-source-oracle/it/with-oracle-users.sh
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
            dse-bench|dse-source-oracle|dse-dq|dse-reconcile|dse-worker|dse-pipeline|dse-systest|--workspace|--all)
                echo 'Use the default run to route Oracle-dependent packages safely' >&2; exit 2 ;;
        esac
    done
    run_step selected-host cargo test --features it "$@"
else
    # dse-purge-doris remains in the host workspace selection, including its IT.
    host_excludes=(--exclude dse-bench --exclude dse-source-oracle --exclude dse-dq --exclude dse-reconcile --exclude dse-worker --exclude dse-systest)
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
    image="${DSE_ORACLE_IT_IMAGE:-dse-oracle-it:dev}"
    network="${DSE_ORACLE_IT_NETWORK:-test_doris_pipeline_pipeline}"
    if ! docker image inspect "$image" >/dev/null 2>&1 || ! docker network inspect "$network" >/dev/null 2>&1 || ! docker container inspect "$DSE_IT_ORACLE_CONTAINER" >/dev/null 2>&1; then
        echo 'Skipping Oracle-dependent tests: the configured local test image, network, or Oracle container is missing; nothing will be pulled or started.' >&2
        RESULT_NAMES+=(oracle-source oracle-dq oracle-reconcile oracle-bench worker-all systest)
        RESULT_CODES+=(unavailable unavailable unavailable unavailable unavailable unavailable)
        if [[ $pipeline_present == true ]]; then
            RESULT_NAMES+=(pipeline)
            RESULT_CODES+=(unavailable)
        fi
        if [[ ${DSE_IT_REQUIRED:-0} == 1 ]]; then FAILED=1; fi
    else
        # Container-local loopback is not the host. Reach Doris directly on
        # test_doris_pipeline_pipeline (or via published host ports otherwise),
        # and reach host-published PG and S3 via host.docker.internal.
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
        export DSE_PG_URL
        DSE_PG_URL="$(python3 -c 'import os; print(os.environ["DSE_PG_URL"].replace("@127.0.0.1:","@host.docker.internal:"))')"
        run_step oracle-source "$oracle_users" dev/it/run-oracle-it.sh dse-source-oracle
        run_step oracle-dq "$oracle_users" dev/it/run-oracle-it.sh dse-dq
        run_step oracle-reconcile "$oracle_users" dev/it/run-oracle-it.sh dse-reconcile
        run_step oracle-bench "$oracle_users" dev/it/run-oracle-it.sh dse-bench
        run_step worker-all "$oracle_users" dev/it/run-oracle-it.sh dse-worker
        if [[ $pipeline_present == true ]]; then
            if [[ -x crates/dse-pipeline/it/as-mfgb.sh ]]; then
                run_step pipeline "$oracle_users" crates/dse-pipeline/it/as-mfgb.sh "$oracle_users" dev/it/run-oracle-it.sh dse-pipeline
            else
                echo 'Pipeline pending: two-source user helper is not available.'
                RESULT_NAMES+=(pipeline)
                RESULT_CODES+=(pending)
            fi
        fi
        run_step systest "$oracle_users" crates/dse-pipeline/it/as-mfgb.sh "$oracle_users" dev/it/run-oracle-it.sh dse-systest
    fi
fi
exit "$FAILED"
