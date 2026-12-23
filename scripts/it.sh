#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
if [[ -z ${CARGO_HOME:-} && -d .cargo-home ]]; then export CARGO_HOME="$PWD/.cargo-home"; fi
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
export DSE_IT_BUILD_JOBS="${DSE_IT_BUILD_JOBS:-2}"
export DSE_IT_CONTAINER_MEMORY="${DSE_IT_CONTAINER_MEMORY:-2g}"
source scripts/guard.sh
dse_guard "$PWD" 'Another build or live runner is active'
chunk=
if [[ ${1:-} == --chunk ]]; then
    [[ $# == 2 && -n $2 ]] || { echo 'Usage: scripts/it.sh --chunk SUITE' >&2; exit 2; }
    chunk=$2
    shift 2
fi
started_at=$SECONDS
RESULT_SECONDS=()
RESULT_NAMES=()
RESULT_CODES=()
FAILED=0
run_step() {
    local name="$1" code=0 start=$SECONDS
    shift
    if [[ -n $chunk && $chunk != "$name" ]]; then return 0; fi
    echo "Starting $name"
    "$@" || code=$?
    RESULT_SECONDS[${#RESULT_NAMES[@]}]=$((SECONDS-start))
    echo "Finished $name exit=$code seconds=$((SECONDS-start))"
    RESULT_NAMES+=("$name")
    RESULT_CODES+=("$code")
    if [[ $code -ne 0 ]]; then FAILED=1; fi
    if ! docker info >/dev/null 2>&1; then
        echo 'Docker unavailable, stopping integration tests' >&2
        exit 1
    fi
    return 0
}
summary() {
    local status=$? i
    printf '\n%-32s %s\n' Suite Result
    for ((i=0; i<${#RESULT_NAMES[@]}; i++)); do
        printf '%-32s exit=%s seconds=%s\n' "${RESULT_NAMES[$i]}" "${RESULT_CODES[$i]}" "${RESULT_SECONDS[$i]:--}"
    done
    printf 'Total wall seconds=%s\n' "$((SECONDS-started_at))"
    if [[ $status -ne 0 || $FAILED -ne 0 ]]; then echo 'Integration run FAILED'; else echo 'Integration run PASSED'; fi
}
trap 'summary; dse_guard_release' EXIT
[[ -f dev/.env ]] || { echo 'Required dev/.env is missing' >&2; exit 1; }
set -a
source dev/.env
set +a
export DSE_IT_SHORT="${DSE_IT_SHORT:-1}"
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
# A full run uses one feature union per platform and executes discovered
# binaries directly. Per-chunk and ad-hoc runs keep their Cargo selection.
if [[ -z $chunk && $# == 0 ]]; then
    python3 scripts/it-artifacts.py prepare host
    python3 scripts/it-artifacts.py prepare linux
    export DSE_IT_ARTIFACTS=1 DSE_IT_BIN_DIR=/tmp/dse-it-target/debug
fi
it_cargo() {
    if [[ ${DSE_IT_ARTIFACTS:-0} == 1 ]]; then
        python3 scripts/it-artifacts.py test host "$@"
    else
        cargo test "$@"
    fi
}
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
    # The offline tier already covers unit tests and doctests. Isolate the
    # live packages so each can run alone on memory-constrained machines.
    for package in coord-pg state-pg state-s3 state-doris purge-doris server sink-doris; do
        targets=()
        for file in crates/dse-"$package"/tests/*.rs; do
            if grep -q 'feature = "it"' "$file"; then
                targets+=(--test "$(basename "$file" .rs)")
            fi
        done
        [[ ${#targets[@]} -gt 0 ]] || exit 1
        run_step "$package" it_cargo -p "dse-$package" --features it "${targets[@]}" --no-fail-fast -- --test-threads=1
    done
    run_step storage-matrix scripts/matrix.sh --worker-only
    run_step s3-cas scripts/s3-cas-check.sh
    run_step helm-and-alerts scripts/helm-check.sh
    if [[ -n $chunk && ${#RESULT_NAMES[@]} -gt 0 ]]; then exit "$FAILED"; fi
    image="${DSE_ORACLE_IT_IMAGE:-dse-oracle-it:dev}"
    network="${DSE_ORACLE_IT_NETWORK:-test_doris_pipeline_pipeline}"
    if ! docker image inspect "$image" >/dev/null 2>&1 || ! docker network inspect "$network" >/dev/null 2>&1 || ! docker container inspect "$DSE_IT_ORACLE_CONTAINER" >/dev/null 2>&1; then
        echo 'Skipping Oracle-dependent tests: the configured local test image, network, or Oracle container is missing; nothing will be pulled or started.' >&2
        RESULT_NAMES+=(oracle-source oracle-dq oracle-reconcile oracle-bench worker-all systest chaos scale-out)
        RESULT_CODES+=(unavailable unavailable unavailable unavailable unavailable unavailable unavailable unavailable)
        RESULT_NAMES+=(pipeline)
        RESULT_CODES+=(unavailable)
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
        if [[ $DSE_IT_SHORT == 1 ]]; then
            export DSE_IT_BENCH_ROWS="${DSE_IT_BENCH_ROWS:-5000}" DSE_IT_BENCH_TABLES="${DSE_IT_BENCH_TABLES:-3}"
        fi
        for package in source-oracle dq reconcile bench; do
            # Tier 0 runs this source guard on the host. Its directory scan can
            # block in qemu's 9p filesystem when repeated inside the container.
            skip=()
            if [[ $package == reconcile ]]; then
                skip=(--skip no_physical_metadata_name_in_sources)
            fi
            # oracle-source, oracle-dq and oracle-reconcile end with the V$SQL
            # literal-variation check (docs/oracle-sql-audit.md, "Enforcement").
            # The SQL_ID bound is per chunk, with headroom over the measured count.
            vsql=()
            case $package in
                source-oracle) vsql_max=180 ;;
                dq) vsql_max=40 ;;
                reconcile) vsql_max=60 ;;
                *) vsql_max= ;;
            esac
            if [[ -n $vsql_max ]]; then
                vsql=(env DSE_IT_VSQL_CHECK="${DSE_IT_VSQL_CHECK:-1}" DSE_IT_VSQL_MAX_SQL_IDS="${DSE_IT_VSQL_MAX_SQL_IDS:-$vsql_max}")
            fi
            run_step "oracle-${package%-oracle}" ${vsql[@]+"${vsql[@]}"} "$oracle_users" dev/it/run-oracle-it.sh "dse-$package" -- --test '*' --no-fail-fast -- --test-threads=1 ${skip[@]+"${skip[@]}"}
        done
        # Time-mode reconcile repair through a running stream (~30 s; outside the V$SQL bound
        # of the reconcile crate, the stream's statements are audited in pipeline-time).
        run_step oracle-reconcile "$oracle_users" dev/it/run-oracle-it.sh dse-pipeline -- -j1 --test time_capture_it -- --exact time_reconcile_repairs_missed_settled_rows --test-threads=1 --nocapture
        run_step worker-all "$oracle_users" dev/it/run-oracle-it.sh dse-worker -- -j1 \
            --test dq_e2e_it --test pipeline_cdc_it --test purge_e2e_it --test scheduler --test worker_pg_it --no-fail-fast -- --test-threads=1
        two_sources=("$oracle_users" crates/dse-pipeline/it/as-mfgb.sh "$oracle_users" dev/it/run-oracle-it.sh)
        run_step pipeline "${two_sources[@]}" dse-pipeline -- -j1 --test distributed --test e2e_it --no-fail-fast -- --test-threads=1 --nocapture
        # CDC time capture (no sequence): U-only, B+U with key changes, a late commit. ~90 s.
        run_step pipeline-time "$oracle_users" dev/it/run-oracle-it.sh dse-pipeline -- -j1 --test time_capture_it -- --skip time_reconcile_repairs_missed_settled_rows --test-threads=1 --nocapture
        export DSE_IT_CHAOS_SEEDS="${DSE_IT_CHAOS_SEEDS:-42}"
        run_step chaos env DSE_IT_CHAOS=1 "${two_sources[@]}" dse-systest -- -j1 --test chaos_it -- --test-threads=1 --nocapture
        run_step scale-out env DSE_IT_SCALE_OUT=1 "${two_sources[@]}" dse-systest -- -j1 --test scale_out_it -- --test-threads=1 --nocapture
        run_step systest "${two_sources[@]}" dse-systest -- -j1 --test operator_flow_it -- --test-threads=1
    fi
fi
if [[ -n $chunk && ${#RESULT_NAMES[@]} == 0 ]]; then echo "Unknown suite: $chunk" >&2; exit 2; fi
exit "$FAILED"
