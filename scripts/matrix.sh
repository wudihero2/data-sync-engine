#!/usr/bin/env bash
# Local storage matrix by default. --k8s runs only the live Colima cells.
# Pass --k8s STATE META to repeat one combination.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_BUILD_JOBS=2
idle() {
    if pgrep -x cargo >/dev/null || pgrep -f run-oracle-it >/dev/null || pgrep -f '[s]cale_it' >/dev/null; then
        echo "Another integration test is running" >&2
        exit 1
    fi
}
idle
if [[ ${1:-} == --k8s ]]; then
    if [[ $# != 1 && $# != 3 ]]; then echo 'Usage: scripts/matrix.sh --k8s [STATE META]' >&2; exit 2; fi
    [[ "$(kubectl config current-context)" == colima ]] || exit 1
    export K8S_TABLES="${K8S_TABLES:-2}" K8S_LOAD_SECS="${K8S_LOAD_SECS:-75}"
    owned=no
    proxies=()
    cleanup_k8s() {
        for pid in ${proxies[@]+"${proxies[@]}"}; do
            [[ $pid =~ ^[0-9]+$ ]] && colima ssh -- sh -c "test \$(cat /proc/$pid/comm) = socat && kill $pid" || true
        done
        if [[ $owned == yes ]]; then
            docker image rm "$K8S_MATRIX_IMAGE" >/dev/null || true
            rm -rf "$K8S_MATRIX_DIR"
        fi
    }
    trap cleanup_k8s EXIT
    if [[ -z ${K8S_MATRIX_DIR:-} ]]; then
        mkdir -p target
        K8S_MATRIX_DIR="$(mktemp -d "$PWD/target/k9.XXXXXXXX")"
        export K8S_MATRIX_DIR K8S_MATRIX_IMAGE="dse-k9:run-$$"
        owned=yes
        scripts/k8s-matrix-build.sh
    fi
    # PG and S3 publish on VM loopback. Forward only on the Colima pod bridge.
    colima ssh -- ip -4 addr show cni0 | grep -q 'inet 10.42.0.1/24'
    for ports in 25432:15432 29000:19000; do
        pid=$(colima ssh -- sh -c "nohup socat TCP4-LISTEN:${ports%:*},bind=10.42.0.1,range=10.42.0.0/24,fork,reuseaddr TCP4:127.0.0.1:${ports#*:} </dev/null >/dev/null 2>&1 & echo \$!")
        proxies+=("$pid")
        [[ $pid =~ ^[0-9]+$ ]] && colima ssh -- kill -0 "$pid" || exit 1
    done
    if [[ $# == 3 ]]; then scripts/k8s-e2e.sh "$2" "$3"; exit; fi
    for meta in pg doris s3; do
        for state in pg doris s3; do
            idle
            colima status >/dev/null
            echo "Running k8s/$meta/$state"
            scripts/k8s-e2e.sh "$state" "$meta"
        done
    done
    exit 0
fi
set -a
source dev/.env
set +a
export DSE_K8S_RPC_SECRET="$(python3 -c 'import secrets; print(secrets.token_hex(24))')"
export DSE_IT_REQUIRED=1 DSE_IT_MATRIX=1
export DSE_DORIS_MYSQL_HOST=127.0.0.1 DSE_DORIS_MYSQL_PORT="${DSE_DORIS_MYSQL_PORT:-9030}"
export DSE_DORIS_USER="${DSE_DORIS_USER:-root}" DSE_DORIS_PASSWORD="${DSE_DORIS_PASSWORD-}"
if [[ -n "$DSE_DORIS_PASSWORD" ]]; then
    export DSE_DORIS_PASSWORD_SECRET_REF=env:DSE_DORIS_PASSWORD
fi
export DSE_PG_URL
DSE_PG_URL="$(python3 -c 'import os,urllib.parse as u; e=os.environ; print("postgresql://"+u.quote(e["POSTGRES_USER"],safe="")+":"+u.quote(e["POSTGRES_PASSWORD"],safe="")+"@127.0.0.1:"+e.get("POSTGRES_PORT","15432")+"/"+u.quote(e["POSTGRES_DB"],safe=""))')"
# Finish both builds before the first test opens a live store.
args=(--features it -p dse-worker --test storage_matrix)
# it.sh already ran the server matrix in the host suite.
if [[ ${1:-} != --worker-only ]]; then args+=(-p dse-server --test store_select_it); fi
if [[ ${DSE_IT_ARTIFACTS:-0} == 1 ]]; then
    matrix_cargo() { python3 scripts/it-artifacts.py test host "$@"; }
else
    matrix_cargo() { cargo test "$@"; }
fi
matrix_cargo "${args[@]}" --no-run
idle
matrix_cargo "${args[@]}" --no-fail-fast -- --skip pg_coordination_with_each_meta_store --test-threads=1 --nocapture
echo "Local Kubernetes rows use a fake Lease API. Run scripts/matrix.sh --k8s separately for real Leases."
