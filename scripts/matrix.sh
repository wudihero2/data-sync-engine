#!/usr/bin/env bash
# Local storage matrix. No Kubernetes cluster, Oracle, or CDC load required.
set -euo pipefail
cd "$(dirname "$0")/.."
export CARGO_BUILD_JOBS=2
idle() {
    if pgrep -f run-oracle-it >/dev/null || pgrep -f '[s]cale_it' >/dev/null; then
        echo "Another integration test is running" >&2
        exit 1
    fi
}
idle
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
args=(--features it -p dse-worker --test storage_matrix -p dse-server --test store_select_it)
cargo test "${args[@]}" --no-run
idle
cargo test "${args[@]}" -- --skip pg_coordination_with_each_meta_store --test-threads=1 --nocapture
echo "Real Kubernetes cells pending. The local Kubernetes rows use a fake Lease API."
