#!/usr/bin/env bash
# Local k8s end-to-end test of coordination.mode=k8s on colima's k3s (see
# docs/bench/k8s-local-e2e-2026-12-19.md).
#
#   scripts/k8s-e2e.sh [doris|s3]          (default doris)
#
# Steps: build dse-server:local / dse-worker:local (skip with SKIP_BUILD=1), create a random
# dse-it-k8s-<tag> namespace with secrets from dev/.env, seed Oracle tables + the Doris meta
# ConfigStore (crates/dse-worker/tests/k8s_e2e_it.rs, run in the dse-oracle-it:dev runner),
# helm install 1 server + 2 workers, let the one-shot cdc_stream schedules fire, run a write
# load, delete the leader pod and then a worker pod, and require raw_v == Oracle row for row.
#
# s3: the chart rejects coordination.mode=k8s with stateStore.mode=s3 (workers would each get a
# private in-process ConfigStore); the script shows that rejection and exits.
#
# dse-server has no k8s coordination yet (it runs a private local store in this chart mode), so
# config is seeded straight into the workers' Doris ConfigStore instead of through the CLI.
#
# Cleanup on any exit: helm uninstall, namespace, Doris dse_it_k8s_<tag>_* databases; the Oracle
# DSE_IT_* users are dropped by with-oracle-users.sh. No PG schema or S3 prefix is created.
#
# Reachability from pods (colima): Oracle and Doris publish on the VM (node IP 192.168.5.1);
# Doris BE redirects are mapped with DSE_DORIS_BE_HOST. Override with K8S_HOST_IP.
set -euo pipefail

REPO="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
cd "$REPO"
STATE="${1:-doris}"

if [[ -z ${DSE_ORACLE_OWNER:-} ]]; then
    exec crates/dse-source-oracle/it/with-oracle-users.sh "$0" "$@"
fi

set -a
# shellcheck disable=SC1091
source dev/.env
set +a
export CARGO_HOME="${CARGO_HOME:-$REPO/.cargo-home}"
HOST_IP="${K8S_HOST_IP:-192.168.5.1}"
PDB="${DSE_IT_ORACLE_PDB:-FREEPDB1}"
DORIS_USER="${DSE_DORIS_USER:-root}"
DORIS_PW="${DSE_DORIS_PASSWORD-}"
TABLES="${K8S_TABLES:-4}"
LOAD_SECS="${K8S_LOAD_SECS:-150}"
TAG="$(LC_ALL=C tr -dc 'a-z0-9' </dev/urandom | head -c 6 || true)"
NS="dse-it-k8s-${TAG}"
REL="dse"
# The pods use a throwaway Doris user limited to this run's databases. By default it has no
# password, which exercises the chart's env-allow-empty:DSE_DORIS_PASSWORD reference
# (K8S_DORIS_PASSWORDLESS=0 gives it a random password instead).
POD_DORIS_USER="dse_it_k8s_${TAG}"
if [[ ${K8S_DORIS_PASSWORDLESS:-1} == 1 ]]; then
    POD_DORIS_PW=""
else
    POD_DORIS_PW="P$(LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 23 || true)"
fi
CHART="deploy/helm/dse"
log() { echo "[k8s-e2e $(date -u +%H:%M:%S)] $*" >&2; }

if [[ $STATE == s3 ]]; then
    log "stateStore.mode=s3 with coordination.mode=k8s (expected: rejected by the chart)"
    if helm template x "$CHART" --set coordination.mode=k8s --set stateStore.mode=s3 \
        --set secrets.s3.enabled=true --set secrets.s3.endpoint=http://s3:9000 >/dev/null 2>"/tmp/k8s-e2e-s3.$$"; then
        log "FAIL: chart accepted k8s + s3"
        exit 1
    fi
    grep -o 'stateStore.mode=s3.*' "/tmp/k8s-e2e-s3.$$" >&2 || cat "/tmp/k8s-e2e-s3.$$" >&2
    rm -f "/tmp/k8s-e2e-s3.$$"
    exit 0
fi
[[ $STATE == doris ]] || { echo "usage: $0 [doris|s3]" >&2; exit 2; }

PIDS=()
diag() {
    kubectl -n "$NS" get pods -o wide >&2
    for p in $(kubectl -n "$NS" get pods -o name); do
        log "describe $p (events)"
        kubectl -n "$NS" describe "$p" | sed -n '/^Events:/,$p' | tail -15 >&2
        log "logs $p (tail)"
        kubectl -n "$NS" logs "$p" --tail="${DIAG_LINES:-60}" 2>&1 | cut -c1-400 >&2
        kubectl -n "$NS" logs "$p" --previous --tail=20 >&2 2>/dev/null
    done
}
cleanup() {
    local rc=$?
    set +e
    if (( rc != 0 )) && kubectl get namespace "$NS" >/dev/null 2>&1; then
        log "failed (rc $rc): pod diagnostics"
        diag
    fi
    for p in ${PIDS[@]+"${PIDS[@]}"}; do kill "$p" 2>/dev/null; done
    if [[ ${KEEP_NS:-0} != 1 ]]; then
        log "cleanup: helm uninstall + namespace $NS"
        helm uninstall "$REL" -n "$NS" --wait --timeout 120s >/dev/null 2>&1
        kubectl delete namespace "$NS" --wait=true --timeout=120s >/dev/null 2>&1
    else
        log "KEEP_NS=1: leaving namespace $NS"
    fi
    log "cleanup: Doris databases dse_it_k8s_${TAG}_* and user ${POD_DORIS_USER}"
    docker exec -e MYSQL_PWD="$DORIS_PW" doris-fe mysql -h127.0.0.1 -P9030 -u"$DORIS_USER" \
        -e "DROP USER IF EXISTS '${POD_DORIS_USER}'@'%'" >/dev/null 2>&1
    for kind in log raw v meta; do
        docker exec -e MYSQL_PWD="$DORIS_PW" doris-fe mysql -h127.0.0.1 -P9030 -u"$DORIS_USER" \
            -e "DROP DATABASE IF EXISTS dse_it_k8s_${TAG}_${kind} FORCE" >/dev/null 2>&1
    done
    exit "$rc"
}
trap cleanup EXIT

if [[ ${SKIP_BUILD:-0} != 1 ]]; then
    log "building binaries in dse-oracle-it:dev and the local images"
    mkdir -p target/k8s-bin
    docker run --rm --memory 4g -e CARGO_BUILD_JOBS=3 -v "$REPO":/src -v dse-it-target:/tmp/dse-it-target \
        -v dse-cargo-registry:/usr/local/cargo/registry -e CARGO_TARGET_DIR=/tmp/dse-it-target -w /src \
        dse-oracle-it:dev sh -c 'cargo build -q --bin dse-server --bin dse-worker --bin dse &&
            cp /tmp/dse-it-target/debug/dse-server /tmp/dse-it-target/debug/dse-worker /tmp/dse-it-target/debug/dse target/k8s-bin/'
    docker build -q -f deploy/docker/Dockerfile.local -t dse-server:local target/k8s-bin >/dev/null
    docker tag dse-server:local dse-worker:local
fi

# Host-side step (seed | load | check) in the runner container on the Doris/Oracle network.
runner() {
    docker run --rm --memory 2g -e CARGO_BUILD_JOBS=3 -v "$REPO":/src -v dse-it-target:/tmp/dse-it-target \
        -v dse-cargo-registry:/usr/local/cargo/registry -e CARGO_TARGET_DIR=/tmp/dse-it-target \
        -e LD_LIBRARY_PATH=/opt/oracle/ic23 --network test_doris_pipeline_pipeline -w /src \
        -e DSE_K8S_E2E_STEP="$1" -e DSE_K8S_TAG="$TAG" -e DSE_K8S_TABLES="$TABLES" \
        -e DSE_K8S_LOAD_SECS="$LOAD_SECS" -e DSE_K8S_CHECK_SECS="${K8S_CHECK_SECS:-300}" \
        -e DSE_K8S_STATE="$STATE" -e DSE_K8S_FIRE_AT="${FIRE_AT:-}" \
        -e DSE_K8S_POD_DSN="${HOST_IP}:1521/${PDB}" \
        -e DSE_DORIS_MYSQL_HOST=doris-fe -e DSE_DORIS_MYSQL_PORT=9030 \
        -e DSE_DORIS_USER="$DORIS_USER" -e DSE_DORIS_PASSWORD="$DORIS_PW" \
        -e DSE_ORACLE_DSN -e DSE_ORACLE_USER -e DSE_ORACLE_PASSWORD \
        -e DSE_ORACLE_OWNER -e DSE_ORACLE_OWNER_PASSWORD \
        dse-oracle-it:dev cargo test -q -p dse-worker --test k8s_e2e_it -- --nocapture 2>&1 \
        | grep -A4 -E '\[k8s-e2e\]|panicked|error' >&2
    return "${PIPESTATUS[0]}"
}

# One-shot cdc_stream schedules fire a few minutes from now, after the pods are up (the worker
# scheduler only fires times after its start; misfire policy skip).
FIRE_EPOCH=$(( $(date -u +%s) + ${K8S_FIRE_DELAY_SECS:-300} ))
FIRE_AT="$(date -u -r "$FIRE_EPOCH" '+%M %H' 2>/dev/null || date -u -d "@$FIRE_EPOCH" '+%M %H')"
FIRE_EPOCH=$(( FIRE_EPOCH - FIRE_EPOCH % 60 ))
log "tag $TAG, namespace $NS, $TABLES tables, cdc_stream fires at $FIRE_AT UTC"
runner seed

doris_root() {
    docker exec -e MYSQL_PWD="$DORIS_PW" doris-fe mysql -h127.0.0.1 -P9030 -u"$DORIS_USER" -e "$1"
}
grants="GRANT NODE_PRIV ON *.*.* TO '${POD_DORIS_USER}'@'%';"  # SHOW BACKENDS (BE discovery)
for kind in log raw v meta; do
    grants+=" GRANT SELECT_PRIV,LOAD_PRIV,ALTER_PRIV,CREATE_PRIV,DROP_PRIV ON internal.dse_it_k8s_${TAG}_${kind}.* TO '${POD_DORIS_USER}'@'%';"
done
if [[ -n $POD_DORIS_PW ]]; then
    doris_root "CREATE USER '${POD_DORIS_USER}'@'%' IDENTIFIED BY '${POD_DORIS_PW}'; ${grants}"
else
    doris_root "CREATE USER '${POD_DORIS_USER}'@'%'; ${grants}"
fi

kubectl create namespace "$NS" >/dev/null
rand() { LC_ALL=C tr -dc 'A-Za-z0-9' </dev/urandom | head -c 32 || true; }
kubectl -n "$NS" create secret generic dse-rpc-secret --from-literal=token="$(rand)" >/dev/null
kubectl -n "$NS" create secret generic dse-session-secret --from-literal=session_secret="$(rand)" >/dev/null
kubectl -n "$NS" create secret generic dse-oracle-secret \
    --from-literal=DSE_ORACLE_PASSWORD="$DSE_ORACLE_PASSWORD" >/dev/null
# envFrom secret: the chart has no extraEnv, so the pipeline's Doris settings ride along here.
kubectl -n "$NS" create secret generic dse-doris-secret \
    --from-literal=DSE_DORIS_PASSWORD="$POD_DORIS_PW" \
    --from-literal=DSE_DORIS_MYSQL_HOST="$HOST_IP" \
    --from-literal=DSE_DORIS_MYSQL_PORT=9030 \
    --from-literal=DSE_DORIS_USER="$POD_DORIS_USER" \
    --from-literal=DSE_DORIS_BE_HOST="$HOST_IP" \
    --from-literal=DSE_DORIS_LOG_DB="dse_it_k8s_${TAG}_log" \
    --from-literal=DSE_DORIS_RAW_DB="dse_it_k8s_${TAG}_raw" \
    --from-literal=DSE_DORIS_RAW_V_DB="dse_it_k8s_${TAG}_v" \
    --from-literal=DSE_DORIS_REPLICATION_NUM=1 \
    --from-literal=RUST_LOG=info >/dev/null

log "helm install ($STATE state store, 1 server, 2 workers)"
helm install "$REL" "$CHART" -n "$NS" \
    --set image.repository=dse-server --set image.tag=local --set image.pullPolicy=Never \
    --set coordination.mode=k8s \
    --set stateStore.mode=doris --set stateStore.doris.host="$HOST_IP" \
    --set stateStore.doris.port=9030 --set stateStore.doris.user="$POD_DORIS_USER" \
    --set stateStore.doris.metaDb="dse_it_k8s_${TAG}_meta" \
    --set server.replicas=1 --set worker.replicas=2 \
    --set server.resources.requests.cpu=100m --set server.resources.requests.memory=128Mi \
    --set server.resources.limits.cpu=1 --set server.resources.limits.memory=256Mi \
    --set worker.resources.requests.cpu=200m --set worker.resources.requests.memory=256Mi \
    --set worker.resources.limits.cpu=2 --set worker.resources.limits.memory=512Mi \
    --set worker.shutdownDeadlineSeconds=20 --set worker.terminationGracePeriodSeconds=40 \
    --set server.pdb.enabled=false --set worker.pdb.enabled=false >/dev/null
if ! kubectl -n "$NS" wait --for=condition=Ready pod --all --timeout=240s >/dev/null; then
    log "FAIL: pods not Ready within 240s"
    exit 1
fi
kubectl -n "$NS" get pods -o wide >&2

lease() { kubectl -n "$NS" get lease dse-leader -o jsonpath="{.spec.$1}" 2>/dev/null; }
until [[ -n "$(lease holderIdentity)" ]]; do sleep 2; done
log "leader $(lease holderIdentity), term (leaseTransitions) $(lease leaseTransitions)"

now=$(date -u +%s)
if (( FIRE_EPOCH + 20 > now )); then
    log "waiting $(( FIRE_EPOCH + 20 - now ))s for the cdc_stream schedules to fire"
    sleep $(( FIRE_EPOCH + 20 - now ))
fi
K8S_CHECK_SECS=180 runner check
log "initial CDC load converged; starting a ${LOAD_SECS}s write load"

runner load & PIDS+=($!)
LOAD_PID=$!
sleep 30

# Leader failover.
old_leader="$(lease holderIdentity)"; old_term="$(lease leaseTransitions)"
log "deleting leader pod $old_leader (term $old_term)"
t0=$(date +%s)
kubectl -n "$NS" delete pod "$old_leader" --wait=false >/dev/null
while true; do
    h="$(lease holderIdentity)"
    if [[ -n $h && $h != "$old_leader" ]]; then break; fi
    sleep 1
    (( $(date +%s) - t0 > 120 )) && { log "FAIL: no new leader within 120s"; exit 1; }
done
new_term="$(lease leaseTransitions)"
log "new leader $h after $(( $(date +%s) - t0 ))s, term $old_term -> $new_term"
(( new_term > old_term )) || { log "FAIL: term did not rise"; exit 1; }
kubectl -n "$NS" rollout status deployment/dse-worker --timeout=180s >/dev/null

sleep 20
# Takeover evidence: snapshot load, resubmission window, ConfigStore reconcile.
kubectl -n "$NS" logs "$h" 2>/dev/null \
    | grep -E 'loaded leader snapshot|holding dispatch|takeover reconcile|snapshot unavailable' \
    | tail -n 5 >&2 || true
# Worker failover (the current non-leader worker, mid-stream).
victim="$(kubectl -n "$NS" get pods -l app.kubernetes.io/component=worker -o name | sed 's|pod/||' | grep -v "^$(lease holderIdentity)$" | head -1)"
log "deleting worker pod $victim mid-stream"
kubectl -n "$NS" delete pod "$victim" --wait=false >/dev/null

wait "$LOAD_PID"
kubectl -n "$NS" rollout status deployment/dse-worker --timeout=180s >/dev/null
log "load finished; leader $(lease holderIdentity), term $(lease leaseTransitions)"
runner check
kubectl -n "$NS" get pods -o wide >&2
for p in $(kubectl -n "$NS" get pods -o name); do
    log "restarts/errors $p: $(kubectl -n "$NS" logs "$p" 2>/dev/null | grep -cE ' (ERROR|WARN) ') warn/error lines"
done
log "PASSED"
