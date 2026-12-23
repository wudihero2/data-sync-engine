#!/usr/bin/env bash
# Run Oracle Rust integration tests (`cargo test --features it`) inside a throwaway
# Linux container (`dse-oracle-it:dev`, built from dev/it/Dockerfile by dev/it/build-image.sh)
# that provides Oracle Instant Client 23 (ODPI-C).
#
# Usage:
#   DSE_ORACLE_DSN=oracle:1521/FREEPDB1 \
#   DSE_ORACLE_USER=DSE_IT_READER \
#   DSE_ORACLE_PASSWORD=... \
#   DSE_ORACLE_DBA_USER=DSE_IT_READER_DBA \
#   DSE_ORACLE_DBA_PASSWORD=... \
#   ./dev/it/run-oracle-it.sh [crate ...] [-- <extra cargo test args>]
#
# Environment variables:
#   DSE_ORACLE_DSN             (required) Oracle connect string reachable from the Docker network
#   DSE_ORACLE_USER            (required) ALL_-only Oracle reader username
#   DSE_ORACLE_PASSWORD        (required) ALL_-only Oracle reader password
#   DSE_ORACLE_DBA_USER        (required) DBA-view Oracle reader username
#   DSE_ORACLE_DBA_PASSWORD    (required) DBA-view Oracle reader password
#   DSE_ORACLE_OWNER           (optional) Schema owner for DML setup (default: DSE_IT_MFG)
#   DSE_ORACLE_OWNER_PASSWORD  (optional) Schema owner password
#   DSE_ORACLE_IT_IMAGE        (optional) Local Docker image name (default: dse-oracle-it:dev)
#   DSE_ORACLE_IT_NETWORK      (optional) Docker network (auto-detects test_doris_pipeline_pipeline or dse_dse-net)
#   IC                         (optional) Instant Client dir /opt/oracle/ic<IC> in the image (default 23;
#                              dse-oracle-it:dev only ships 23)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/../.." && pwd)"
IMAGE="${DSE_ORACLE_IT_IMAGE:-dse-oracle-it:dev}"
IC_VER="${IC:-23}"

usage() {
    sed -n '2,25p' "$0" | sed 's/^# \{0,1\}//'
}

CRATES=()
EXTRA_ARGS=()
PARSING_EXTRA=false

while [[ $# -gt 0 ]]; do
    if [[ "${PARSING_EXTRA}" == "true" ]]; then
        EXTRA_ARGS+=("$1")
        shift
        continue
    fi
    case "$1" in
        -h|--help)
            usage
            exit 0
            ;;
        --)
            PARSING_EXTRA=true
            shift
            ;;
        *)
            CRATES+=("$1")
            shift
            ;;
    esac
done

if [[ ${#CRATES[@]} -eq 0 ]]; then
    CRATES=(dse-source-oracle)
fi

# Verify local image exists; never pull or build implicitly.
if ! docker image inspect "${IMAGE}" >/dev/null 2>&1; then
    echo "ERROR: Local Docker image '${IMAGE}' not found." >&2
    echo "This script does not pull or build images. Build it with dev/it/build-image.sh (tags dse-oracle-it:dev) or set DSE_ORACLE_IT_IMAGE to another local image." >&2
    exit 1
fi

# Choose Docker network so the container can reach Oracle.
NETWORK="${DSE_ORACLE_IT_NETWORK:-}"
if [[ -z "${NETWORK}" ]]; then
    if docker network inspect test_doris_pipeline_pipeline >/dev/null 2>&1; then
        NETWORK="test_doris_pipeline_pipeline"
    elif docker network inspect dse_dse-net >/dev/null 2>&1; then
        NETWORK="dse_dse-net"
    else
        echo "ERROR: Neither 'test_doris_pipeline_pipeline' nor 'dse_dse-net' Docker network exists. Set DSE_ORACLE_IT_NETWORK." >&2
        exit 1
    fi
fi

# Build cargo test package flags.
PKG_FLAGS=()
for c in "${CRATES[@]}"; do
    PKG_FLAGS+=(-p "${c}")
done

CARGO_CMD=(cargo test ${PKG_FLAGS[@]+"${PKG_FLAGS[@]}"} --features it)
if [[ ${#EXTRA_ARGS[@]} -gt 0 ]]; then
    CARGO_CMD+=("${EXTRA_ARGS[@]}")
else
    CARGO_CMD+=(-- --test-threads=1)
fi

ARTIFACT_FILE=
if [[ -n ${DSE_IT_COMMAND_FILE:-} ]]; then
    CARGO_CMD=(bash "$DSE_IT_COMMAND_FILE")
elif [[ ${DSE_IT_ARTIFACTS:-0} == 1 ]]; then
    mkdir -p "$REPO_DIR/target"
    ARTIFACT_FILE="$(mktemp "$REPO_DIR/target/tier1-run.XXXXXXXX.sh")"
    python3 "$REPO_DIR/scripts/it-artifacts.py" shell linux "${PKG_FLAGS[@]}" "${EXTRA_ARGS[@]}" >"$ARTIFACT_FILE"
    CARGO_CMD=(bash "/src/target/$(basename "$ARTIFACT_FILE")")
fi

# Pass integration-test env vars by prefix without writing or printing any secret values.
# Forwarded: DSE_ORACLE_* (except script-only DSE_ORACLE_IT_*), DSE_DORIS_*, DSE_S3_*,
# DSE_IT_*, and DSE_PG_URL. Always enforces DSE_IT_REQUIRED=1.
ENV_ARGS=(
    -e "CARGO_TARGET_DIR=/tmp/dse-it-target"
    -e "LD_LIBRARY_PATH=/opt/oracle/ic${IC_VER}"
    -e "RUST_BACKTRACE=1"
    -e "DSE_IT_REQUIRED=1"
)
FORWARDED_NAMES=()

while IFS= read -r var; do
    case "${var}" in
        DSE_ORACLE_IT_IMAGE|DSE_ORACLE_IT_NETWORK|DSE_IT_REQUIRED)
            continue
            ;;
        DSE_ORACLE_*|DSE_DORIS_*|DSE_S3_*|DSE_IT_*|DSE_PG_URL)
            if [[ -n "${!var+x}" ]]; then
                ENV_ARGS+=(-e "${var}")
                FORWARDED_NAMES+=("${var}")
            fi
            ;;
    esac
done < <(compgen -e | sort)

echo "[oracle-it] Image=${IMAGE} IC=${IC_VER} Network=${NETWORK} Crates=${CRATES[*]}"
# Named volumes are created by `docker run` when missing (e.g. dse-it-target after it was removed
# to free disk); the first run then rebuilds the workspace from scratch.
echo "[oracle-it] Volumes: dse-it-target -> /tmp/dse-it-target (worktree mirrored into its workspace/ at /src), dse-cargo-registry -> /usr/local/cargo/registry"
echo "[oracle-it] Forwarded env vars: DSE_IT_REQUIRED ${FORWARDED_NAMES[*]:-(none)}"

# Machine-wide guard (all worktrees share the live backends): refuse when another runner is
# active. A parent (scripts/it.sh, matrix.sh) that already holds the lock lets us through.
source "${REPO_DIR}/scripts/guard.sh"
dse_guard "${REPO_DIR}" 'Another build or live runner is active'
# Only one container IT run at a time across all workers (memory in the VM is shared).
LOCK_DIR="${TMPDIR:-/tmp}/dse-oracle-it.lock"
until mkdir "${LOCK_DIR}" 2>/dev/null; do
    if [ -f "${LOCK_DIR}/pid" ] && ! kill -0 "$(cat "${LOCK_DIR}/pid" 2>/dev/null)" 2>/dev/null; then
        rm -rf "${LOCK_DIR}"; continue
    fi
    echo "[run-oracle-it] waiting for another container IT run to finish..." >&2
    sleep 10
done
echo $$ > "${LOCK_DIR}/pid"
trap 'dse_guard_release; rm -rf "${LOCK_DIR}"; if [[ -n $ARTIFACT_FILE ]]; then rm -f "$ARTIFACT_FILE"; fi' EXIT INT TERM
# Cap memory and build parallelism so IT builds cannot OOM-kill other containers in the 16 GiB VM.
# No ports are published (nothing listens beyond the Docker network); the container is --rm.
# dev/it/docker-run.sh mirrors the worktree by content into the volume's stable /src, so the
# shared cache never serves another worktree's stale crates (docs/testing.md).
"${SCRIPT_DIR}/docker-run.sh" "${REPO_DIR}" -i \
    --memory "${DSE_IT_CONTAINER_MEMORY:-4g}" \
    -e CARGO_BUILD_JOBS="${DSE_IT_BUILD_JOBS:-3}" \
    --network "${NETWORK}" \
    ${ENV_ARGS[@]+"${ENV_ARGS[@]}"} \
    -- "${IMAGE}" \
    "${CARGO_CMD[@]}"
