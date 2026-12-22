#!/usr/bin/env bash
# Build once before opening any live fixtures. The caller owns the image and staging directory.
set -euo pipefail
cd "$(dirname "$0")/.."
: "${K8S_MATRIX_DIR:?}" "${K8S_MATRIX_IMAGE:?}"
source scripts/guard.sh
dse_guard "$PWD"
trap dse_guard_release EXIT
build() {
    docker run --rm --memory 2g -e CARGO_BUILD_JOBS=2 -v "$PWD":/src \
        -v dse-it-target:/tmp/dse-it-target -v dse-cargo-registry:/usr/local/cargo/registry \
        -e CARGO_TARGET_DIR=/tmp/dse-it-target -v "$K8S_MATRIX_DIR":/stage -w /src \
        dse-oracle-it:dev sh -ec "$1"
}
build 'for bin in dse-server dse-worker dse; do cargo build --locked --bin "$bin"; done
    cd /tmp/dse-it-target/debug && cp dse dse-server dse-worker /stage/'
build 'cargo test -j 1 --locked -p dse-worker --test k8s_e2e_it --no-run --message-format=json-render-diagnostics > /tmp/bins
    bin=$(sed -n "s/.*\"executable\":\"\([^\"]*\/k8s_e2e_it-[^\"]*\)\".*/\1/p" /tmp/bins | tail -1)
    cp "$bin" /stage/runner'
docker build -q -f deploy/docker/Dockerfile.local -t "$K8S_MATRIX_IMAGE" "$K8S_MATRIX_DIR"
