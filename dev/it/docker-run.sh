#!/usr/bin/env bash
# `docker run` for builds and tests in the integration image with the shared cargo cache.
# Mounts the host worktree read-write at /host-src, the dse-it-target volume at
# /tmp/dse-it-target (CARGO_TARGET_DIR) and its `workspace` subdirectory at /src, then runs
# the command through dev/it/in-workspace.sh, which mirrors /host-src into /src by content.
#
# Usage: dev/it/docker-run.sh <repo-dir> [docker run options...] -- <image> <command> [args...]
set -euo pipefail
repo=$1
shift
opts=()
while [[ $# -gt 0 && $1 != -- ]]; do
    opts+=("$1")
    shift
done
[[ ${1:-} == -- && $# -ge 3 ]] || { echo 'Usage: dev/it/docker-run.sh <repo> [opts...] -- <image> <cmd...>' >&2; exit 2; }
shift
image=$1
shift
# Hash the worktree natively; in-workspace.sh then reads only changed files through 9p.
mkdir -p "$repo/target"
python3 "$(dirname "${BASH_SOURCE[0]}")/manifest.py" "$repo" "$repo/target/.in-workspace-manifest"
# A volume subpath must exist before it is mounted (first run, or after the volume was removed).
docker run --rm -v dse-it-target:/tmp/dse-it-target --entrypoint mkdir "$image" -p /tmp/dse-it-target/workspace
exec docker run --rm \
    -v "$repo:/host-src" \
    -v dse-it-target:/tmp/dse-it-target \
    --mount type=volume,src=dse-it-target,dst=/src,volume-subpath=workspace \
    -v dse-cargo-registry:/usr/local/cargo/registry \
    -e CARGO_TARGET_DIR=/tmp/dse-it-target \
    -e DSE_IT_HOST_MANIFEST=/host-src/target/.in-workspace-manifest \
    -w /src \
    ${opts[@]+"${opts[@]}"} \
    "$image" bash /host-src/dev/it/in-workspace.sh "$@"
