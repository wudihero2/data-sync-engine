#!/usr/bin/env bash
# Build the dse Oracle integration-test image (`dse-oracle-it:dev`) from dev/it/Dockerfile.
# Build only: this script never runs, pulls separately, or removes containers or images.
#
# Usage: dev/it/build-image.sh [extra docker build args]
# Env:   DSE_ORACLE_IT_IMAGE  tag to build (default: dse-oracle-it:dev)
set -euo pipefail
SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
IMAGE="${DSE_ORACLE_IT_IMAGE:-dse-oracle-it:dev}"
echo "[build-image] building ${IMAGE} from ${SCRIPT_DIR}/Dockerfile"
docker build -t "${IMAGE}" "$@" "${SCRIPT_DIR}"
