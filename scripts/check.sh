#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
# Repo-local cargo home so builds do not wait on locks held by other projects.
if [ -z "${CARGO_HOME:-}" ] && [ -d .cargo-home ]; then export CARGO_HOME="$PWD/.cargo-home"; fi
export CARGO_BUILD_JOBS="${CARGO_BUILD_JOBS:-2}"
# A developer may have sourced dev/.env before running the offline checks.
unset DSE_IT_REQUIRED DSE_IT_MATRIX DSE_IT_CHAOS DSE_IT_SCALE_OUT DSE_IT_QUICKSTART \
    DSE_IT_SCALE_RUN DSE_IT_DATAINIT_RUN DSE_IT_TC_SOAK DSE_K8S_E2E_STEP DSE_PG_URL \
    DSE_S3_ENDPOINT DSE_DORIS_MYSQL_HOST DSE_ORACLE_DSN
python3 scripts/tier-guard.py
python3 -m unittest discover -s scripts/tests -p 'test_*.py'
cargo fmt --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features --no-fail-fast
