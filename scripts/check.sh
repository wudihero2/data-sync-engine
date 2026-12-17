#!/bin/sh
set -eu
cd "$(dirname "$0")/.."
# Repo-local cargo home so builds do not wait on locks held by other projects.
if [ -z "${CARGO_HOME:-}" ] && [ -d .cargo-home ]; then export CARGO_HOME="$PWD/.cargo-home"; fi
cargo fmt --check
cargo clippy --workspace --all-targets --all-features -- -D warnings
cargo test --workspace --all-features
