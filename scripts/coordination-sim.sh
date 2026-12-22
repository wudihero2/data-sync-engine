#!/usr/bin/env bash
# Manual Tier 2. Uses only PostgreSQL, with bounded fake record/state payloads.
set -euo pipefail
cd "$(dirname "$0")/.."
if pgrep -x cargo >/dev/null || pgrep -f '(^|/)[i]t.sh( |$)|(^|/)[r]un-oracle-it.sh( |$)' >/dev/null; then
    echo 'Another build or integration run is active' >&2
    exit 1
fi
if [[ -z ${CARGO_HOME:-} && -d .cargo-home ]]; then export CARGO_HOME="$PWD/.cargo-home"; fi
export CARGO_BUILD_JOBS=2
set -a
source dev/.env
set +a
export DSE_PG_URL DSE_IT_REQUIRED=1
if [[ -z ${DSE_PG_URL:-} ]]; then
    DSE_PG_URL="$(python3 -c 'import os,urllib.parse as u; e=os.environ; print("postgresql://"+u.quote(e["POSTGRES_USER"],safe="")+":"+u.quote(e["POSTGRES_PASSWORD"],safe="")+"@127.0.0.1:"+e.get("POSTGRES_PORT","15432")+"/"+u.quote(e["POSTGRES_DB"],safe=""))')"
fi
cargo test --offline --features it -p dse-coord-pg --test coordination_scale --no-run
cargo test --offline --features it -p dse-coord-pg --test coordination_scale -- --ignored --exact pg_3000_table_coordination --nocapture
