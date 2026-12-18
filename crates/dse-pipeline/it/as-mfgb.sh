#!/usr/bin/env bash
# Keep the Oracle users created by an outer with-oracle-users.sh as the MFGB source
# (DSE_ORACLE_MFGB_*), so an inner with-oracle-users.sh can create the MFGA users.
#
# Usage (from the repo root):
#   crates/dse-source-oracle/it/with-oracle-users.sh \
#     crates/dse-pipeline/it/as-mfgb.sh \
#     crates/dse-source-oracle/it/with-oracle-users.sh \
#     dev/it/run-oracle-it.sh dse-pipeline -- --test e2e_it -- --test-threads=1 --nocapture
#
# Doris (test_doris_pipeline network): DSE_DORIS_MYSQL_HOST=doris-fe DSE_DORIS_MYSQL_PORT=9030
# DSE_DORIS_USER=root DSE_DORIS_PASSWORD= (and optionally DSE_DORIS_BE_HOST).
set -euo pipefail
export DSE_ORACLE_MFGB_USER="${DSE_ORACLE_USER}"
export DSE_ORACLE_MFGB_PASSWORD="${DSE_ORACLE_PASSWORD}"
export DSE_ORACLE_MFGB_OWNER="${DSE_ORACLE_OWNER}"
export DSE_ORACLE_MFGB_OWNER_PASSWORD="${DSE_ORACLE_OWNER_PASSWORD}"
exec "$@"
