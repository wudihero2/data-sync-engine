#!/usr/bin/env bash
# Runs inside gvenzl/oracle-free:23-slim during first database initialization
# (/container-entrypoint-initdb.d) after PDBs MFGA, MFGB, and MES are created
# via ORACLE_DATABASE=MFGA,MFGB,MES.
set -euo pipefail

OWNER_PW="${ORACLE_OWNER_PASSWORD:-dse_owner}"
READER_PW="${ORACLE_READER_PASSWORD:-dse_reader}"
READER_DBA_PW="${ORACLE_READER_DBA_PASSWORD:-dse_reader_dba}"
SQL_SCRIPT="/opt/dse-init/source_schema.sql"

init_pdb() {
    local pdb="$1"
    local owner="$2"
    echo "[dse-oracle-init] Initializing PDB=${pdb} (owner=${owner}, readers=DSE_READER,DSE_READER_DBA)..."
    sqlplus -s / as sysdba <<EOF
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${pdb};
@${SQL_SCRIPT} ${owner} ${OWNER_PW} DSE_READER ${READER_PW} DSE_READER_DBA ${READER_DBA_PW}
EXIT;
EOF
    echo "[dse-oracle-init] Done PDB=${pdb}."
}

# MFGA and MFGB belong to source group "mfg" (active-active pair sharing schema name MFG)
init_pdb "MFGA" "MFG"
init_pdb "MFGB" "MFG"
# MES belongs to source group "mes" (independent source with schema name MES)
init_pdb "MES"  "MES"

echo "[dse-oracle-init] All three source PDBs initialized successfully."
