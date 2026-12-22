#!/usr/bin/env bash
# Run all four CDC time-capture spike experiments against the local Oracle container
# using a disposable random DSE_IT_TC_* schema in FREEPDB1 (dropped on exit).
#
# Usage:
#   ./dev/spikes/cdc-time-capture/run-all.sh [1|2|3|4|all]
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
MODE="${1:-all}"
DOCKER_CTX="${DSE_DOCKER_CONTEXT:-colima-qemu}"
ORACLE_CTR="${DSE_ORACLE_CONTAINER:-oracle}"
PDB="${DSE_ORACLE_PDB:-FREEPDB1}"

RAND="$(od -An -tx1 -N4 /dev/urandom | tr -d ' \n' | tr 'a-f' 'A-F')"
SCHEMA="DSE_IT_TC_${RAND}"
PW="TcSpike_${RAND}!"
CONN="${SCHEMA}/${PW}@//localhost:1521/${PDB}"

cleanup() {
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s / as sysdba <<SQL >/dev/null 2>&1 || true
ALTER SESSION SET CONTAINER = ${PDB};
DROP USER ${SCHEMA} CASCADE;
EXIT;
SQL
}
trap cleanup EXIT

echo "[spike] Creating disposable schema ${SCHEMA} in ${PDB}..."
docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s / as sysdba <<SQL >/dev/null
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
CREATE USER ${SCHEMA} IDENTIFIED BY "${PW}"
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP
    QUOTA UNLIMITED ON USERS;
GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE, CREATE TRIGGER, CREATE PROCEDURE TO ${SCHEMA};
EXIT;
SQL

run_exp1() {
    echo ""
    echo "[exp1] Checking DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER WITHOUT extra grants..."
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s "${CONN}" <<'SQL'
SET FEEDBACK OFF LINESIZE 200
CREATE TABLE T_GRANT_CHECK (ID NUMBER);
CREATE TABLE T_GRANT_Q (ID NUMBER, CDC_SCN NUMBER);
CREATE OR REPLACE TRIGGER TRG_GRANT_CHECK
AFTER INSERT ON T_GRANT_CHECK FOR EACH ROW
DECLARE
    v_scn NUMBER := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER;
BEGIN
    INSERT INTO T_GRANT_Q VALUES (:NEW.ID, v_scn);
END;
/
SELECT name, type, line, position, text FROM user_errors WHERE name = 'TRG_GRANT_CHECK';
DROP TRIGGER TRG_GRANT_CHECK;
DROP TABLE T_GRANT_Q;
DROP TABLE T_GRANT_CHECK;
EXIT;
SQL

    echo "[exp1] Granting EXECUTE ON SYS.DBMS_FLASHBACK (+ v\$mystat for measurement)..."
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s / as sysdba <<SQL >/dev/null
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO ${SCHEMA};
GRANT SELECT ON SYS.V_\$MYSTAT TO ${SCHEMA};
GRANT SELECT ON SYS.V_\$STATNAME TO ${SCHEMA};
EXIT;
SQL
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s "${CONN}" < "${SCRIPT_DIR}/01_trigger_bench.sql"
}

run_exp2() {
    echo ""
    echo "[exp2] Granting V\$SQL / V\$SQL_PLAN_STATISTICS_ALL read access for DBMS_XPLAN.DISPLAY_CURSOR..."
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s / as sysdba <<SQL >/dev/null
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
GRANT SELECT ON SYS.V_\$SQL TO ${SCHEMA};
GRANT SELECT ON SYS.V_\$SQL_PLAN TO ${SCHEMA};
GRANT SELECT ON SYS.V_\$SQL_PLAN_STATISTICS_ALL TO ${SCHEMA};
GRANT SELECT ON SYS.V_\$SESSION TO ${SCHEMA};
EXIT;
SQL
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s "${CONN}" < "${SCRIPT_DIR}/02_index_plans.sql"
}

run_exp3() {
    echo ""
    bash "${SCRIPT_DIR}/03_late_commit.sh" "${SCHEMA}" "${PW}"
}

run_exp4() {
    echo ""
    docker --context "${DOCKER_CTX}" exec -i "${ORACLE_CTR}" sqlplus -s "${CONN}" < "${SCRIPT_DIR}/04_rowid_stability.sql"
}

case "${MODE}" in
    1)   run_exp1 ;;
    2)   run_exp2 ;;
    3)   run_exp3 ;;
    4)   run_exp4 ;;
    all) run_exp1; run_exp2; run_exp3; run_exp4 ;;
    *)   echo "Unknown mode: ${MODE} (expected 1|2|3|4|all)" >&2; exit 2 ;;
esac

echo ""
echo "[spike] Complete. Dropping disposable schema ${SCHEMA}..."
