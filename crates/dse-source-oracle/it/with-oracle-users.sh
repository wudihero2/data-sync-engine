#!/usr/bin/env bash
# Create throwaway random DSE_IT_<R>_{MFG,RD,DBA} users with the dev fixture schema
# (dev/init/oracle/sql/source_schema.sql) in an already running Oracle container,
# run a command with DSE_ORACLE_* pointing at them, then drop the users.
#
# Users are created through `docker exec <container> sqlplus / as sysdba` (OS
# authentication inside the container), so no admin password is read. Generated
# passwords only live in this process's environment.
#
# Usage:
#   crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-source-oracle
#   crates/dse-source-oracle/it/with-oracle-users.sh dev/it/run-oracle-it.sh dse-bench -- --test bench_it -- --nocapture
#
# Environment:
#   DSE_IT_ORACLE_CONTAINER  container name (default: oracle, from test_doris_pipeline)
#   DSE_IT_ORACLE_PDB        pluggable database (default: FREEPDB1)
#   DSE_IT_ORACLE_HOST       host name of the container on the Docker network (default: oracle)
#   DSE_IT_KEEP_USERS=1      keep the users for debugging (prints their names)
#   DSE_IT_VSQL_CHECK=1      after the command, fail if V$SQL shows literal variation
#                            (one FORCE_MATCHING_SIGNATURE, several SQL_IDs) in
#                            statements parsed by the reader users
#   DSE_IT_VSQL_MAX_SQL_IDS  with the check, also fail above this many distinct SQL_IDs
#   DSE_IT_ORACLE_PROFILE=F  write the Oracle load profile of the command to F
#                            (scripts/oracle-load-profile.sh: a V$SQL snapshot before, a
#                            bounded read every DSE_IT_ORACLE_PROFILE_INTERVAL s (15) while
#                            the command runs and one after, as a per-cursor delta).
#                            Nested invocations (as-mfgb.sh) do not see it: only the
#                            outermost users are profiled.
#   DSE_IT_LOAD_REPORT=FILE  after the command, write one line per SQL_ID parsed by the
#                            reader users (sql_id|executions|buffer_gets|cpu_us|rows|plan
#                            access operations|text) for the Oracle load diff
#                            (docs/oracle-sql-audit.md, "Load diff")
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
REPO_DIR="$(cd "${SCRIPT_DIR}/../../.." && pwd)"
CONTAINER="${DSE_IT_ORACLE_CONTAINER:-oracle}"
PDB="${DSE_IT_ORACLE_PDB:-FREEPDB1}"
HOST="${DSE_IT_ORACLE_HOST:-oracle}"
SCHEMA_SQL="${REPO_DIR}/dev/init/oracle/sql/source_schema.sql"

if [[ $# -eq 0 ]]; then
    sed -n '2,20p' "$0" | sed 's/^# \{0,1\}//'
    exit 2
fi
[[ "${PDB}" =~ ^[A-Za-z0-9_]+$ ]] || { echo "bad PDB name" >&2; exit 2; }
docker container inspect "${CONTAINER}" >/dev/null 2>&1 || {
    echo "ERROR: container '${CONTAINER}' is not running; this script never starts containers." >&2
    exit 1
}

rand() { LC_ALL=C tr -dc "$1" </dev/urandom | head -c "$2" || true; }
SUFFIX="$(rand 'A-Z0-9' 6)"
OWNER="DSE_IT_${SUFFIX}_MFG"
READER="DSE_IT_${SUFFIX}_RD"
READER_DBA="DSE_IT_${SUFFIX}_DBA"
OWNER_PW="P$(rand 'A-Za-z0-9' 23)"
READER_PW="P$(rand 'A-Za-z0-9' 23)"
READER_DBA_PW="P$(rand 'A-Za-z0-9' 23)"

sysdba() {
    docker exec -i "${CONTAINER}" sqlplus -s -L / as sysdba
}

# Literal-variation check (docs/oracle-sql-audit.md, "Enforcement"). Product
# code reads as the RD and DBA users; the owner only runs fixture DDL and DML,
# so it is excluded, as are DDL statements. Several SQL_IDs under one
# FORCE_MATCHING_SIGNATURE means the texts differ only in literals. Oracle
# also reuses the signature for statements sharing the same inline function
# declaration, so compare the trailing SELECT bodies for that statement.
vsql_check() {
    [[ "${DSE_IT_VSQL_CHECK:-0}" == "1" ]] || return 0
    local started out total groups
    started=$(date +%s)
    out="$(sysdba <<SQL
SET PAGESIZE 0 FEEDBACK OFF HEADING OFF LINESIZE 32767 TRIMSPOOL ON TAB OFF VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
WITH s AS (
  SELECT DISTINCT CASE WHEN sql_text LIKE 'WITH FUNCTION dse_utf8_md5(%'
         THEN DBMS_SQLTUNE.SQLTEXT_TO_SIGNATURE(
                SUBSTR(sql_fulltext, INSTR(sql_fulltext, 'END;') + LENGTH('END;')), 1)
         ELSE force_matching_signature END AS fms, sql_id,
         REPLACE(REPLACE(SUBSTR(sql_text, 1, 400), CHR(10), ' '), CHR(13), ' ') AS txt
    FROM v\$sql
   WHERE parsing_schema_name IN ('${READER}', '${READER_DBA}')
     AND command_type IN (2, 3, 6, 7, 47, 189)
)
SELECT 'TOTAL|' || COUNT(DISTINCT sql_id) FROM s
UNION ALL
SELECT * FROM (
  SELECT 'VAR|' || s.fms || '|' || s.sql_id || '|' || s.txt
    FROM s JOIN (SELECT fms FROM s WHERE fms <> 0 GROUP BY fms HAVING COUNT(DISTINCT sql_id) > 1) g
      ON g.fms = s.fms
   ORDER BY s.fms, s.sql_id
);
EXIT
SQL
)" || { echo "[vsql] ERROR: V\$SQL query failed: ${out}" >&2; return 1; }
    total="$(grep '^TOTAL|' <<<"${out}" | cut -d'|' -f2 | tr -d ' ')"
    groups="$(grep -c '^VAR|' <<<"${out}" || true)"
    echo "[vsql] ${total:-?} distinct SQL_IDs parsed by ${READER}/${READER_DBA} (DML and queries), $(( $(date +%s) - started )) s" >&2
    if [[ -z "${total}" ]]; then
        echo "[vsql] ERROR: unexpected V\$SQL output: ${out}" >&2
        return 1
    fi
    if [[ "${groups}" -gt 0 ]]; then
        echo "[vsql] FAIL: statements that differ only in literals (bind them):" >&2
        grep '^VAR|' <<<"${out}" | cut -d'|' -f2- | sed 's/^/[vsql]   /' >&2
        return 1
    fi
    if [[ -n "${DSE_IT_VSQL_MAX_SQL_IDS:-}" && "${total}" -gt "${DSE_IT_VSQL_MAX_SQL_IDS}" ]]; then
        echo "[vsql] FAIL: ${total} distinct SQL_IDs exceeds the bound ${DSE_IT_VSQL_MAX_SQL_IDS}" >&2
        return 1
    fi
    echo "[vsql] OK: no literal variation" >&2
}

# Per-statement load of the reader users (docs/oracle-sql-audit.md, "Load diff").
load_report() {
    [[ -n "${DSE_IT_LOAD_REPORT:-}" ]] || return 0
    sysdba >"${DSE_IT_LOAD_REPORT}" <<SQL || { echo "[load] ERROR: report query failed" >&2; return 1; }
SET PAGESIZE 0 FEEDBACK OFF HEADING OFF LINESIZE 32767 TRIMSPOOL ON TAB OFF VERIFY OFF
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
WITH s AS (
  SELECT sql_id, SUM(executions) ex, SUM(buffer_gets) bg, SUM(cpu_time) cpu,
         SUM(rows_processed) rp,
         MAX(REPLACE(REPLACE(SUBSTR(sql_text, 1, 160), CHR(10), ' '), CHR(13), ' ')) txt
    FROM v\$sql
   WHERE parsing_schema_name IN ('${READER}', '${READER_DBA}')
     AND command_type IN (2, 3, 6, 7, 47, 189)
     AND sql_text NOT LIKE '%OPT_DYN_SAMP%'
   GROUP BY sql_id
), p AS (
  SELECT sql_id, LISTAGG(DISTINCT operation || ' ' || options, '; ')
         WITHIN GROUP (ORDER BY operation || ' ' || options) ops
    FROM v\$sql_plan
   WHERE sql_id IN (SELECT sql_id FROM s)
     AND (operation LIKE 'TABLE ACCESS%' OR operation LIKE 'INDEX%')
   GROUP BY sql_id
)
SELECT s.sql_id || '|' || s.ex || '|' || s.bg || '|' || s.cpu || '|' || s.rp || '|' || p.ops || '|' || s.txt
  FROM s LEFT JOIN p ON p.sql_id = s.sql_id
 ORDER BY s.bg DESC;
EXIT
SQL
    echo "[load] $(wc -l <"${DSE_IT_LOAD_REPORT}" | tr -d ' ') statements -> ${DSE_IT_LOAD_REPORT}" >&2
}

cleanup() {
    local rc=$?
    if [[ "${DSE_IT_KEEP_USERS:-0}" == "1" ]]; then
        echo "[oracle-users] keeping ${OWNER} ${READER} ${READER_DBA}" >&2
        return "${rc}"
    fi
    echo "[oracle-users] dropping ${OWNER} ${READER} ${READER_DBA}" >&2
    sysdba >/dev/null <<SQL || echo "[oracle-users] WARNING: drop failed; drop ${OWNER} ${READER} ${READER_DBA} manually" >&2
WHENEVER SQLERROR CONTINUE
ALTER SESSION SET CONTAINER = ${PDB};
BEGIN
  FOR s IN (SELECT sid, serial# AS ser FROM v\$session
            WHERE username IN ('${OWNER}', '${READER}', '${READER_DBA}')) LOOP
    EXECUTE IMMEDIATE 'ALTER SYSTEM KILL SESSION ''' || s.sid || ',' || s.ser || ''' IMMEDIATE';
  END LOOP;
END;
/
DROP USER ${READER} CASCADE;
DROP USER ${READER_DBA} CASCADE;
DROP USER ${OWNER} CASCADE;
EXIT
SQL
    return "${rc}"
}
trap cleanup EXIT

echo "[oracle-users] creating ${OWNER} ${READER} ${READER_DBA} in ${CONTAINER}/${PDB}" >&2
{
    echo "WHENEVER SQLERROR EXIT SQL.SQLCODE"
    echo "ALTER SESSION SET CONTAINER = ${PDB};"
    # Replace the positional DEFINEs with literal values; keep the rest of the script.
    sed -e "s/^DEFINE p_owner *= '&1'/DEFINE p_owner = '${OWNER}'/" \
        -e "s/^DEFINE p_owner_pw *= '&2'/DEFINE p_owner_pw = '${OWNER_PW}'/" \
        -e "s/^DEFINE p_reader *= '&3'/DEFINE p_reader = '${READER}'/" \
        -e "s/^DEFINE p_reader_pw *= '&4'/DEFINE p_reader_pw = '${READER_PW}'/" \
        -e "s/^DEFINE p_reader_dba *= '&5'/DEFINE p_reader_dba = '${READER_DBA}'/" \
        -e "s/^DEFINE p_reader_dba_pw *= '&6'/DEFINE p_reader_dba_pw = '${READER_DBA_PW}'/" \
        "${SCHEMA_SQL}"
    echo "EXIT"
} | sysdba >/dev/null

export DSE_ORACLE_DSN="${HOST}:1521/${PDB}"
export DSE_ORACLE_USER="${READER}" DSE_ORACLE_PASSWORD="${READER_PW}"
export DSE_ORACLE_DBA_USER="${READER_DBA}" DSE_ORACLE_DBA_PASSWORD="${READER_DBA_PW}"
export DSE_ORACLE_OWNER="${OWNER}" DSE_ORACLE_OWNER_PASSWORD="${OWNER_PW}"

profile_out="${DSE_IT_ORACLE_PROFILE:-}"
unset DSE_IT_ORACLE_PROFILE
profile() {
    DSE_IT_ORACLE_CONTAINER="${CONTAINER}" DSE_IT_ORACLE_PDB="${PDB}" \
        "${REPO_DIR}/scripts/oracle-load-profile.sh" --schemas "${READER},${READER_DBA}" \
        --exclude "${OWNER}" "$@"
}
sampler_pid=
if [[ -n "${profile_out}" ]]; then
    # Snapshot first: shared cursors carry counters from earlier runs.
    profile_dir="${profile_out}.samples"
    rm -rf "${profile_dir}"
    mkdir -p "${profile_dir}"
    profile --raw-out "${profile_dir}/before.csv" \
        || echo "[oracle-users] WARNING: Oracle load profile snapshot failed" >&2
    # One bounded V$SQL read every DSE_IT_ORACLE_PROFILE_INTERVAL seconds (default 15) while
    # the command runs: cursors of tables the tests drop can leave the shared pool early.
    (
        i=0
        while sleep "${DSE_IT_ORACLE_PROFILE_INTERVAL:-15}"; do
            i=$((i + 1))
            profile --raw-out "${profile_dir}/sample.$(printf '%05d' "${i}").csv" 2>/dev/null || true
        done
    ) &
    sampler_pid=$!
fi
set +e
"$@"
rc=$?
set -e
# Before the users are dropped: the profile is keyed by their PARSING_SCHEMA_NAME.
if [[ -n "${profile_out}" ]]; then
    kill "${sampler_pid}" 2>/dev/null || true
    wait "${sampler_pid}" 2>/dev/null || true
    profile --before "${profile_dir}/before.csv" --samples-dir "${profile_dir}" \
        --chunk "$(basename "${profile_out}" .json)" --out "${profile_out}" \
        || echo "[oracle-users] WARNING: Oracle load profile failed" >&2
    echo "[oracle-users] Oracle load profile: $(ls "${profile_dir}" | grep -c '^sample') samples" >&2
    rm -rf "${profile_dir}"
fi
if ! vsql_check && [[ ${rc} -eq 0 ]]; then
    rc=1
fi
load_report || true
exit "${rc}"
