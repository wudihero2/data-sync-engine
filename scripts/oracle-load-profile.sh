#!/usr/bin/env bash
# Oracle load profile: one bounded V$SQL (+ V$SQL_PLAN) read for the statements parsed by
# the given schemas, written as JSON keyed by a stable statement identity
# (docs/testing.md, "Oracle load profile and baseline diff").
#
# Usage:
#   scripts/oracle-load-profile.sh --schemas DSE_IT_X_RD,DSE_IT_X_DBA [--chunk NAME] [--out FILE]
#
# The query runs through `docker exec <container> sqlplus / as sysdba` (OS authentication
# inside the container, the same path as the V$SQL literal check in
# crates/dse-source-oracle/it/with-oracle-users.sh), so no password is read or stored.
# Cost: one statement against V$SQL, at most DSE_ORACLE_PROFILE_MAX_ROWS child cursors
# (default 3000), filtered by PARSING_SCHEMA_NAME. Without --out the JSON goes to stdout.
#
# Environment:
#   DSE_IT_ORACLE_CONTAINER      container (default: oracle)
#   DSE_IT_ORACLE_PDB            pluggable database (default: FREEPDB1)
#   DSE_ORACLE_PROFILE_MAX_ROWS  row bound of the V$SQL read (default: 3000)
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
CONTAINER="${DSE_IT_ORACLE_CONTAINER:-oracle}"
PDB="${DSE_IT_ORACLE_PDB:-FREEPDB1}"
MAX_ROWS="${DSE_ORACLE_PROFILE_MAX_ROWS:-3000}"
schemas=
chunk=
out=
while [[ $# -gt 0 ]]; do
    case "$1" in
        --schemas) schemas="${2:-}"; shift 2 ;;
        --chunk) chunk="${2:-}"; shift 2 ;;
        --out) out="${2:-}"; shift 2 ;;
        -h|--help) sed -n '2,17p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
        *) echo "unknown argument: $1" >&2; exit 2 ;;
    esac
done
[[ -n "${schemas}" ]] || { echo "--schemas is required" >&2; exit 2; }
[[ "${PDB}" =~ ^[A-Za-z0-9_]+$ ]] || { echo "bad PDB name" >&2; exit 2; }
[[ "${MAX_ROWS}" =~ ^[0-9]+$ && "${MAX_ROWS}" -ge 1 && "${MAX_ROWS}" -le 20000 ]] || {
    echo "DSE_ORACLE_PROFILE_MAX_ROWS must be 1..20000" >&2; exit 2; }
in_list=
IFS=',' read -r -a names <<<"${schemas}"
for n in "${names[@]}"; do
    # Schema names come from with-oracle-users.sh; anything else is refused, so the
    # IN list below can never carry more than an identifier.
    [[ "${n}" =~ ^[A-Z][A-Z0-9_]{0,127}$ ]] || { echo "bad schema name: ${n}" >&2; exit 2; }
    in_list+="${in_list:+,}'${n}'"
done
[[ ${#names[@]} -le 16 ]] || { echo "at most 16 schemas" >&2; exit 2; }

started=$(date +%s)
# One statement; the plan text is a scalar subquery per child cursor. Command types:
# 2 INSERT, 3 SELECT, 6 UPDATE, 7 DELETE, 47 PL/SQL block, 189 MERGE (no DDL).
csv="$(docker exec -i "${CONTAINER}" sqlplus -s -L / as sysdba <<SQL
SET MARKUP CSV ON QUOTE ON
SET PAGESIZE 0 FEEDBACK OFF HEADING ON LINESIZE 32767 TRIMSPOOL ON TAB OFF VERIFY OFF LONG 4000
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
SET PAGESIZE 50000
SELECT s.sql_id, s.child_number, TO_CHAR(s.force_matching_signature) AS fms,
       s.plan_hash_value AS phv, s.parsing_schema_name AS schema_name,
       NVL(s.module, '-') AS module, NVL(s.action, '-') AS action,
       s.executions, s.parse_calls, s.loads, s.invalidations, s.buffer_gets, s.disk_reads,
       s.cpu_time, s.elapsed_time, s.rows_processed, s.command_type,
       (SELECT LISTAGG(p.operation || NVL2(p.options, ' ' || p.options, '')
                       || NVL2(p.object_name, ' ' || p.object_owner || '.' || p.object_name, ''), ';'
                       ON OVERFLOW TRUNCATE) WITHIN GROUP (ORDER BY p.id)
          FROM v\$sql_plan p
         WHERE p.sql_id = s.sql_id AND p.child_number = s.child_number
           AND p.address = s.address) AS plan_ops,
       REPLACE(REPLACE(DBMS_LOB.SUBSTR(s.sql_fulltext, 3000, 1), CHR(10), ' '), CHR(13), ' ') AS sql_text
  FROM v\$sql s
 WHERE s.parsing_schema_name IN (${in_list})
   AND s.command_type IN (2, 3, 6, 7, 47, 189)
 ORDER BY s.sql_id, s.child_number
 FETCH FIRST ${MAX_ROWS} ROWS ONLY;
EXIT
SQL
)" || { echo "[oracle-profile] ERROR: V\$SQL query failed: ${csv:0:2000}" >&2; exit 1; }

args=(--chunk "${chunk}" --schemas "${schemas}" --max-rows "${MAX_ROWS}"
      --query-seconds "$(( $(date +%s) - started ))")
if [[ -n "${out}" ]]; then
    mkdir -p "$(dirname "${out}")"
    python3 "${SCRIPT_DIR}/oracle_load_profile.py" "${args[@]}" <<<"${csv}" >"${out}.tmp"
    mv "${out}.tmp" "${out}"
    echo "[oracle-profile] wrote ${out} ($(( $(date +%s) - started )) s)" >&2
else
    python3 "${SCRIPT_DIR}/oracle_load_profile.py" "${args[@]}" <<<"${csv}"
fi
