#!/usr/bin/env bash
# Oracle load profile: one bounded V$SQL (+ V$SQL_PLAN) read for the statements parsed by
# the given schemas, written as JSON keyed by a stable statement identity
# (docs/testing.md, "Oracle load profile and baseline diff").
#
# Usage:
#   scripts/oracle-load-profile.sh --schemas DSE_IT_X_RD,DSE_IT_X_DBA --raw-out BEFORE.csv
#   scripts/oracle-load-profile.sh --schemas DSE_IT_X_RD,DSE_IT_X_DBA [--exclude DSE_IT_X_MFG] \
#       [--before BEFORE.csv] [--samples-dir DIR] [--chunk NAME] [--out FILE]
#
# Statements that touch only public objects (DUAL, V$ and DBA_ views) share one cursor with
# earlier runs, and its PARSING_SCHEMA_NAME stays the first parser's. So the read also covers
# cursors parsed by any earlier DSE_IT_* user or with MODULE 'dse', and --before turns the
# counters into the delta since a snapshot taken right before the step (--raw-out). Cursors
# that did not execute or parse in between are dropped. The live runners hold a machine-wide
# lock, so the delta belongs to the step (fixture SQL of the --exclude owner that hits such a
# shared cursor is counted too). --samples-dir adds the sample.*.csv snapshots taken during
# the step: tests drop their tables at the end, and the invalidated cursors can leave the
# shared pool before the final read, so each cursor keeps its latest sampled counters.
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
exclude=
chunk=
out=
raw_out=
before=
samples_dir=
while [[ $# -gt 0 ]]; do
    case "$1" in
        --schemas) schemas="${2:-}"; shift 2 ;;
        --exclude) exclude="${2:-}"; shift 2 ;;
        --raw-out) raw_out="${2:-}"; shift 2 ;;
        --before) before="${2:-}"; shift 2 ;;
        --samples-dir) samples_dir="${2:-}"; shift 2 ;;
        --chunk) chunk="${2:-}"; shift 2 ;;
        --out) out="${2:-}"; shift 2 ;;
        -h|--help) sed -n '2,27p' "$0" | sed 's/^# \{0,1\}//'; exit 0 ;;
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
not_in="'-'"
if [[ -n "${exclude}" ]]; then
    IFS=',' read -r -a ex_names <<<"${exclude}"
    [[ ${#ex_names[@]} -le 16 ]] || { echo "at most 16 excluded schemas" >&2; exit 2; }
    for n in "${ex_names[@]}"; do
        [[ "${n}" =~ ^[A-Z][A-Z0-9_]{0,127}$ ]] || { echo "bad schema name: ${n}" >&2; exit 2; }
        not_in+=",'${n}'"
    done
fi

started=$(date +%s)
# One statement; the plan text is a scalar subquery per child cursor. Command types:
# 2 INSERT, 3 SELECT, 6 UPDATE, 7 DELETE, 47 PL/SQL block, 189 MERGE (no DDL). SYS-parsed
# rows are Oracle's own recursive SQL (optimizer statistics, SCN mapping) that a DSE session
# with MODULE 'dse' happened to trigger.
csv="$(docker exec -i "${CONTAINER}" sqlplus -s -L / as sysdba <<SQL
SET MARKUP CSV ON QUOTE ON
SET PAGESIZE 0 FEEDBACK OFF HEADING ON LINESIZE 32767 TRIMSPOOL ON TAB OFF VERIFY OFF LONG 4000
WHENEVER SQLERROR EXIT SQL.SQLCODE
ALTER SESSION SET CONTAINER = ${PDB};
SET PAGESIZE 50000
-- Oracle uses the same force-matching signature for statements sharing
-- an inline PL/SQL declaration. Compare the trailing SELECT bodies.
SELECT s.sql_id, s.child_number, RAWTOHEX(s.child_address) AS child_address,
       TO_CHAR(CASE WHEN s.sql_text LIKE 'WITH FUNCTION dse_utf8_md5(%'
         THEN DBMS_SQLTUNE.SQLTEXT_TO_SIGNATURE(
                SUBSTR(s.sql_fulltext, INSTR(s.sql_fulltext, 'END;') + LENGTH('END;')), 1)
         ELSE s.force_matching_signature END) AS fms,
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
 WHERE (s.parsing_schema_name IN (${in_list})
        OR (s.parsing_schema_name LIKE 'DSE\_IT\_%' ESCAPE '\'
            AND s.parsing_schema_name NOT IN (${not_in}))
        OR s.module = 'dse')
   AND s.parsing_schema_name <> 'SYS'
   AND s.command_type IN (2, 3, 6, 7, 47, 189)
 ORDER BY s.sql_id, s.child_number
 FETCH FIRST ${MAX_ROWS} ROWS ONLY;
EXIT
SQL
)" || { echo "[oracle-profile] ERROR: V\$SQL query failed: ${csv:0:2000}" >&2; exit 1; }

if [[ -n "${raw_out}" ]]; then
    mkdir -p "$(dirname "${raw_out}")"
    printf '%s\n' "${csv}" >"${raw_out}"
    exit 0
fi
args=(--chunk "${chunk}" --schemas "${schemas}" --max-rows "${MAX_ROWS}"
      --query-seconds "$(( $(date +%s) - started ))")
if [[ -n "${before}" ]]; then args+=(--before "${before}"); fi
if [[ -n "${samples_dir}" ]]; then
    samples=("${samples_dir}"/sample.*.csv)
    if [[ -e "${samples[0]}" ]]; then args+=(--samples "${samples[@]}"); fi
fi
if [[ -n "${out}" ]]; then
    mkdir -p "$(dirname "${out}")"
    python3 "${SCRIPT_DIR}/oracle_load_profile.py" "${args[@]}" <<<"${csv}" >"${out}.tmp"
    mv "${out}.tmp" "${out}"
    echo "[oracle-profile] wrote ${out} ($(( $(date +%s) - started )) s)" >&2
else
    python3 "${SCRIPT_DIR}/oracle_load_profile.py" "${args[@]}" <<<"${csv}"
fi
