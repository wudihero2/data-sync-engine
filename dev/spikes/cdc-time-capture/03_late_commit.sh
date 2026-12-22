#!/usr/bin/env bash
# Experiment 3: Late commit check.
#   Session A inserts (trigger fires) and holds transaction open for 30s.
#   Session B inserts and commits immediately.
#   Reader queries the window & bucket COUNT(*) -> sees only B.
#   Session A commits 30s later.
#   Reader queries the same window & bucket COUNT(*) -> now sees A and B,
#   with A.CDC_CREATED_AT < B.CDC_CREATED_AT and bucket COUNT increased by 1.
#
# Usage: ./03_late_commit.sh <SCHEMA> <PASSWORD>
set -euo pipefail

SCHEMA="${1:?usage: $0 <SCHEMA> <PASSWORD>}"
PW="${2:?usage: $0 <SCHEMA> <PASSWORD>}"
CONN="${SCHEMA}/${PW}@//localhost:1521/FREEPDB1"

echo "=== EXPERIMENT 3: LATE COMMIT CHECK (30s DELAY) ==="

# Setup clean table + queue + trigger
docker --context colima-qemu exec -i oracle sqlplus -s "${CONN}" <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
SET FEEDBACK OFF
CREATE TABLE LATE_BIZ (ID NUMBER PRIMARY KEY, TAG VARCHAR2(32));
CREATE TABLE LATE_Q (
    ID             NUMBER NOT NULL,
    TAG            VARCHAR2(32),
    CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
    OP_TYPE        CHAR(1) NOT NULL
);
CREATE INDEX IDX_LATE_Q_TS ON LATE_Q (CDC_CREATED_AT);
CREATE OR REPLACE TRIGGER TRG_LATE_BIZ
AFTER INSERT ON LATE_BIZ FOR EACH ROW
DECLARE
    v_ts TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    INSERT INTO LATE_Q (ID, TAG, CDC_CREATED_AT, OP_TYPE)
    VALUES (:NEW.ID, :NEW.TAG, v_ts, 'I');
END;
/
EXIT;
SQL

# Start Session A in background: insert row 1, wait 30s, then commit
TMP_A="$(mktemp)"
trap 'rm -f "$TMP_A"' EXIT

(
    docker --context colima-qemu exec -i oracle sqlplus -s "${CONN}" <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
SET SERVEROUTPUT ON FEEDBACK OFF
DECLARE
    v_ts TIMESTAMP(6);
BEGIN
    INSERT INTO LATE_BIZ VALUES (1, 'SESSION_A_LATE');
    SELECT CDC_CREATED_AT INTO v_ts FROM LATE_Q WHERE ID = 1;
    DBMS_OUTPUT.PUT_LINE('[Session A] inserted ID=1 (uncommitted) CDC_CREATED_AT=' || TO_CHAR(v_ts, 'YYYY-MM-DD HH24:MI:SS.FF6'));
    DBMS_SESSION.SLEEP(30);
    COMMIT;
    DBMS_OUTPUT.PUT_LINE('[Session A] committed ID=1 at ' || TO_CHAR(SYSTIMESTAMP, 'YYYY-MM-DD HH24:MI:SS.FF6'));
END;
/
EXIT;
SQL
) > "${TMP_A}" 2>&1 &
PID_A=$!

# Give Session A 2 seconds to fire its trigger and enter sleep(30)
sleep 2

# Session B: insert row 2 and commit immediately, then Reader checks window & bucket count
docker --context colima-qemu exec -i oracle sqlplus -s "${CONN}" <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
SET SERVEROUTPUT ON FEEDBACK OFF DEFINE OFF LINESIZE 200
DECLARE
    v_ts TIMESTAMP(6);
    v_cnt NUMBER;
BEGIN
    INSERT INTO LATE_BIZ VALUES (2, 'SESSION_B_FAST');
    COMMIT;
    SELECT CDC_CREATED_AT INTO v_ts FROM LATE_Q WHERE ID = 2;
    DBMS_OUTPUT.PUT_LINE('[Session B] inserted & committed ID=2 CDC_CREATED_AT=' || TO_CHAR(v_ts, 'YYYY-MM-DD HH24:MI:SS.FF6'));

    DBMS_OUTPUT.PUT_LINE('--- Reader pass 1 (BEFORE Session A commits) ---');
    FOR r IN (
        SELECT ID, TAG, ROWIDTOCHAR(ROWID) AS rid, TO_CHAR(CDC_CREATED_AT, 'YYYY-MM-DD HH24:MI:SS.FF6') AS ts
          FROM LATE_Q
         ORDER BY CDC_CREATED_AT
    ) LOOP
        DBMS_OUTPUT.PUT_LINE('  row: ID=' || r.ID || ' TAG=' || r.TAG || ' RID=' || r.rid || ' TS=' || r.ts);
    END LOOP;

    FOR b IN (
        SELECT TO_CHAR(TRUNC(CDC_CREATED_AT, 'MI'), 'YYYY-MM-DD HH24:MI') AS bkt, COUNT(*) AS c
          FROM LATE_Q
         GROUP BY TRUNC(CDC_CREATED_AT, 'MI')
         ORDER BY 1
    ) LOOP
        DBMS_OUTPUT.PUT_LINE('  bucket: ' || b.bkt || ' count=' || b.c);
    END LOOP;
END;
/
EXIT;
SQL

# Wait for Session A to finish its 30s sleep and commit
wait "${PID_A}"
cat "${TMP_A}"

# Reader pass 2: after Session A commits
docker --context colima-qemu exec -i oracle sqlplus -s "${CONN}" <<'SQL'
WHENEVER SQLERROR EXIT SQL.SQLCODE
SET SERVEROUTPUT ON FEEDBACK OFF DEFINE OFF LINESIZE 200
DECLARE
    v_ts_a TIMESTAMP(6);
    v_ts_b TIMESTAMP(6);
BEGIN
    DBMS_OUTPUT.PUT_LINE('--- Reader pass 2 (AFTER Session A commits 30s later) ---');
    FOR r IN (
        SELECT ID, TAG, ROWIDTOCHAR(ROWID) AS rid, TO_CHAR(CDC_CREATED_AT, 'YYYY-MM-DD HH24:MI:SS.FF6') AS ts
          FROM LATE_Q
         ORDER BY CDC_CREATED_AT
    ) LOOP
        DBMS_OUTPUT.PUT_LINE('  row: ID=' || r.ID || ' TAG=' || r.TAG || ' RID=' || r.rid || ' TS=' || r.ts);
    END LOOP;

    FOR b IN (
        SELECT TO_CHAR(TRUNC(CDC_CREATED_AT, 'MI'), 'YYYY-MM-DD HH24:MI') AS bkt, COUNT(*) AS c
          FROM LATE_Q
         GROUP BY TRUNC(CDC_CREATED_AT, 'MI')
         ORDER BY 1
    ) LOOP
        DBMS_OUTPUT.PUT_LINE('  bucket: ' || b.bkt || ' count=' || b.c);
    END LOOP;

    SELECT CDC_CREATED_AT INTO v_ts_a FROM LATE_Q WHERE ID = 1;
    SELECT CDC_CREATED_AT INTO v_ts_b FROM LATE_Q WHERE ID = 2;
    IF v_ts_a < v_ts_b THEN
        DBMS_OUTPUT.PUT_LINE('[CONFIRMED] A.CDC_CREATED_AT < B.CDC_CREATED_AT (A is older, became visible only after commit)');
    ELSE
        DBMS_OUTPUT.PUT_LINE('[UNEXPECTED] A.CDC_CREATED_AT >= B.CDC_CREATED_AT');
    END IF;
END;
/
EXIT;
SQL
