-- Experiment 4: ROWID stability and reuse check.
--   1. Confirms ROWIDTOCHAR(ROWID) round-trips via CHARTOROWID(...)
--   2. Demonstrates ROWID reuse in the same block after DELETE + COMMIT + INSERT,
--      proving why identity must include (ROWID, CDC_CREATED_AT) and why DELETEs
--      inside the settle window violate the append-only contract.

WHENEVER SQLERROR EXIT SQL.SQLCODE
SET SERVEROUTPUT ON SIZE UNLIMITED
SET FEEDBACK OFF
SET DEFINE OFF
SET LINESIZE 200

CREATE TABLE RID_TEST (
    ID             NUMBER NOT NULL,
    PAYLOAD        VARCHAR2(200),
    CDC_CREATED_AT TIMESTAMP(6) NOT NULL
);

DECLARE
    v_rid_str   VARCHAR2(32);
    v_id_back   NUMBER;
    v_ts_old    TIMESTAMP(6);
    v_ts_new    TIMESTAMP(6);
    v_reused    NUMBER := 0;

    TYPE t_rid_set IS TABLE OF TIMESTAMP(6) INDEX BY VARCHAR2(32);
    v_deleted   t_rid_set;
BEGIN
    DBMS_OUTPUT.PUT_LINE('=== EXPERIMENT 4: ROWID ROUND-TRIP AND REUSE CHECK ===');

    -- 1. Round-trip check
    INSERT INTO RID_TEST VALUES (1, RPAD('X', 150, 'X'), SYSTIMESTAMP);
    COMMIT;

    SELECT ROWIDTOCHAR(ROWID), CDC_CREATED_AT INTO v_rid_str, v_ts_old FROM RID_TEST WHERE ID = 1;
    SELECT ID INTO v_id_back FROM RID_TEST WHERE ROWID = CHARTOROWID(v_rid_str);
    DBMS_OUTPUT.PUT_LINE('[4.1] ROWIDTOCHAR=' || v_rid_str || ' -> CHARTOROWID round-trip ID=' || v_id_back ||
        ' (length=' || LENGTH(v_rid_str) || ')');

    -- 2. Reuse check: insert 50 rows into block(s), record their ROWIDs, DELETE + COMMIT,
    --    then insert 100 new rows and check for identical ROWID strings with different ID & CDC_CREATED_AT.
    DELETE FROM RID_TEST;
    COMMIT;

    FOR i IN 1..50 LOOP
        INSERT INTO RID_TEST VALUES (i, RPAD('A', 150, 'A'), SYSTIMESTAMP);
    END LOOP;
    COMMIT;

    FOR r IN (SELECT ROWIDTOCHAR(ROWID) AS rid, CDC_CREATED_AT FROM RID_TEST) LOOP
        v_deleted(r.rid) := r.CDC_CREATED_AT;
    END LOOP;

    DELETE FROM RID_TEST;
    COMMIT;

    DBMS_SESSION.SLEEP(1);

    FOR i IN 1001..1100 LOOP
        INSERT INTO RID_TEST VALUES (i, RPAD('B', 150, 'B'), SYSTIMESTAMP);
    END LOOP;
    COMMIT;

    FOR r IN (SELECT ID, ROWIDTOCHAR(ROWID) AS rid, CDC_CREATED_AT FROM RID_TEST ORDER BY ID) LOOP
        IF v_deleted.EXISTS(r.rid) THEN
            v_reused := v_reused + 1;
            IF v_reused <= 5 THEN
                DBMS_OUTPUT.PUT_LINE(
                    '  [REUSED] ROWID=' || r.rid ||
                    ' old_ts=' || TO_CHAR(v_deleted(r.rid), 'HH24:MI:SS.FF6') ||
                    ' new_id=' || r.ID ||
                    ' new_ts=' || TO_CHAR(r.CDC_CREATED_AT, 'HH24:MI:SS.FF6')
                );
            END IF;
        END IF;
    END LOOP;

    DBMS_OUTPUT.PUT_LINE('[4.2] Deleted 50 rows, inserted 100 new rows -> ' || v_reused || ' ROWIDs reused in the same block(s).');
END;
/

EXIT;
