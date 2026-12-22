-- Experiment 2: 1M queue rows spread over 2 hours.
-- Tests EXPLAIN PLAN + actual execution plans and timings for:
--   1. Bucket COUNT(*) over full 2h settle window (TIMESTAMP(6) and TIMESTAMP(6) WITH TIME ZONE)
--   2. SELECT ROWIDTOCHAR(ROWID) over a 1-minute bucket
--   3. SELECT ... WHERE ROWID IN (:1..:64) with CHARTOROWID binds
--   4. SELECT MAX(CDC_CREATED_AT)
--   5. Fast-path range read: WHERE CDC_CREATED_AT > :hw AND CDC_CREATED_AT <= :hi

WHENEVER SQLERROR EXIT SQL.SQLCODE
SET SERVEROUTPUT ON SIZE UNLIMITED
SET FEEDBACK OFF
SET VERIFY OFF
SET DEFINE OFF
SET LINESIZE 240
SET PAGESIZE 100

-- 1. Create and populate 1M rows over 2 hours (2026-12-22 10:00:00 .. 12:00:00)
CREATE TABLE Q_TS (
    ORDER_ID       NUMBER(12)     NOT NULL,
    LOT_ID         VARCHAR2(64)   NOT NULL,
    PRODUCT_CODE   VARCHAR2(32)   NOT NULL,
    PLAN_QTY       NUMBER(12,2),
    STATUS         VARCHAR2(16)   NOT NULL,
    CREATED_AT     TIMESTAMP(6)   NOT NULL,
    UPDATED_AT     TIMESTAMP(6),
    CDC_CREATED_AT TIMESTAMP(6)   NOT NULL,
    OP_TYPE        CHAR(1)        NOT NULL
);

INSERT /*+ APPEND */ INTO Q_TS (
    ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT, CDC_CREATED_AT, OP_TYPE
)
SELECT
    lvl,
    'LOT-' || LPAD(lvl, 8, '0'),
    'PROD-A1',
    100.50,
    'RUN',
    TIMESTAMP '2026-12-22 10:00:00' + NUMTODSINTERVAL(lvl * 7200 / 1000000, 'SECOND'),
    TIMESTAMP '2026-12-22 10:00:00' + NUMTODSINTERVAL(lvl * 7200 / 1000000, 'SECOND'),
    TIMESTAMP '2026-12-22 10:00:00' + NUMTODSINTERVAL(lvl * 7200 / 1000000, 'SECOND'),
    'U'
FROM (
    SELECT (a.n - 1) * 1000 + b.n AS lvl
    FROM (SELECT LEVEL n FROM DUAL CONNECT BY LEVEL <= 1000) a
    CROSS JOIN (SELECT LEVEL n FROM DUAL CONNECT BY LEVEL <= 1000) b
);
COMMIT;

CREATE INDEX IDX_Q_TS_CA ON Q_TS (CDC_CREATED_AT);
BEGIN
    DBMS_STATS.GATHER_TABLE_STATS(USER, 'Q_TS', cascade => TRUE);
END;
/

CREATE TABLE Q_TSTZ (
    ORDER_ID       NUMBER(12)                NOT NULL,
    LOT_ID         VARCHAR2(64)              NOT NULL,
    PRODUCT_CODE   VARCHAR2(32)              NOT NULL,
    PLAN_QTY       NUMBER(12,2),
    STATUS         VARCHAR2(16)              NOT NULL,
    CREATED_AT     TIMESTAMP(6)              NOT NULL,
    UPDATED_AT     TIMESTAMP(6),
    CDC_CREATED_AT TIMESTAMP(6) WITH TIME ZONE NOT NULL,
    OP_TYPE        CHAR(1)                   NOT NULL
);

INSERT /*+ APPEND */ INTO Q_TSTZ (
    ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT, CDC_CREATED_AT, OP_TYPE
)
SELECT
    ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT,
    FROM_TZ(CDC_CREATED_AT, '+08:00'),
    OP_TYPE
FROM Q_TS;
COMMIT;

CREATE INDEX IDX_Q_TSTZ_CA ON Q_TSTZ (CDC_CREATED_AT);
BEGIN
    DBMS_STATS.GATHER_TABLE_STATS(USER, 'Q_TSTZ', cascade => TRUE);
END;
/

-- Helper to print plan of a tagged SQL from V$SQL using DBMS_XPLAN.DISPLAY_CURSOR
CREATE OR REPLACE PROCEDURE SHOW_PLAN (p_tag IN VARCHAR2) AS
    v_sql_id VARCHAR2(13);
    v_child  NUMBER;
BEGIN
    SELECT sql_id, child_number
      INTO v_sql_id, v_child
      FROM (
          SELECT sql_id, child_number
            FROM v$sql
           WHERE sql_text LIKE '%' || p_tag || '%'
             AND sql_text NOT LIKE '%v$sql%'
           ORDER BY last_active_time DESC
      )
     WHERE ROWNUM = 1;

    FOR r IN (
        SELECT plan_table_output
          FROM TABLE(DBMS_XPLAN.DISPLAY_CURSOR(v_sql_id, v_child, 'ALLSTATS LAST'))
    ) LOOP
        DBMS_OUTPUT.PUT_LINE(r.plan_table_output);
    END LOOP;
EXCEPTION
    WHEN NO_DATA_FOUND THEN
        DBMS_OUTPUT.PUT_LINE('  (no cursor found for tag ' || p_tag || ')');
END;
/

DECLARE
    v_a      TIMESTAMP(6) := TIMESTAMP '2026-12-22 10:00:00';
    v_b      TIMESTAMP(6) := TIMESTAMP '2026-12-22 12:00:00';
    v_m1     TIMESTAMP(6) := TIMESTAMP '2026-12-22 11:00:00';
    v_m2     TIMESTAMP(6) := TIMESTAMP '2026-12-22 11:01:00';
    v_hw     TIMESTAMP(6) := TIMESTAMP '2026-12-22 11:58:00';
    v_hi     TIMESTAMP(6) := TIMESTAMP '2026-12-22 11:59:00';

    v_tz_a   TIMESTAMP(6) WITH TIME ZONE := FROM_TZ(v_a, '+08:00');
    v_tz_b   TIMESTAMP(6) WITH TIME ZONE := FROM_TZ(v_b, '+08:00');

    v_t0     TIMESTAMP(6);
    v_t1     TIMESTAMP(6);
    v_cnt    NUMBER;
    v_max_ts TIMESTAMP(6);
    v_max_tz TIMESTAMP(6) WITH TIME ZONE;

    TYPE t_rid_tab IS TABLE OF VARCHAR2(32) INDEX BY PLS_INTEGER;
    v_rids   t_rid_tab;
    v_sql    CLOB;
    v_cur    SYS_REFCURSOR;
    v_oid    NUMBER;
    v_lot    VARCHAR2(64);
    v_prod   VARCHAR2(32);
    v_qty    NUMBER;
    v_st     VARCHAR2(16);
    v_ca     TIMESTAMP(6);
    v_ua     TIMESTAMP(6);
    v_cca    TIMESTAMP(6);
    v_op     CHAR(1);

    FUNCTION diff_ms(a TIMESTAMP, b TIMESTAMP) RETURN NUMBER IS
        d INTERVAL DAY(9) TO SECOND(6) := b - a;
    BEGIN
        RETURN ROUND(
            EXTRACT(DAY FROM d) * 86400000 +
            EXTRACT(HOUR FROM d) * 3600000 +
            EXTRACT(MINUTE FROM d) * 60000 +
            EXTRACT(SECOND FROM d) * 1000,
            2
        );
    END;
BEGIN
    DBMS_OUTPUT.PUT_LINE('=== EXPERIMENT 2: 1M QUEUE ROWS OVER 2 HOURS (EXPLAIN PLAN + TIMING) ===');

    -- 2.1a Bucket COUNT on TIMESTAMP(6) with TRUNC(CDC_CREATED_AT, 'MI')
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21A_TS_TRUNC */
                   TRUNC(CDC_CREATED_AT, 'MI') AS bkt, COUNT(*) AS c
              FROM Q_TS
             WHERE CDC_CREATED_AT > v_a AND CDC_CREATED_AT <= v_b
             GROUP BY TRUNC(CDC_CREATED_AT, 'MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1a] Q_TS TRUNC(CDC_CREATED_AT, ''MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21A_TS_TRUNC');

    -- 2.1b Bucket COUNT on TIMESTAMP(6) WITH TIME ZONE with TRUNC(CDC_CREATED_AT, 'MI')
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21B_TSTZ_TRUNC */
                   TRUNC(CDC_CREATED_AT, 'MI') AS bkt, COUNT(*) AS c
              FROM Q_TSTZ
             WHERE CDC_CREATED_AT > v_tz_a AND CDC_CREATED_AT <= v_tz_b
             GROUP BY TRUNC(CDC_CREATED_AT, 'MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1b] Q_TSTZ TRUNC(CDC_CREATED_AT, ''MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21B_TSTZ_TRUNC');

    -- 2.1c Bucket COUNT on TIMESTAMP(6) WITH TIME ZONE with TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21C_TSTZ_UTC_TRUNC */
                   TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI') AS bkt, COUNT(*) AS c
              FROM Q_TSTZ
             WHERE CDC_CREATED_AT > v_tz_a AND CDC_CREATED_AT <= v_tz_b
             GROUP BY TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1c] Q_TSTZ TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), ''MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21C_TSTZ_UTC_TRUNC');

    -- 2.1d Bucket COUNT on TIMESTAMP(6) with TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI') — check if valid & index-only!
    BEGIN
        FOR r IN 1..2 LOOP
            v_t0 := SYSTIMESTAMP;
            EXECUTE IMMEDIATE '
                SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21D_TS_UTC_TRUNC */ COUNT(*)
                  FROM (
                      SELECT TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), ''MI'') AS bkt, COUNT(*) AS c
                        FROM Q_TS
                       WHERE CDC_CREATED_AT > :1 AND CDC_CREATED_AT <= :2
                       GROUP BY TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), ''MI'')
                  )' INTO v_cnt USING v_a, v_b;
            v_t1 := SYSTIMESTAMP;
            DBMS_OUTPUT.PUT_LINE('[2.1d] Q_TS TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), ''MI'') run=' || r ||
                ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
        END LOOP;
        SHOW_PLAN('TC_Q21D_TS_UTC_TRUNC');
    EXCEPTION
        WHEN OTHERS THEN
            DBMS_OUTPUT.PUT_LINE('[2.1d] Q_TS TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), ''MI'') FAILED: ' || SQLERRM);
    END;

    -- 2.1e Bucket COUNT on TIMESTAMP(6) with TO_CHAR(CDC_CREATED_AT, 'YYYY-MM-DD HH24:MI')
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21E_TS_TOCHAR */
                   TO_CHAR(CDC_CREATED_AT, 'YYYY-MM-DD HH24:MI') AS bkt, COUNT(*) AS c
              FROM Q_TS
             WHERE CDC_CREATED_AT > v_a AND CDC_CREATED_AT <= v_b
             GROUP BY TO_CHAR(CDC_CREATED_AT, 'YYYY-MM-DD HH24:MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1e] Q_TS TO_CHAR(CDC_CREATED_AT, ''YYYY-MM-DD HH24:MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21E_TS_TOCHAR');

    -- 2.1f..h Narrower window (15 min out of 2h = 12.5% selectivity, typical when table holds >2h history)
    --         to compare INDEX RANGE SCAN behavior on Q_TSTZ vs Q_TS.
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21F_TSTZ_15M_TRUNC */
                   TRUNC(CDC_CREATED_AT, 'MI') AS bkt, COUNT(*) AS c
              FROM Q_TSTZ
             WHERE CDC_CREATED_AT > FROM_TZ(TIMESTAMP '2026-12-22 11:00:00', '+08:00')
               AND CDC_CREATED_AT <= FROM_TZ(TIMESTAMP '2026-12-22 11:15:00', '+08:00')
             GROUP BY TRUNC(CDC_CREATED_AT, 'MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1f] Q_TSTZ 15-min TRUNC(CDC_CREATED_AT, ''MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21F_TSTZ_15M_TRUNC');

    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21G_TSTZ_15M_UTC */
                   TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI') AS bkt, COUNT(*) AS c
              FROM Q_TSTZ
             WHERE CDC_CREATED_AT > FROM_TZ(TIMESTAMP '2026-12-22 11:00:00', '+08:00')
               AND CDC_CREATED_AT <= FROM_TZ(TIMESTAMP '2026-12-22 11:15:00', '+08:00')
             GROUP BY TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), 'MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1g] Q_TSTZ 15-min TRUNC(SYS_EXTRACT_UTC(CDC_CREATED_AT), ''MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21G_TSTZ_15M_UTC');

    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q21H_TS_15M_TRUNC */
                   TRUNC(CDC_CREATED_AT, 'MI') AS bkt, COUNT(*) AS c
              FROM Q_TS
             WHERE CDC_CREATED_AT > TIMESTAMP '2026-12-22 11:00:00'
               AND CDC_CREATED_AT <= TIMESTAMP '2026-12-22 11:15:00'
             GROUP BY TRUNC(CDC_CREATED_AT, 'MI')
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.1h] Q_TS 15-min TRUNC(CDC_CREATED_AT, ''MI'') run=' || r ||
            ' buckets=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q21H_TS_15M_TRUNC');

    -- 2.2 SELECT ROWIDTOCHAR(ROWID) for 1-minute window (~8,333 rows)
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        SELECT /*+ GATHER_PLAN_STATISTICS TC_Q22_ROWIDS_1MIN */ ROWIDTOCHAR(ROWID)
          BULK COLLECT INTO v_rids
          FROM Q_TS
         WHERE CDC_CREATED_AT > v_m1 AND CDC_CREATED_AT <= v_m2;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.2] Q_TS ROWIDTOCHAR(ROWID) 1-min run=' || r ||
            ' rows=' || v_rids.COUNT || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q22_ROWIDS_1MIN');

    -- 2.2b Same for Q_TSTZ
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        SELECT /*+ GATHER_PLAN_STATISTICS TC_Q22B_TSTZ_ROWIDS */ ROWIDTOCHAR(ROWID)
          BULK COLLECT INTO v_rids
          FROM Q_TSTZ
         WHERE CDC_CREATED_AT > FROM_TZ(v_m1, '+08:00') AND CDC_CREATED_AT <= FROM_TZ(v_m2, '+08:00');
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.2b] Q_TSTZ ROWIDTOCHAR(ROWID) 1-min run=' || r ||
            ' rows=' || v_rids.COUNT || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q22B_TSTZ_ROWIDS');

    -- Fetch 64 real ROWIDs from Q_TS for test 2.3
    SELECT ROWIDTOCHAR(ROWID)
      BULK COLLECT INTO v_rids
      FROM Q_TS
     WHERE CDC_CREATED_AT > v_m1 AND CDC_CREATED_AT <= v_m2
       AND ROWNUM <= 64;

    -- 2.3 SELECT ... WHERE ROWID IN (CHARTOROWID(:1)..CHARTOROWID(:64))
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q23_ROWID_IN64 */
                   ROWIDTOCHAR(ROWID) AS rid, ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT, CDC_CREATED_AT, OP_TYPE
              FROM Q_TS
             WHERE ROWID IN (
                 CHARTOROWID(v_rids(1)),  CHARTOROWID(v_rids(2)),  CHARTOROWID(v_rids(3)),  CHARTOROWID(v_rids(4)),
                 CHARTOROWID(v_rids(5)),  CHARTOROWID(v_rids(6)),  CHARTOROWID(v_rids(7)),  CHARTOROWID(v_rids(8)),
                 CHARTOROWID(v_rids(9)),  CHARTOROWID(v_rids(10)), CHARTOROWID(v_rids(11)), CHARTOROWID(v_rids(12)),
                 CHARTOROWID(v_rids(13)), CHARTOROWID(v_rids(14)), CHARTOROWID(v_rids(15)), CHARTOROWID(v_rids(16)),
                 CHARTOROWID(v_rids(17)), CHARTOROWID(v_rids(18)), CHARTOROWID(v_rids(19)), CHARTOROWID(v_rids(20)),
                 CHARTOROWID(v_rids(21)), CHARTOROWID(v_rids(22)), CHARTOROWID(v_rids(23)), CHARTOROWID(v_rids(24)),
                 CHARTOROWID(v_rids(25)), CHARTOROWID(v_rids(26)), CHARTOROWID(v_rids(27)), CHARTOROWID(v_rids(28)),
                 CHARTOROWID(v_rids(29)), CHARTOROWID(v_rids(30)), CHARTOROWID(v_rids(31)), CHARTOROWID(v_rids(32)),
                 CHARTOROWID(v_rids(33)), CHARTOROWID(v_rids(34)), CHARTOROWID(v_rids(35)), CHARTOROWID(v_rids(36)),
                 CHARTOROWID(v_rids(37)), CHARTOROWID(v_rids(38)), CHARTOROWID(v_rids(39)), CHARTOROWID(v_rids(40)),
                 CHARTOROWID(v_rids(41)), CHARTOROWID(v_rids(42)), CHARTOROWID(v_rids(43)), CHARTOROWID(v_rids(44)),
                 CHARTOROWID(v_rids(45)), CHARTOROWID(v_rids(46)), CHARTOROWID(v_rids(47)), CHARTOROWID(v_rids(48)),
                 CHARTOROWID(v_rids(49)), CHARTOROWID(v_rids(50)), CHARTOROWID(v_rids(51)), CHARTOROWID(v_rids(52)),
                 CHARTOROWID(v_rids(53)), CHARTOROWID(v_rids(54)), CHARTOROWID(v_rids(55)), CHARTOROWID(v_rids(56)),
                 CHARTOROWID(v_rids(57)), CHARTOROWID(v_rids(58)), CHARTOROWID(v_rids(59)), CHARTOROWID(v_rids(60)),
                 CHARTOROWID(v_rids(61)), CHARTOROWID(v_rids(62)), CHARTOROWID(v_rids(63)), CHARTOROWID(v_rids(64))
             )
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.3] Q_TS ROWID IN (64 CHARTOROWID binds) run=' || r ||
            ' rows=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q23_ROWID_IN64');

    -- 2.4 SELECT MAX(CDC_CREATED_AT)
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        SELECT /*+ GATHER_PLAN_STATISTICS TC_Q24A_MAX_TS */ MAX(CDC_CREATED_AT) INTO v_max_ts FROM Q_TS;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.4a] Q_TS MAX(CDC_CREATED_AT) run=' || r ||
            ' max=' || TO_CHAR(v_max_ts, 'YYYY-MM-DD HH24:MI:SS.FF6') || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q24A_MAX_TS');

    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        SELECT /*+ GATHER_PLAN_STATISTICS TC_Q24B_MAX_TSTZ */ MAX(CDC_CREATED_AT) INTO v_max_tz FROM Q_TSTZ;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.4b] Q_TSTZ MAX(CDC_CREATED_AT) run=' || r ||
            ' max=' || TO_CHAR(v_max_tz, 'YYYY-MM-DD HH24:MI:SS.FF6 TZH:TZM') || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q24B_MAX_TSTZ');

    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        SELECT /*+ GATHER_PLAN_STATISTICS TC_Q24C_MAX_TSTZ_UTC */ MAX(SYS_EXTRACT_UTC(CDC_CREATED_AT)) INTO v_max_ts FROM Q_TSTZ;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.4c] Q_TSTZ MAX(SYS_EXTRACT_UTC(CDC_CREATED_AT)) run=' || r ||
            ' max=' || TO_CHAR(v_max_ts, 'YYYY-MM-DD HH24:MI:SS.FF6') || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q24C_MAX_TSTZ_UTC');

    -- 2.5 Fast-path range read: WHERE CDC_CREATED_AT > :hw AND CDC_CREATED_AT <= :hi (1-minute window, ~8,333 rows)
    FOR r IN 1..2 LOOP
        v_t0 := SYSTIMESTAMP;
        v_cnt := 0;
        FOR rec IN (
            SELECT /*+ GATHER_PLAN_STATISTICS TC_Q25_FASTPATH_1MIN */
                   ROWIDTOCHAR(ROWID) AS rid, ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT, CDC_CREATED_AT, OP_TYPE
              FROM Q_TS
             WHERE CDC_CREATED_AT > v_hw AND CDC_CREATED_AT <= v_hi
        ) LOOP
            v_cnt := v_cnt + 1;
        END LOOP;
        v_t1 := SYSTIMESTAMP;
        DBMS_OUTPUT.PUT_LINE('[2.5] Q_TS fast-path 1-min range read run=' || r ||
            ' rows=' || v_cnt || ' elapsed_ms=' || diff_ms(v_t0, v_t1));
    END LOOP;
    SHOW_PLAN('TC_Q25_FASTPATH_1MIN');
END;
/

EXIT;
