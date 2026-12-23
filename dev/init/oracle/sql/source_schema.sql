-- Parameterized Oracle source schema initializer for data-sync-engine dev/test.
--
-- Usage (inside target PDB as SYSDBA):
--   @source_schema.sql <OWNER> <OWNER_PW> <READER> <READER_PW> <READER_DBA> <READER_DBA_PW>
--
-- Creates:
--   1. Source owner schema with 5 sample tables:
--        (a) LOT_HIST    - composite UK (LOT_ID, SEQ_NO) + CDC table/seq/trigger
--        (b) WORK_ORDER  - single NUMBER PK (ORDER_ID) + CDC table/seq/trigger
--        (c) EQP_PARAM   - LAST_UPDATE_TIME watermark column (batch incremental)
--        (d) PROD_TXN    - range-partitioned table by TXN_DATE + CDC table/seq/trigger
--        (e) RECIPE_IOT  - Index-Organized Table (IOT)
--   2. CDC tables (<T>_CDC for a, b, d):
--        All source columns + SERIAL_ID, CDC_CREATED_AT, OP_TYPE
--        No PK; B-tree index on SERIAL_ID; daily interval-partitioned on CDC_CREATED_AT
--   3. Sequences (ORDER CACHE 20) and row-level AFTER triggers (I / D / B+U sharing SERIAL_ID)
--   4. Users:
--        <READER>     - SELECT on source + CDC tables & ALL_* views only (no DBA_*)
--        <READER_DBA> - same SELECT grants + SELECT_CATALOG_ROLE (for DBA->ALL fallback tests)

WHENEVER SQLERROR EXIT SQL.SQLCODE
SET DEFINE ON
SET VERIFY OFF
SET ECHO OFF
SET FEEDBACK ON

DEFINE p_owner         = '&1'
DEFINE p_owner_pw      = '&2'
DEFINE p_reader        = '&3'
DEFINE p_reader_pw     = '&4'
DEFINE p_reader_dba    = '&5'
DEFINE p_reader_dba_pw = '&6'

-- ---------------------------------------------------------------------------
-- 1. Source owner user
-- ---------------------------------------------------------------------------
CREATE USER &p_owner IDENTIFIED BY "&p_owner_pw"
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP
    QUOTA UNLIMITED ON USERS;

GRANT CREATE SESSION, CREATE TABLE, CREATE SEQUENCE, CREATE TRIGGER, CREATE PROCEDURE TO &p_owner;
GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO &p_owner;

-- ---------------------------------------------------------------------------
-- 2. Sample source tables
-- ---------------------------------------------------------------------------

-- (a) LOT_HIST: composite UK (LOT_ID, SEQ_NO)
CREATE TABLE &p_owner..LOT_HIST (
    LOT_ID      VARCHAR2(64)   NOT NULL,
    SEQ_NO      NUMBER(10)     NOT NULL,
    QTY         NUMBER(18,4),
    STATUS      VARCHAR2(16),
    STEP_CODE   VARCHAR2(32),
    UPDATED_AT  TIMESTAMP(6),
    CONSTRAINT UK_LOT_HIST UNIQUE (LOT_ID, SEQ_NO)
);

-- (b) WORK_ORDER: single NUMBER PK
CREATE TABLE &p_owner..WORK_ORDER (
    ORDER_ID     NUMBER(12)     NOT NULL,
    LOT_ID       VARCHAR2(64)   NOT NULL,
    PRODUCT_CODE VARCHAR2(32)   NOT NULL,
    PLAN_QTY     NUMBER(12,2),
    STATUS       VARCHAR2(16)   NOT NULL,
    CREATED_AT   TIMESTAMP(6)   NOT NULL,
    UPDATED_AT   TIMESTAMP(6),
    CONSTRAINT PK_WORK_ORDER PRIMARY KEY (ORDER_ID)
);

-- (c) EQP_PARAM: batch incremental watermark column (LAST_UPDATE_TIME)
CREATE TABLE &p_owner..EQP_PARAM (
    PARAM_ID         NUMBER(12)    NOT NULL,
    EQP_ID           VARCHAR2(32)  NOT NULL,
    PARAM_NAME       VARCHAR2(64)  NOT NULL,
    PARAM_VALUE      NUMBER(18,6),
    UNIT             VARCHAR2(16),
    LAST_UPDATE_TIME TIMESTAMP(6)  NOT NULL,
    CONSTRAINT PK_EQP_PARAM PRIMARY KEY (PARAM_ID)
);

CREATE INDEX &p_owner..IDX_EQP_PARAM_LUT ON &p_owner..EQP_PARAM (LAST_UPDATE_TIME);

-- (d) PROD_TXN: range-partitioned table (monthly interval)
CREATE TABLE &p_owner..PROD_TXN (
    TXN_ID      NUMBER(14)     NOT NULL,
    TXN_DATE    DATE           NOT NULL,
    LOT_ID      VARCHAR2(64)   NOT NULL,
    EQP_ID      VARCHAR2(32),
    AMOUNT      NUMBER(18,4),
    STATUS      VARCHAR2(16),
    UPDATED_AT  TIMESTAMP(6),
    CONSTRAINT PK_PROD_TXN PRIMARY KEY (TXN_ID, TXN_DATE)
)
ENABLE ROW MOVEMENT
PARTITION BY RANGE (TXN_DATE)
INTERVAL (NUMTOYMINTERVAL(1, 'MONTH')) (
    PARTITION P_2025_12 VALUES LESS THAN (DATE '2026-01-01'),
    PARTITION P_2026_01 VALUES LESS THAN (DATE '2026-02-01'),
    PARTITION P_2026_02 VALUES LESS THAN (DATE '2026-03-01'),
    PARTITION P_2026_03 VALUES LESS THAN (DATE '2026-04-01')
);

-- (e) RECIPE_IOT: Index-Organized Table (IOT)
CREATE TABLE &p_owner..RECIPE_IOT (
    RECIPE_ID    NUMBER(12)    NOT NULL,
    STEP_NO      NUMBER(6)     NOT NULL,
    RECIPE_NAME  VARCHAR2(64)  NOT NULL,
    TARGET_TEMP  NUMBER(8,2),
    DURATION_SEC NUMBER(10),
    UPDATED_AT   TIMESTAMP(6),
    CONSTRAINT PK_RECIPE_IOT PRIMARY KEY (RECIPE_ID, STEP_NO)
) ORGANIZATION INDEX;

-- ---------------------------------------------------------------------------
-- 3. CDC tables (<T>_CDC for a, b, d)
--    No PK; index on SERIAL_ID; daily interval-partitioned on CDC_CREATED_AT
-- ---------------------------------------------------------------------------

CREATE TABLE &p_owner..LOT_HIST_CDC (
    LOT_ID         VARCHAR2(64)   NOT NULL,
    SEQ_NO         NUMBER(10)     NOT NULL,
    QTY            NUMBER(18,4),
    STATUS         VARCHAR2(16),
    STEP_CODE      VARCHAR2(32),
    UPDATED_AT     TIMESTAMP(6),
    SERIAL_ID      NUMBER(19)     NOT NULL,
    CDC_CREATED_AT TIMESTAMP(6)   NOT NULL,
    OP_TYPE        CHAR(1)        NOT NULL,
    CONSTRAINT CK_LOT_HIST_CDC_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))
)
PARTITION BY RANGE (CDC_CREATED_AT)
INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (
    PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')
);

CREATE INDEX &p_owner..IDX_LOT_HIST_CDC_SER ON &p_owner..LOT_HIST_CDC (SERIAL_ID);

CREATE TABLE &p_owner..WORK_ORDER_CDC (
    ORDER_ID       NUMBER(12)     NOT NULL,
    LOT_ID         VARCHAR2(64)   NOT NULL,
    PRODUCT_CODE   VARCHAR2(32)   NOT NULL,
    PLAN_QTY       NUMBER(12,2),
    STATUS         VARCHAR2(16)   NOT NULL,
    CREATED_AT     TIMESTAMP(6)   NOT NULL,
    UPDATED_AT     TIMESTAMP(6),
    SERIAL_ID      NUMBER(19)     NOT NULL,
    CDC_CREATED_AT TIMESTAMP(6)   NOT NULL,
    OP_TYPE        CHAR(1)        NOT NULL,
    CONSTRAINT CK_WORK_ORDER_CDC_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))
)
PARTITION BY RANGE (CDC_CREATED_AT)
INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (
    PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')
);

CREATE INDEX &p_owner..IDX_WORK_ORDER_CDC_SER ON &p_owner..WORK_ORDER_CDC (SERIAL_ID);

CREATE TABLE &p_owner..PROD_TXN_CDC (
    TXN_ID         NUMBER(14)     NOT NULL,
    TXN_DATE       DATE           NOT NULL,
    LOT_ID         VARCHAR2(64)   NOT NULL,
    EQP_ID         VARCHAR2(32),
    AMOUNT         NUMBER(18,4),
    STATUS         VARCHAR2(16),
    UPDATED_AT     TIMESTAMP(6),
    SERIAL_ID      NUMBER(19)     NOT NULL,
    CDC_CREATED_AT TIMESTAMP(6)   NOT NULL,
    OP_TYPE        CHAR(1)        NOT NULL,
    CONSTRAINT CK_PROD_TXN_CDC_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))
)
PARTITION BY RANGE (CDC_CREATED_AT)
INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (
    PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')
);

CREATE INDEX &p_owner..IDX_PROD_TXN_CDC_SER ON &p_owner..PROD_TXN_CDC (SERIAL_ID);

-- ---------------------------------------------------------------------------
-- 4. CDC sequences (ORDER CACHE 20)
-- ---------------------------------------------------------------------------

CREATE SEQUENCE &p_owner..SEQ_LOT_HIST_CDC
    START WITH 1
    INCREMENT BY 1
    CACHE 20
    ORDER;

CREATE SEQUENCE &p_owner..SEQ_WORK_ORDER_CDC
    START WITH 1
    INCREMENT BY 1
    CACHE 20
    ORDER;

CREATE SEQUENCE &p_owner..SEQ_PROD_TXN_CDC
    START WITH 1
    INCREMENT BY 1
    CACHE 20
    ORDER;

-- ---------------------------------------------------------------------------
-- 5. Row-level AFTER triggers (I=:NEW, D=:OLD, U=single NEXTVAL -> B+:OLD & U+:NEW)
-- ---------------------------------------------------------------------------

CREATE OR REPLACE TRIGGER &p_owner..TRG_LOT_HIST_CDC
AFTER INSERT OR UPDATE OR DELETE ON &p_owner..LOT_HIST
FOR EACH ROW
DECLARE
    v_ser NUMBER(19);
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    IF INSERTING THEN
        v_ser := &p_owner..SEQ_LOT_HIST_CDC.NEXTVAL;
        INSERT INTO &p_owner..LOT_HIST_CDC (
            LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :NEW.LOT_ID, :NEW.SEQ_NO, :NEW.QTY, :NEW.STATUS, :NEW.STEP_CODE, :NEW.UPDATED_AT,
            v_ser, v_ts, 'I'
        );
    ELSIF DELETING THEN
        v_ser := &p_owner..SEQ_LOT_HIST_CDC.NEXTVAL;
        INSERT INTO &p_owner..LOT_HIST_CDC (
            LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :OLD.LOT_ID, :OLD.SEQ_NO, :OLD.QTY, :OLD.STATUS, :OLD.STEP_CODE, :OLD.UPDATED_AT,
            v_ser, v_ts, 'D'
        );
    ELSIF UPDATING THEN
        v_ser := &p_owner..SEQ_LOT_HIST_CDC.NEXTVAL;
        INSERT INTO &p_owner..LOT_HIST_CDC (
            LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :OLD.LOT_ID, :OLD.SEQ_NO, :OLD.QTY, :OLD.STATUS, :OLD.STEP_CODE, :OLD.UPDATED_AT,
            v_ser, v_ts, 'B'
        );
        INSERT INTO &p_owner..LOT_HIST_CDC (
            LOT_ID, SEQ_NO, QTY, STATUS, STEP_CODE, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :NEW.LOT_ID, :NEW.SEQ_NO, :NEW.QTY, :NEW.STATUS, :NEW.STEP_CODE, :NEW.UPDATED_AT,
            v_ser, v_ts, 'U'
        );
    END IF;
END;
/

CREATE OR REPLACE TRIGGER &p_owner..TRG_WORK_ORDER_CDC
AFTER INSERT OR UPDATE OR DELETE ON &p_owner..WORK_ORDER
FOR EACH ROW
DECLARE
    v_ser NUMBER(19);
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    IF INSERTING THEN
        v_ser := &p_owner..SEQ_WORK_ORDER_CDC.NEXTVAL;
        INSERT INTO &p_owner..WORK_ORDER_CDC (
            ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.PRODUCT_CODE, :NEW.PLAN_QTY, :NEW.STATUS, :NEW.CREATED_AT, :NEW.UPDATED_AT,
            v_ser, v_ts, 'I'
        );
    ELSIF DELETING THEN
        v_ser := &p_owner..SEQ_WORK_ORDER_CDC.NEXTVAL;
        INSERT INTO &p_owner..WORK_ORDER_CDC (
            ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.PRODUCT_CODE, :OLD.PLAN_QTY, :OLD.STATUS, :OLD.CREATED_AT, :OLD.UPDATED_AT,
            v_ser, v_ts, 'D'
        );
    ELSIF UPDATING THEN
        v_ser := &p_owner..SEQ_WORK_ORDER_CDC.NEXTVAL;
        INSERT INTO &p_owner..WORK_ORDER_CDC (
            ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.PRODUCT_CODE, :OLD.PLAN_QTY, :OLD.STATUS, :OLD.CREATED_AT, :OLD.UPDATED_AT,
            v_ser, v_ts, 'B'
        );
        INSERT INTO &p_owner..WORK_ORDER_CDC (
            ORDER_ID, LOT_ID, PRODUCT_CODE, PLAN_QTY, STATUS, CREATED_AT, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.PRODUCT_CODE, :NEW.PLAN_QTY, :NEW.STATUS, :NEW.CREATED_AT, :NEW.UPDATED_AT,
            v_ser, v_ts, 'U'
        );
    END IF;
END;
/

CREATE OR REPLACE TRIGGER &p_owner..TRG_PROD_TXN_CDC
AFTER INSERT OR UPDATE OR DELETE ON &p_owner..PROD_TXN
FOR EACH ROW
DECLARE
    v_ser NUMBER(19);
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    IF INSERTING THEN
        v_ser := &p_owner..SEQ_PROD_TXN_CDC.NEXTVAL;
        INSERT INTO &p_owner..PROD_TXN_CDC (
            TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :NEW.TXN_ID, :NEW.TXN_DATE, :NEW.LOT_ID, :NEW.EQP_ID, :NEW.AMOUNT, :NEW.STATUS, :NEW.UPDATED_AT,
            v_ser, v_ts, 'I'
        );
    ELSIF DELETING THEN
        v_ser := &p_owner..SEQ_PROD_TXN_CDC.NEXTVAL;
        INSERT INTO &p_owner..PROD_TXN_CDC (
            TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :OLD.TXN_ID, :OLD.TXN_DATE, :OLD.LOT_ID, :OLD.EQP_ID, :OLD.AMOUNT, :OLD.STATUS, :OLD.UPDATED_AT,
            v_ser, v_ts, 'D'
        );
    ELSIF UPDATING THEN
        v_ser := &p_owner..SEQ_PROD_TXN_CDC.NEXTVAL;
        INSERT INTO &p_owner..PROD_TXN_CDC (
            TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :OLD.TXN_ID, :OLD.TXN_DATE, :OLD.LOT_ID, :OLD.EQP_ID, :OLD.AMOUNT, :OLD.STATUS, :OLD.UPDATED_AT,
            v_ser, v_ts, 'B'
        );
        INSERT INTO &p_owner..PROD_TXN_CDC (
            TXN_ID, TXN_DATE, LOT_ID, EQP_ID, AMOUNT, STATUS, UPDATED_AT,
            SERIAL_ID, CDC_CREATED_AT, OP_TYPE
        ) VALUES (
            :NEW.TXN_ID, :NEW.TXN_DATE, :NEW.LOT_ID, :NEW.EQP_ID, :NEW.AMOUNT, :NEW.STATUS, :NEW.UPDATED_AT,
            v_ser, v_ts, 'U'
        );
    END IF;
END;
/

-- ---------------------------------------------------------------------------
-- 6. Reader users (least-privilege ALL_* vs SELECT_CATALOG_ROLE DBA_*)
-- ---------------------------------------------------------------------------

-- DSE_READER: SELECT on source + CDC tables and ALL_* dictionary views only (no DBA_*)
CREATE USER &p_reader IDENTIFIED BY "&p_reader_pw"
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP;

GRANT CREATE SESSION TO &p_reader;
GRANT SELECT ON &p_owner..LOT_HIST       TO &p_reader;
GRANT SELECT ON &p_owner..WORK_ORDER     TO &p_reader;
GRANT SELECT ON &p_owner..EQP_PARAM      TO &p_reader;
GRANT SELECT ON &p_owner..PROD_TXN       TO &p_reader;
GRANT SELECT ON &p_owner..RECIPE_IOT     TO &p_reader;
GRANT SELECT ON &p_owner..LOT_HIST_CDC   TO &p_reader;
GRANT SELECT ON &p_owner..WORK_ORDER_CDC TO &p_reader;
GRANT SELECT ON &p_owner..PROD_TXN_CDC   TO &p_reader;

-- DSE_READER_DBA: same SELECT grants + SELECT_CATALOG_ROLE for DBA_->ALL_ fallback testing
CREATE USER &p_reader_dba IDENTIFIED BY "&p_reader_dba_pw"
    DEFAULT TABLESPACE USERS
    TEMPORARY TABLESPACE TEMP;

GRANT CREATE SESSION TO &p_reader_dba;
GRANT SELECT_CATALOG_ROLE TO &p_reader_dba;
GRANT SELECT ON &p_owner..LOT_HIST       TO &p_reader_dba;
GRANT SELECT ON &p_owner..WORK_ORDER     TO &p_reader_dba;
GRANT SELECT ON &p_owner..EQP_PARAM      TO &p_reader_dba;
GRANT SELECT ON &p_owner..PROD_TXN       TO &p_reader_dba;
GRANT SELECT ON &p_owner..RECIPE_IOT     TO &p_reader_dba;
GRANT SELECT ON &p_owner..LOT_HIST_CDC   TO &p_reader_dba;
GRANT SELECT ON &p_owner..WORK_ORDER_CDC TO &p_reader_dba;
GRANT SELECT ON &p_owner..PROD_TXN_CDC   TO &p_reader_dba;

-- Gather initial schema statistics so dictionary stats views are populated
BEGIN
    DBMS_STATS.GATHER_SCHEMA_STATS(ownname => UPPER('&p_owner'));
END;
/
