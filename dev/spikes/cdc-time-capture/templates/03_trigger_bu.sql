-- Trigger Template B: B+U (for tables whose UPDATE may modify PK/UK columns).
-- Emits B (:OLD) only when a PK/UK column actually changes, then always emits U (:NEW).
-- Ordinary updates without a key change emit U only (less redo); DSE handles U without B.
-- When a key changes, B and U share one v_ts := SYSTIMESTAMP in the same transaction
-- so they land in the same time bucket (sub-order B before U).

CREATE OR REPLACE TRIGGER TRG_WORK_ORDER_CDC
AFTER INSERT OR UPDATE OR DELETE ON WORK_ORDER
FOR EACH ROW
DECLARE
    v_ts TIMESTAMP(6) := SYSTIMESTAMP;
BEGIN
    IF INSERTING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'I',
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF UPDATING THEN
        -- For nullable UK columns, compare null-safely in PL/SQL (DECODE is SQL-only):
        --   IF :OLD.c <> :NEW.c
        --      OR (:OLD.c IS NULL AND :NEW.c IS NOT NULL)
        --      OR (:OLD.c IS NOT NULL AND :NEW.c IS NULL) THEN
        IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN
            INSERT INTO WORK_ORDER_CDC (
                CDC_CREATED_AT, OP_TYPE,
                ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
            ) VALUES (
                v_ts, 'B',
                :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
            );
        END IF;
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'U',
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF DELETING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'D',
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
        );
    END IF;
END;
/
