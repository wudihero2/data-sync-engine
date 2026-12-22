-- Trigger Template B: B+U (for tables whose UPDATE may modify PK/UK columns).
-- B (:OLD) and U (:NEW) are written in the same trigger invocation and transaction,
-- sharing one v_ts := SYSTIMESTAMP so they land in the same time bucket (sub-order B before U).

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
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'B',
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
        );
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
