-- Trigger Template A: U-only (for tables whose PK/UK never changes on UPDATE).
-- Records I / U / D without B rows (~35-42% less UPDATE CPU and ~40% less UPDATE redo).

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
