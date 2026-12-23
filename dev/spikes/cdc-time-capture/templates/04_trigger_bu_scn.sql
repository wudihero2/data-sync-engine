-- Trigger Template B (optional CDC_SCN variant for RAC clock-skew immunity).
-- Requires a DIRECT grant to the trigger owner (roles do not apply inside definer-rights triggers):
--   GRANT EXECUTE ON SYS.DBMS_FLASHBACK TO <schema_owner>;
-- Also requires the CDC_SCN NUMBER(19) NOT NULL column on WORK_ORDER_CDC.
-- For U-only + CDC_SCN, simply remove the 'B' INSERT branch under ELSIF UPDATING.

CREATE OR REPLACE TRIGGER TRG_WORK_ORDER_CDC
AFTER INSERT OR UPDATE OR DELETE ON WORK_ORDER
FOR EACH ROW
DECLARE
    v_ts  TIMESTAMP(6) := SYSTIMESTAMP;
    v_scn NUMBER(19)   := DBMS_FLASHBACK.GET_SYSTEM_CHANGE_NUMBER;
BEGIN
    IF INSERTING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE, CDC_SCN,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'I', v_scn,
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF UPDATING THEN
        -- Emits B only when a PK/UK column actually changes; ordinary updates emit U only.
        -- For nullable UK columns, compare null-safely in PL/SQL (DECODE is SQL-only):
        --   IF :OLD.c <> :NEW.c
        --      OR (:OLD.c IS NULL AND :NEW.c IS NOT NULL)
        --      OR (:OLD.c IS NOT NULL AND :NEW.c IS NULL) THEN
        IF :OLD.ORDER_ID <> :NEW.ORDER_ID THEN
            INSERT INTO WORK_ORDER_CDC (
                CDC_CREATED_AT, OP_TYPE, CDC_SCN,
                ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
            ) VALUES (
                v_ts, 'B', v_scn,
                :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
            );
        END IF;
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE, CDC_SCN,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'U', v_scn,
            :NEW.ORDER_ID, :NEW.LOT_ID, :NEW.STATUS, :NEW.QTY, :NEW.UPDATED_AT
        );
    ELSIF DELETING THEN
        INSERT INTO WORK_ORDER_CDC (
            CDC_CREATED_AT, OP_TYPE, CDC_SCN,
            ORDER_ID, LOT_ID, STATUS, QTY, UPDATED_AT
        ) VALUES (
            v_ts, 'D', v_scn,
            :OLD.ORDER_ID, :OLD.LOT_ID, :OLD.STATUS, :OLD.QTY, :OLD.UPDATED_AT
        );
    END IF;
END;
/
