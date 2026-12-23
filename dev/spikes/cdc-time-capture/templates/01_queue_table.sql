-- Queue table DDL template for DSE time-capture CDC (no sequence).
-- Replace WORK_ORDER_CDC and business columns with your target table.
-- Optional: uncomment CDC_SCN on Oracle RAC if cross-node clock skew is a concern.

CREATE TABLE WORK_ORDER_CDC (
    CDC_CREATED_AT TIMESTAMP(6) NOT NULL,
    OP_TYPE        CHAR(1)      NOT NULL,
    -- CDC_SCN     NUMBER(19)   NOT NULL,
    ORDER_ID       NUMBER(19)   NOT NULL,
    LOT_ID         VARCHAR2(64),
    STATUS         VARCHAR2(32),
    QTY            NUMBER(12, 2),
    UPDATED_AT     TIMESTAMP(6),
    CONSTRAINT CK_WORK_ORDER_CDC_OP CHECK (OP_TYPE IN ('I', 'B', 'U', 'D'))
)
PARTITION BY RANGE (CDC_CREATED_AT)
INTERVAL (NUMTODSINTERVAL(1, 'DAY')) (
    PARTITION P_INIT VALUES LESS THAN (TIMESTAMP '2026-01-01 00:00:00')
);

-- Required index on CDC_CREATED_AT (LOCAL aligns with daily partitions for instant partition drop).
CREATE INDEX IDX_WORK_ORDER_CDC_TS
    ON WORK_ORDER_CDC (CDC_CREATED_AT) LOCAL;
