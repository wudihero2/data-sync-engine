CREATE TABLE IF NOT EXISTS `raw`.`mfg__lot_hist` (
    `LOT_ID` VARCHAR(192) NOT NULL,
    `UPDATED_AT` DATETIME(6) NOT NULL,
    `QTY` DECIMAL(18,3) NOT NULL,
    `__serial_id` BIGINT NULL COMMENT 'dse:meta=serial_id',
    `__op` CHAR(1) NULL COMMENT 'dse:meta=op',
    `__cdc_created_at` DATETIME(6) NULL COMMENT 'dse:meta=cdc_created_at',
    `__src` VARCHAR(16) NOT NULL COMMENT 'dse:meta=src',
    `__epoch` INT NOT NULL COMMENT 'dse:meta=epoch',
    `__log_id` BIGINT NULL COMMENT 'dse:meta=log_id',
    `__batch_id` BIGINT NULL COMMENT 'dse:meta=batch_id',
    `__ingested_at` DATETIME(6) NULL COMMENT 'dse:meta=ingested_at',
    `__seq` LARGEINT NOT NULL COMMENT 'dse:meta=seq',
    `__mode` VARCHAR(16) NOT NULL COMMENT 'dse:meta=mode',
    `__job_id` BIGINT NOT NULL COMMENT 'dse:meta=job_id',
    `__split_id` BIGINT NULL COMMENT 'dse:meta=split_id',
    `__worker` VARCHAR(64) NOT NULL COMMENT 'dse:meta=worker',
    `__extracted_at` DATETIME(6) NOT NULL COMMENT 'dse:meta=extracted_at',
    `__is_deleted` TINYINT NOT NULL DEFAULT "0" COMMENT 'dse:meta=is_deleted',
    `__deleted_at` DATETIME(6) NULL COMMENT 'dse:meta=deleted_at',
    `__write_id` BIGINT NOT NULL COMMENT 'dse:meta=write_id',
    `__written_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'dse:meta=written_at'
)
UNIQUE KEY(`LOT_ID`, `UPDATED_AT`)
AUTO PARTITION BY RANGE (date_trunc(`UPDATED_AT`, 'day')) ()
DISTRIBUTED BY HASH(`LOT_ID`, `UPDATED_AT`) BUCKETS AUTO
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "__seq"
)
