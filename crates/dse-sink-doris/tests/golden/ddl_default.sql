CREATE TABLE IF NOT EXISTS `log`.`mfg__lot` (
    `__cdc_date` DATE NOT NULL COMMENT 'dse:meta=cdc_date',
    `__serial_id` BIGINT NOT NULL COMMENT 'dse:meta=serial_id',
    `__op` CHAR(1) NOT NULL COMMENT 'dse:meta=op',
    `__cdc_created_at` DATETIME(6) NOT NULL COMMENT 'dse:meta=cdc_created_at',
    `__src` VARCHAR(16) NOT NULL COMMENT 'dse:meta=src',
    `__epoch` INT NOT NULL COMMENT 'dse:meta=epoch',
    `__seq` LARGEINT NOT NULL COMMENT 'dse:meta=seq',
    `__batch_id` BIGINT NOT NULL COMMENT 'dse:meta=batch_id',
    `__split_id` BIGINT NULL COMMENT 'dse:meta=split_id',
    `__job_id` BIGINT NOT NULL COMMENT 'dse:meta=job_id',
    `__worker` VARCHAR(64) NOT NULL COMMENT 'dse:meta=worker',
    `__label` VARCHAR(128) NOT NULL COMMENT 'dse:meta=label',
    `__log_id` BIGINT NOT NULL COMMENT 'dse:meta=log_id',
    `__extracted_at` DATETIME(6) NOT NULL COMMENT 'dse:meta=extracted_at',
    `__ingested_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'dse:meta=ingested_at',
    `json_payload` VARIANT NOT NULL COMMENT 'dse:meta=json_payload'
)
DUPLICATE KEY(`__cdc_date`, `__serial_id`)
PARTITION BY RANGE(`__cdc_date`) ()
DISTRIBUTED BY HASH(`__serial_id`) BUCKETS AUTO
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.time_zone" = "UTC",
    "dynamic_partition.start" = "-30",
    "dynamic_partition.end" = "3",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.create_history_partition" = "true"
);

CREATE TABLE IF NOT EXISTS `raw`.`mfg__lot` (
    `LOT_ID` VARCHAR(192) NOT NULL,
    `STEP_NO` INT NOT NULL,
    `QTY` DECIMAL(18,3) NOT NULL,
    `NOTE` STRING NULL,
    `UPDATED_AT` DATETIME(6) NOT NULL,
    `ROW_VERSION` BIGINT NOT NULL,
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
UNIQUE KEY(`LOT_ID`, `STEP_NO`)
DISTRIBUTED BY HASH(`LOT_ID`, `STEP_NO`) BUCKETS AUTO
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "__seq"
);

CREATE VIEW IF NOT EXISTS `raw_v`.`mfg__lot` AS SELECT `LOT_ID`, `STEP_NO`, `QTY`, `NOTE`, `UPDATED_AT`, `ROW_VERSION` FROM `raw`.`mfg__lot` WHERE `__is_deleted` = 0
