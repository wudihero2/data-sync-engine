CREATE TABLE IF NOT EXISTS `log`.`mfg__lot` (
    `__cdc_date` DATE NOT NULL COMMENT 'dse:meta=cdc_date',
    `chg_serial` BIGINT NOT NULL COMMENT 'dse:meta=serial_id',
    `chg_op` CHAR(1) NOT NULL COMMENT 'dse:meta=op',
    `chg_at` DATETIME(6) NOT NULL COMMENT 'dse:meta=cdc_created_at',
    `chg_src` VARCHAR(16) NOT NULL COMMENT 'dse:meta=src',
    `chg_epoch` INT NOT NULL COMMENT 'dse:meta=epoch',
    `chg_seq` LARGEINT NOT NULL COMMENT 'dse:meta=seq',
    `chg_batch` BIGINT NOT NULL COMMENT 'dse:meta=batch_id',
    `__split_id` BIGINT NULL COMMENT 'dse:meta=split_id',
    `__job_id` BIGINT NOT NULL COMMENT 'dse:meta=job_id',
    `__worker` VARCHAR(64) NOT NULL COMMENT 'dse:meta=worker',
    `chg_label` VARCHAR(128) NOT NULL COMMENT 'dse:meta=label',
    `chg_log_id` BIGINT NOT NULL COMMENT 'dse:meta=log_id',
    `__extracted_at` DATETIME(6) NOT NULL COMMENT 'dse:meta=extracted_at',
    `__ingested_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'dse:meta=ingested_at',
    `json_payload` VARIANT NOT NULL COMMENT 'dse:meta=json_payload'
)
DUPLICATE KEY(`__cdc_date`, `chg_serial`)
PARTITION BY RANGE(`__cdc_date`) ()
DISTRIBUTED BY HASH(`chg_serial`) BUCKETS 4
PROPERTIES (
    "dynamic_partition.enable" = "true",
    "dynamic_partition.time_unit" = "DAY",
    "dynamic_partition.time_zone" = "UTC",
    "dynamic_partition.start" = "-7",
    "dynamic_partition.end" = "2",
    "dynamic_partition.prefix" = "p",
    "dynamic_partition.create_history_partition" = "true",
    "dynamic_partition.buckets" = "4",
    "replication_num" = "1",
    "dynamic_partition.replication_num" = "1"
);

CREATE TABLE IF NOT EXISTS `raw`.`mfg__lot` (
    `LOT_ID` VARCHAR(192) NOT NULL,
    `STEP_NO` INT NOT NULL,
    `QTY` DECIMAL(18,3) NOT NULL,
    `NOTE` STRING NULL,
    `UPDATED_AT` DATETIME(6) NOT NULL,
    `ROW_VERSION` BIGINT NOT NULL,
    `chg_serial` BIGINT NULL COMMENT 'dse:meta=serial_id',
    `chg_op` CHAR(1) NULL COMMENT 'dse:meta=op',
    `chg_at` DATETIME(6) NULL COMMENT 'dse:meta=cdc_created_at',
    `chg_src` VARCHAR(16) NOT NULL COMMENT 'dse:meta=src',
    `chg_epoch` INT NOT NULL COMMENT 'dse:meta=epoch',
    `chg_log_id` BIGINT NULL COMMENT 'dse:meta=log_id',
    `chg_batch` BIGINT NULL COMMENT 'dse:meta=batch_id',
    `__ingested_at` DATETIME(6) NULL COMMENT 'dse:meta=ingested_at',
    `chg_seq` LARGEINT NOT NULL COMMENT 'dse:meta=seq',
    `__mode` VARCHAR(16) NOT NULL COMMENT 'dse:meta=mode',
    `__job_id` BIGINT NOT NULL COMMENT 'dse:meta=job_id',
    `__split_id` BIGINT NULL COMMENT 'dse:meta=split_id',
    `__worker` VARCHAR(64) NOT NULL COMMENT 'dse:meta=worker',
    `__extracted_at` DATETIME(6) NOT NULL COMMENT 'dse:meta=extracted_at',
    `chg_deleted` TINYINT NOT NULL DEFAULT "0" COMMENT 'dse:meta=is_deleted',
    `__deleted_at` DATETIME(6) NULL COMMENT 'dse:meta=deleted_at',
    `__write_id` BIGINT NOT NULL COMMENT 'dse:meta=write_id',
    `__written_at` DATETIME(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6) COMMENT 'dse:meta=written_at'
)
UNIQUE KEY(`LOT_ID`, `STEP_NO`)
DISTRIBUTED BY HASH(`LOT_ID`, `STEP_NO`) BUCKETS 4
PROPERTIES (
    "enable_unique_key_merge_on_write" = "true",
    "function_column.sequence_col" = "chg_seq",
    "replication_num" = "1"
);

CREATE VIEW IF NOT EXISTS `raw_v`.`mfg__lot` AS SELECT `LOT_ID`, `STEP_NO`, `QTY`, `NOTE`, `UPDATED_AT`, `ROW_VERSION` FROM `raw`.`mfg__lot` WHERE `chg_deleted` = 0
