-- Per-holder write sequence (see PgStateStore): a delayed write of the same holder (equal
-- token, older sequence) must not overwrite a newer checkpoint. Rows written before this column
-- existed read as sequence 0, so any later write of the same token still wins.
ALTER TABLE dse_checkpoint ADD COLUMN IF NOT EXISTS write_seq bigint NOT NULL DEFAULT 0;
