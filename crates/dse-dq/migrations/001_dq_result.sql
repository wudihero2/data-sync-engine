-- Data-quality check results (docs/schema.md section 4.3)
CREATE TABLE IF NOT EXISTS dq_result (
    id              bigserial PRIMARY KEY,
    sync_table_id   bigint,
    check_kind      text NOT NULL,
    ran_at          timestamptz NOT NULL DEFAULT now(),
    status          text NOT NULL,
    at_position     text,
    summary         jsonb,
    detail_ref      text
);

CREATE INDEX IF NOT EXISTS idx_dq_result_table_time
    ON dq_result (sync_table_id, ran_at DESC);
