CREATE TABLE IF NOT EXISTS dse_checkpoint (
    table_name text PRIMARY KEY,
    token numeric(20,0) NOT NULL,
    state jsonb NOT NULL
);
