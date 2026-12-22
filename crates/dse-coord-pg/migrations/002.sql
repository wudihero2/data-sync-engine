ALTER TABLE dse_work ADD COLUMN IF NOT EXISTS failed boolean NOT NULL DEFAULT false;
ALTER TABLE dse_work ADD COLUMN IF NOT EXISTS failure_reason text;
DROP INDEX IF EXISTS dse_work_pending;
CREATE INDEX IF NOT EXISTS dse_work_pending ON dse_work(est_rows DESC, id) WHERE NOT done AND NOT failed;
