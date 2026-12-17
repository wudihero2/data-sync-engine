CREATE SEQUENCE IF NOT EXISTS dse_fence;
CREATE TABLE IF NOT EXISTS dse_lease(key text PRIMARY KEY, owner text NOT NULL, token bigint NOT NULL, expires timestamptz NOT NULL);
CREATE TABLE IF NOT EXISTS dse_work(id text PRIMARY KEY, split jsonb NOT NULL, est_rows numeric(20,0) NOT NULL, done boolean NOT NULL DEFAULT false);
CREATE INDEX IF NOT EXISTS dse_work_pending ON dse_work(est_rows DESC,id) WHERE NOT done;
CREATE TABLE IF NOT EXISTS dse_fire(schedule_id text NOT NULL, fire_at timestamptz NOT NULL, PRIMARY KEY(schedule_id,fire_at));
CREATE TABLE IF NOT EXISTS dse_scope(scope text PRIMARY KEY, slots bigint NOT NULL);
CREATE TABLE IF NOT EXISTS dse_config(key text PRIMARY KEY, version bigint NOT NULL, value jsonb NOT NULL);
CREATE TABLE IF NOT EXISTS dse_config_version(singleton boolean PRIMARY KEY DEFAULT true CHECK(singleton),version bigint NOT NULL);
INSERT INTO dse_config_version VALUES(true,0) ON CONFLICT DO NOTHING;
CREATE TABLE IF NOT EXISTS dse_worker(
    id text PRIMARY KEY,
    host text NOT NULL,
    version text NOT NULL,
    capabilities jsonb NOT NULL DEFAULT '[]'::jsonb,
    started_at timestamptz NOT NULL DEFAULT now(),
    heartbeat_at timestamptz NOT NULL DEFAULT now(),
    expires_at timestamptz NOT NULL
);
CREATE INDEX IF NOT EXISTS dse_worker_expires ON dse_worker(expires_at);
CREATE TABLE IF NOT EXISTS dse_meta_column_revision(
    table_name text NOT NULL,
    version bigint NOT NULL,
    names jsonb NOT NULL,
    changed_by text NOT NULL,
    changed_at_ms bigint NOT NULL,
    reason text,
    PRIMARY KEY(table_name, version)
);
CREATE OR REPLACE FUNCTION dse_meta_rev_forbid_mutation() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'dse_meta_column_revision is append-only; % is not permitted', TG_OP;
END;
$$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS dse_meta_rev_append_only ON dse_meta_column_revision;
CREATE TRIGGER dse_meta_rev_append_only
    BEFORE UPDATE OR DELETE ON dse_meta_column_revision
    FOR EACH ROW EXECUTE FUNCTION dse_meta_rev_forbid_mutation();
