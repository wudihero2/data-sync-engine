-- Idempotent console metadata tables for PostgreSQL mode (`dse-server`).
-- Executed under a schema-scoped advisory transaction lock so concurrent pods
-- can start safely without racing DDL.

CREATE TABLE IF NOT EXISTS dse_audit (
    id          bigserial PRIMARY KEY,
    ts          timestamptz NOT NULL DEFAULT now(),
    actor       text NOT NULL,
    role        text NOT NULL,
    action      text NOT NULL,
    target      text NOT NULL,
    before_val  jsonb,
    after_val   jsonb,
    result      text NOT NULL,
    emergency   boolean NOT NULL DEFAULT false,
    reason      text
);
CREATE INDEX IF NOT EXISTS dse_audit_ts_idx ON dse_audit (ts DESC, id DESC);

-- Enforce append-only semantics at the database level (no UPDATE or DELETE).
CREATE OR REPLACE FUNCTION dse_audit_forbid_mutation() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'dse_audit is append-only; % is not permitted', TG_OP;
END;
$$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS dse_audit_append_only ON dse_audit;
CREATE TRIGGER dse_audit_append_only
    BEFORE UPDATE OR DELETE ON dse_audit
    FOR EACH ROW EXECUTE FUNCTION dse_audit_forbid_mutation();

DROP TRIGGER IF EXISTS dse_audit_no_truncate ON dse_audit;
CREATE TRIGGER dse_audit_no_truncate
    BEFORE TRUNCATE ON dse_audit
    FOR EACH STATEMENT EXECUTE FUNCTION dse_audit_forbid_mutation();

CREATE TABLE IF NOT EXISTS dse_approval (
    id              bigserial PRIMARY KEY,
    action          text NOT NULL,
    target_table    text NOT NULL,
    params          jsonb NOT NULL DEFAULT '{}'::jsonb,
    reason          text NOT NULL,
    requested_by    text NOT NULL,
    requested_at    timestamptz NOT NULL DEFAULT now(),
    status          text NOT NULL,
    decided_by      text,
    decided_at      timestamptz,
    decision_note   text,
    emergency       boolean NOT NULL DEFAULT false,
    execution_stub  text
);
CREATE INDEX IF NOT EXISTS dse_approval_status_idx ON dse_approval (status, id DESC);

-- Server-side console sessions (stores SHA-256 token hash only; never plaintext session tokens).
CREATE TABLE IF NOT EXISTS dse_session (
    token_hash  text PRIMARY KEY,
    username    text NOT NULL,
    csrf_token  text NOT NULL,
    expires_at  timestamptz NOT NULL,
    created_at  timestamptz NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS dse_session_user_idx ON dse_session (username);
CREATE INDEX IF NOT EXISTS dse_session_exp_idx ON dse_session (expires_at);

-- Separate API tokens for CLI, CI, and scripts (SHA-256 token hash only; independent TTL).
CREATE TABLE IF NOT EXISTS dse_api_token (
    id           bigserial PRIMARY KEY,
    name         text NOT NULL,
    token_hash   text NOT NULL UNIQUE,
    owner_user   text NOT NULL,
    role         text NOT NULL,
    created_by   text NOT NULL,
    created_at   timestamptz NOT NULL DEFAULT now(),
    expires_at   timestamptz NOT NULL,
    last_used_at timestamptz,
    revoked_at   timestamptz
);
CREATE INDEX IF NOT EXISTS dse_api_token_owner_idx ON dse_api_token (owner_user);
CREATE INDEX IF NOT EXISTS dse_api_token_exp_idx ON dse_api_token (expires_at);
