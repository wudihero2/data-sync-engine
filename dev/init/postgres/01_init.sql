-- PostgreSQL 18 initialization for doris-sync-engine local dev/test environment.
-- The official postgres:18 image creates database $POSTGRES_DB (dse) and role $POSTGRES_USER (dse).
-- Enforce UTC session timezone to match doris-sync-engine's timestamptz metadata conventions.

ALTER DATABASE dse SET timezone TO 'UTC';
GRANT ALL ON SCHEMA public TO dse;
