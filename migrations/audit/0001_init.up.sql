-- record is the event envelope as text, byte-for-byte what was hashed
-- (jsonb would normalize it and break verification).
-- hash = sha256(previous record's hash || record), hex.
CREATE TABLE IF NOT EXISTS audit_log (
    seq    BIGSERIAL PRIMARY KEY,
    record TEXT NOT NULL,
    hash   TEXT NOT NULL
);

-- At-least-once delivery: a redelivered event must not be appended twice.
CREATE UNIQUE INDEX IF NOT EXISTS audit_log_event_id ON audit_log (((record::jsonb) ->> 'id'));
CREATE INDEX IF NOT EXISTS audit_log_aggregate ON audit_log (((record::jsonb) ->> 'aggregate_id'), seq DESC);

-- Append-only, also for the application's own role.
CREATE OR REPLACE FUNCTION audit_log_append_only() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    RAISE EXCEPTION 'audit_log is append-only';
END $$;
DROP TRIGGER IF EXISTS audit_log_append_only ON audit_log;
CREATE TRIGGER audit_log_append_only BEFORE UPDATE OR DELETE OR TRUNCATE ON audit_log
    FOR EACH STATEMENT EXECUTE FUNCTION audit_log_append_only();
