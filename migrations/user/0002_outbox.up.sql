-- Transactional outbox (pkg/outbox): events are inserted in the same DB
-- transaction as the state change they describe, then relayed to Kafka and
-- deleted. Rows only live here until relayed, so the table stays small.
CREATE TABLE IF NOT EXISTS outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    payload BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
