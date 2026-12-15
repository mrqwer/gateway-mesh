-- Source of truth for the blocklist. Velocity and daily counters live in
-- Redis (short-lived by nature); who is blocked must survive anything.
CREATE TABLE IF NOT EXISTS blocked_users (
    user_id UUID PRIMARY KEY,
    reason TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- Every denial, for support ("why was my payment declined?") and for
-- tuning the rules. Approvals are not stored: the wallet ledger already
-- records every movement that went through.
CREATE TABLE IF NOT EXISTS risk_decisions (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    wallet_id UUID NOT NULL,
    operation TEXT NOT NULL,
    amount_cents BIGINT NOT NULL,
    reason TEXT NOT NULL,
    idempotency_key TEXT NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

-- A retried denied operation must not produce a second decision/event.
CREATE UNIQUE INDEX IF NOT EXISTS idx_risk_decisions_idem
    ON risk_decisions (user_id, idempotency_key);

CREATE INDEX IF NOT EXISTS idx_risk_decisions_user_time
    ON risk_decisions (user_id, created_at DESC);

-- Transactional outbox (pkg/outbox) for risk.transaction_denied events.
CREATE TABLE IF NOT EXISTS outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    payload BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
