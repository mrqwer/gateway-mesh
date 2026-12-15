-- A quote is executed at most once. from/to_wallet_id are set when an
-- execution claims it (before money moves), transaction_id once it moved.
CREATE TABLE IF NOT EXISTS quotes (
    id               UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id          UUID NOT NULL,
    from_currency    TEXT NOT NULL,
    to_currency      TEXT NOT NULL,
    amount_out_cents BIGINT NOT NULL CHECK (amount_out_cents > 0),
    amount_in_cents  BIGINT NOT NULL CHECK (amount_in_cents > 0),
    rate             TEXT NOT NULL,
    expires_at       TIMESTAMPTZ NOT NULL,
    from_wallet_id   UUID,
    to_wallet_id     UUID,
    transaction_id   TEXT,
    executed_at      TIMESTAMPTZ,
    created_at       TIMESTAMPTZ NOT NULL DEFAULT now()
);
