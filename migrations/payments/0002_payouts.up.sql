-- Payouts: money leaving a wallet to a card/bank account through the PSP.
-- pending -> debited -> completed, pending -> failed (debit refused),
-- debited -> reversing -> failed (PSP failed, wallet refunded).
CREATE TABLE IF NOT EXISTS payouts (
    id              UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id         UUID NOT NULL,
    wallet_id       UUID NOT NULL,
    amount_cents    BIGINT NOT NULL CHECK (amount_cents > 0),
    currency        TEXT NOT NULL,
    destination     TEXT NOT NULL, -- PSP token of the card/account, never raw numbers
    status          TEXT NOT NULL DEFAULT 'pending'
                    CHECK (status IN ('pending', 'debited', 'reversing', 'completed', 'failed')),
    failure_reason  TEXT,
    psp_payout_id   TEXT UNIQUE,
    idempotency_key TEXT NOT NULL DEFAULT '',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE UNIQUE INDEX IF NOT EXISTS payouts_idempotency ON payouts (user_id, idempotency_key) WHERE idempotency_key <> '';
CREATE INDEX IF NOT EXISTS payouts_user ON payouts (user_id, created_at DESC);
CREATE INDEX IF NOT EXISTS payouts_unsettled ON payouts (status, updated_at) WHERE status IN ('pending', 'debited', 'reversing');
