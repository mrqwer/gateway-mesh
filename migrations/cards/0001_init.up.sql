CREATE TABLE IF NOT EXISTS cards (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    wallet_id UUID NOT NULL,
    currency TEXT NOT NULL,
    last4 TEXT NOT NULL,
    token TEXT NOT NULL UNIQUE,
    status TEXT NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'frozen')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_cards_user ON cards (user_id);

-- One row per network authorization, keyed by the network's id so a
-- retried authorization gets the same decision instead of a second hold.
CREATE TABLE IF NOT EXISTS authorizations (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    network_id TEXT NOT NULL UNIQUE,
    card_id UUID REFERENCES cards(id),
    amount_cents BIGINT NOT NULL,
    captured_cents BIGINT NOT NULL DEFAULT 0,
    currency TEXT NOT NULL,
    merchant TEXT NOT NULL,
    mcc TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('approved', 'declined', 'captured', 'reversed')),
    decline_reason TEXT,
    hold_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_authorizations_card ON authorizations (card_id, created_at DESC);

CREATE TABLE IF NOT EXISTS outbox (
    id BIGSERIAL PRIMARY KEY,
    aggregate_id TEXT NOT NULL,
    payload BYTEA NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
