-- Authorization holds (card payments): money reserved for a merchant but
-- not yet moved. available = balance - held. A hold is captured (money
-- moves), released (merchant voided) or expires (merchant never captured).
ALTER TABLE wallets ADD COLUMN IF NOT EXISTS held_cents BIGINT NOT NULL DEFAULT 0 CHECK (held_cents >= 0);

CREATE TABLE IF NOT EXISTS holds (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    wallet_id UUID NOT NULL REFERENCES wallets(id),
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    captured_cents BIGINT NOT NULL DEFAULT 0,
    status TEXT NOT NULL CHECK (status IN ('pending', 'captured', 'released', 'expired')),
    idempotency_key TEXT NOT NULL,
    expires_at TIMESTAMPTZ NOT NULL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    UNIQUE (wallet_id, idempotency_key)
);
CREATE INDEX IF NOT EXISTS idx_holds_expiry ON holds (expires_at) WHERE status = 'pending';

ALTER TABLE wallet_transactions DROP CONSTRAINT IF EXISTS wallet_transactions_type_check;
ALTER TABLE wallet_transactions ADD CONSTRAINT wallet_transactions_type_check
    CHECK (type IN ('deposit', 'withdraw', 'transfer_out', 'transfer_in', 'exchange_out', 'exchange_in', 'card_capture'));

-- A card network's capture must be honored even when the hold expired and
-- the money was spent since (the issuer is liable to the network), so a
-- balance can go negative - but only inside a transaction that says it is
-- a forced capture. Everything else is still refused by the database.
ALTER TABLE wallets DROP CONSTRAINT IF EXISTS wallets_balance_cents_check;
CREATE OR REPLACE FUNCTION wallets_no_overdraft() RETURNS trigger AS $$
BEGIN
    IF NEW.balance_cents < 0 AND NEW.balance_cents < OLD.balance_cents
       AND coalesce(current_setting('wallet.forced_capture', true), '') <> 'on' THEN
        RAISE EXCEPTION 'wallet % would go negative', NEW.id USING ERRCODE = 'check_violation';
    END IF;
    RETURN NEW;
END $$ LANGUAGE plpgsql;
DROP TRIGGER IF EXISTS wallets_no_overdraft ON wallets;
CREATE TRIGGER wallets_no_overdraft BEFORE UPDATE OF balance_cents ON wallets
    FOR EACH ROW EXECUTE FUNCTION wallets_no_overdraft();
