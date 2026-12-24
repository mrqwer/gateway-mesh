-- Transfers to a wallet on another shard (another database). The debit
-- and this row commit together on the sender's shard, the money parked in
-- system:transit; a delivery loop then credits the receiver's shard
-- (idempotent by transfer id) and marks the row delivered. Until then the
-- transfer is in flight, and recon checks that transit balances equal
-- exactly the in-flight amounts.
CREATE TABLE IF NOT EXISTS outgoing_transfers (
    id UUID PRIMARY KEY,               -- the sender's transfer_out ledger row
    from_wallet_id UUID NOT NULL REFERENCES wallets(id),
    to_wallet_id UUID NOT NULL,        -- lives on another shard: no FK
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    currency TEXT NOT NULL,
    status TEXT NOT NULL DEFAULT 'pending' CHECK (status IN ('pending', 'delivered')),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
);
CREATE INDEX IF NOT EXISTS idx_outgoing_transfers_pending ON outgoing_transfers (created_at) WHERE status = 'pending';
