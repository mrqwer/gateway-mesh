CREATE TABLE IF NOT EXISTS invoices (
    id UUID PRIMARY KEY DEFAULT gen_random_uuid(),
    user_id UUID NOT NULL,
    amount_cents BIGINT NOT NULL CHECK (amount_cents > 0),
    currency TEXT NOT NULL DEFAULT 'USD',
    description TEXT NOT NULL DEFAULT '',
    status TEXT NOT NULL DEFAULT 'open' CHECK (status IN ('open', 'paid', 'failed', 'cancelled')),
    wallet_transaction_id UUID,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    paid_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS idx_invoices_user_time ON invoices (user_id, created_at DESC);

-- Note on PayInvoice idempotency: no separate "payment attempts" table is
-- needed. Two layers already make retries safe: (1) marking an invoice
-- paid is a guarded `status='open' -> 'paid'` UPDATE, so replaying
-- PayInvoice on an already-paid invoice is a no-op; (2) the debit itself
-- carries the caller-supplied idempotency_key into wallet-service's own
-- ledger, so even a retry that races ahead of step (1) (crash after debit,
-- before marking paid) cannot double-charge - wallet-service returns the
-- original ledger entry instead of applying a second withdrawal.
