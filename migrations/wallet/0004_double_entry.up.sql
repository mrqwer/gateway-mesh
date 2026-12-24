-- Double-entry ledger. Every money movement is a journal of signed entries
-- whose sum is zero in each currency: money never appears or disappears, it
-- only moves between accounts. Customer wallets are accounts
-- 'wallet:<id>'; the other side of a deposit, payout, bill or exchange is a
-- system account 'system:<name>:<CUR>' (psp_clearing, billing_revenue,
-- fx_liquidity, external, opening_balance). Sign: + raises the account's
-- balance as the platform owes it (a wallet's balance is the sum of its
-- entries).
CREATE TABLE IF NOT EXISTS ledger_entries (
    id BIGSERIAL PRIMARY KEY,
    journal_id UUID NOT NULL,
    account TEXT NOT NULL,
    currency TEXT NOT NULL,
    amount_cents BIGINT NOT NULL CHECK (amount_cents <> 0),
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_journal ON ledger_entries (journal_id);
CREATE INDEX IF NOT EXISTS idx_ledger_entries_account ON ledger_entries (account, id);

-- The database itself refuses an unbalanced journal: checked at COMMIT
-- (deferred), after all entries of the journal are in.
CREATE OR REPLACE FUNCTION ledger_journal_balanced() RETURNS trigger AS $$
DECLARE bad TEXT;
BEGIN
    SELECT currency INTO bad FROM ledger_entries WHERE journal_id = NEW.journal_id
     GROUP BY currency HAVING sum(amount_cents) <> 0 LIMIT 1;
    IF bad IS NOT NULL THEN
        RAISE EXCEPTION 'journal % does not balance in %', NEW.journal_id, bad;
    END IF;
    RETURN NULL;
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ledger_journal_balanced ON ledger_entries;
CREATE CONSTRAINT TRIGGER ledger_journal_balanced AFTER INSERT ON ledger_entries
    DEFERRABLE INITIALLY DEFERRED FOR EACH ROW EXECUTE FUNCTION ledger_journal_balanced();

-- Entries are history: corrections are new journals, never edits.
CREATE OR REPLACE FUNCTION ledger_append_only() RETURNS trigger AS $$
BEGIN
    RAISE EXCEPTION 'ledger_entries is append-only: post a correcting journal instead';
END $$ LANGUAGE plpgsql;

DROP TRIGGER IF EXISTS ledger_append_only ON ledger_entries;
CREATE TRIGGER ledger_append_only BEFORE UPDATE OR DELETE ON ledger_entries
    FOR EACH ROW EXECUTE FUNCTION ledger_append_only();

-- Opening balances: what every wallet held when the ledger started, against
-- system:opening_balance - the standard way to start a new ledger without
-- replaying history. Writers are blocked meanwhile so no movement slips
-- between the snapshot and the first double-entry write.
-- ponytail: assumes the old binary is gone when this runs (compose and the
-- k8s rollout replace wallet pods together). A zero-downtime rollout needs
-- expand/contract: ship dual-writing code first, then backfill.
LOCK TABLE wallets IN SHARE MODE;
INSERT INTO ledger_entries (journal_id, account, currency, amount_cents)
SELECT j, a, c, v FROM (
    SELECT gen_random_uuid() AS j, id, currency AS c, balance_cents AS b FROM wallets
    WHERE balance_cents <> 0 AND NOT EXISTS (SELECT 1 FROM ledger_entries)
) w, LATERAL (VALUES ('wallet:' || w.id, w.b), ('system:opening_balance:' || w.c, -w.b)) e(a, v);
