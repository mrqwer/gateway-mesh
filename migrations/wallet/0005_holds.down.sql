DROP TRIGGER IF EXISTS wallets_no_overdraft ON wallets;
DROP FUNCTION IF EXISTS wallets_no_overdraft();
ALTER TABLE wallets ADD CONSTRAINT wallets_balance_cents_check CHECK (balance_cents >= 0);
DROP TABLE IF EXISTS holds;
ALTER TABLE wallets DROP COLUMN IF EXISTS held_cents;
