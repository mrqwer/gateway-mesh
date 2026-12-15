ALTER TABLE wallet_transactions DROP CONSTRAINT IF EXISTS wallet_transactions_type_check;
ALTER TABLE wallet_transactions ADD CONSTRAINT wallet_transactions_type_check
    CHECK (type IN ('deposit', 'withdraw', 'transfer_out', 'transfer_in', 'exchange_out', 'exchange_in'));
