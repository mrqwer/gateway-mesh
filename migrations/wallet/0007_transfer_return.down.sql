ALTER TABLE outgoing_transfers DROP COLUMN IF EXISTS failure_reason;
ALTER TABLE outgoing_transfers DROP CONSTRAINT IF EXISTS outgoing_transfers_status_check;
ALTER TABLE outgoing_transfers ADD CONSTRAINT outgoing_transfers_status_check
    CHECK (status IN ('pending', 'delivered'));
