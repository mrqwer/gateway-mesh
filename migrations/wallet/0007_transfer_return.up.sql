-- A cross-shard transfer the receiver's shard can never accept (wallet
-- gone, currency changed) goes back to the sender instead of retrying
-- forever: 'returned', credited on the sender's shard from
-- system:transit under the key transit-return:<id>.
ALTER TABLE outgoing_transfers DROP CONSTRAINT IF EXISTS outgoing_transfers_status_check;
ALTER TABLE outgoing_transfers ADD CONSTRAINT outgoing_transfers_status_check
    CHECK (status IN ('pending', 'delivered', 'returned'));
ALTER TABLE outgoing_transfers ADD COLUMN IF NOT EXISTS failure_reason TEXT;
