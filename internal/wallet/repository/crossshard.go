package repository

import (
	"context"
	"fmt"

	"github.com/jackc/pgx/v5"
)

// Outgoing is a transfer to a wallet on another shard.
type Outgoing struct {
	ID, FromWalletID, ToWalletID, Currency string
	AmountCents                            int64
}

// SendCrossShard is the sender's half of a transfer to another shard: the
// debit, its journal into system:transit and the outgoing_transfers row
// commit together. The receiver's wallet must already have been checked
// (exists, same currency) by the caller: after this commit the transfer
// only moves forward.
func (r *WalletRepository) SendCrossShard(ctx context.Context, fromWalletID, toWalletID, currency string, amountCents int64, idemKey string) (Transaction, error) {
	return inTx(ctx, r, func(tx pgx.Tx) (Transaction, error) {
		if err := lockForReplay(ctx, tx, idemKey, fromWalletID); err != nil {
			return Transaction{}, err
		}
		if existing, ok, err := findExistingTx(ctx, tx, fromWalletID, idemKey, "transfer_out", amountCents); err != nil || ok {
			return existing, err
		}
		newBalance, fromCurrency, err := lockAndAdjust(ctx, tx, fromWalletID, -amountCents)
		if err != nil {
			return Transaction{}, err
		}
		if fromCurrency != currency {
			return Transaction{}, fmt.Errorf("%w: %s -> %s, convert through /fx first", ErrCurrencyMismatch, fromCurrency, currency)
		}
		rec, err := insertLedgerRow(ctx, tx, fromWalletID, "transfer_out", amountCents, newBalance, &toWalletID, idemKey)
		if err != nil {
			return Transaction{}, err
		}
		if err := postJournal(ctx, tx, rec.ID, currency,
			entry{walletAccount(fromWalletID), -amountCents}, entry{"system:transit:" + currency, amountCents}); err != nil {
			return Transaction{}, err
		}
		if _, err := tx.Exec(ctx,
			`INSERT INTO outgoing_transfers (id, from_wallet_id, to_wallet_id, amount_cents, currency) VALUES ($1, $2, $3, $4, $5)`,
			rec.ID, fromWalletID, toWalletID, amountCents, currency); err != nil {
			return Transaction{}, fmt.Errorf("record outgoing transfer: %w", err)
		}
		return rec, enqueueTxEvent(ctx, tx, rec)
	})
}

// ReceiveCrossShard is the receiver's half: credit from system:transit,
// idempotent by the transfer id, so redelivery is harmless.
func (r *WalletRepository) ReceiveCrossShard(ctx context.Context, o Outgoing) error {
	key := "transit:" + o.ID
	_, err := inTx(ctx, r, func(tx pgx.Tx) (Transaction, error) {
		if err := lockForReplay(ctx, tx, key, o.ToWalletID); err != nil {
			return Transaction{}, err
		}
		if existing, ok, err := findExistingTx(ctx, tx, o.ToWalletID, key, "transfer_in", o.AmountCents); err != nil || ok {
			return existing, err
		}
		newBalance, currency, err := lockAndAdjust(ctx, tx, o.ToWalletID, o.AmountCents)
		if err != nil {
			return Transaction{}, err
		}
		if currency != o.Currency {
			return Transaction{}, fmt.Errorf("%w: transfer in %s to a %s wallet", ErrCurrencyMismatch, o.Currency, currency)
		}
		rec, err := insertLedgerRow(ctx, tx, o.ToWalletID, "transfer_in", o.AmountCents, newBalance, &o.FromWalletID, key)
		if err != nil {
			return Transaction{}, err
		}
		if err := postJournal(ctx, tx, rec.ID, currency,
			entry{"system:transit:" + currency, -o.AmountCents}, entry{walletAccount(o.ToWalletID), o.AmountCents}); err != nil {
			return Transaction{}, err
		}
		return rec, enqueueTxEvent(ctx, tx, rec)
	})
	return err
}

// PendingOutgoing lists transfers not yet credited on their shard.
func (r *WalletRepository) PendingOutgoing(ctx context.Context, limit int) ([]Outgoing, error) {
	rows, _ := r.pool.Query(ctx,
		`SELECT id, from_wallet_id, to_wallet_id, currency, amount_cents FROM outgoing_transfers
		 WHERE status = 'pending' ORDER BY created_at LIMIT $1`, limit)
	return pgx.CollectRows(rows, func(row pgx.CollectableRow) (Outgoing, error) {
		var o Outgoing
		err := row.Scan(&o.ID, &o.FromWalletID, &o.ToWalletID, &o.Currency, &o.AmountCents)
		return o, err
	})
}

func (r *WalletRepository) MarkDelivered(ctx context.Context, id string) error {
	_, err := r.pool.Exec(ctx, `UPDATE outgoing_transfers SET status = 'delivered', delivered_at = now() WHERE id = $1 AND status = 'pending'`, id)
	return err
}

// ReturnCrossShard sends a transfer the receiver's shard refused for good
// back to the sender: credit from system:transit and status 'returned' in
// one transaction on the sender's shard, so it happens at most once and
// never together with a delivery (both need status 'pending').
// delivered_at records when the transfer settled either way.
func (r *WalletRepository) ReturnCrossShard(ctx context.Context, o Outgoing, reason string) error {
	key := "transit-return:" + o.ID
	_, err := inTx(ctx, r, func(tx pgx.Tx) (Transaction, error) {
		if err := lockForReplay(ctx, tx, key, o.FromWalletID); err != nil {
			return Transaction{}, err
		}
		if existing, ok, err := findExistingTx(ctx, tx, o.FromWalletID, key, "transfer_in", o.AmountCents); err != nil || ok {
			return existing, err
		}
		tag, err := tx.Exec(ctx,
			`UPDATE outgoing_transfers SET status = 'returned', delivered_at = now(), failure_reason = $2
			 WHERE id = $1 AND status = 'pending'`, o.ID, reason)
		if err != nil {
			return Transaction{}, fmt.Errorf("mark returned: %w", err)
		}
		if tag.RowsAffected() == 0 {
			return Transaction{}, fmt.Errorf("transfer %s is no longer pending", o.ID)
		}
		newBalance, _, err := lockAndAdjust(ctx, tx, o.FromWalletID, o.AmountCents)
		if err != nil {
			return Transaction{}, err
		}
		rec, err := insertLedgerRow(ctx, tx, o.FromWalletID, "transfer_in", o.AmountCents, newBalance, &o.ToWalletID, key)
		if err != nil {
			return Transaction{}, err
		}
		if err := postJournal(ctx, tx, rec.ID, o.Currency,
			entry{"system:transit:" + o.Currency, -o.AmountCents}, entry{walletAccount(o.FromWalletID), o.AmountCents}); err != nil {
			return Transaction{}, err
		}
		return rec, enqueueTxEvent(ctx, tx, rec)
	})
	return err
}
