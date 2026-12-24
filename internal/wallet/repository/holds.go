package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
)

var (
	ErrHoldNotFound = errors.New("hold not found")
	ErrHoldCaptured = errors.New("hold already captured")
)

type Hold struct {
	ID            string
	WalletID      string
	AmountCents   int64
	CapturedCents int64
	Status        string
	ExpiresAt     time.Time
}

const holdColumns = `id, wallet_id, amount_cents, captured_cents, status, expires_at`

func scanHold(row pgx.Row) (Hold, error) {
	var h Hold
	err := row.Scan(&h.ID, &h.WalletID, &h.AmountCents, &h.CapturedCents, &h.Status, &h.ExpiresAt)
	if errors.Is(err, pgx.ErrNoRows) {
		return Hold{}, ErrHoldNotFound
	}
	return h, err
}

// CreateHold reserves amountCents of the wallet's available balance until
// expiresAt. Idempotent per (wallet, key): a retried authorization returns
// the same hold.
// CreateHold reserves money. id is chosen by the caller (it carries the
// shard); empty lets the database pick one.
func (r *WalletRepository) CreateHold(ctx context.Context, id, walletID string, amountCents int64, idemKey string, expiresAt time.Time) (Hold, error) {
	return inTx(ctx, r, func(tx pgx.Tx) (Hold, error) {
		var balance, held int64
		err := tx.QueryRow(ctx, `SELECT balance_cents, held_cents FROM wallets WHERE id = $1 FOR UPDATE`, walletID).Scan(&balance, &held)
		if errors.Is(err, pgx.ErrNoRows) {
			return Hold{}, ErrNotFound
		}
		if err != nil {
			return Hold{}, fmt.Errorf("lock wallet: %w", err)
		}
		existing, err := scanHold(tx.QueryRow(ctx, `SELECT `+holdColumns+` FROM holds WHERE wallet_id = $1 AND idempotency_key = $2`, walletID, idemKey))
		if err == nil {
			if existing.AmountCents != amountCents {
				return Hold{}, fmt.Errorf("%w (was a hold of %d)", ErrIdempotencyReuse, existing.AmountCents)
			}
			return existing, nil
		}
		if !errors.Is(err, ErrHoldNotFound) {
			return Hold{}, err
		}
		if balance-held < amountCents {
			return Hold{}, ErrInsufficientFunds
		}
		h, err := scanHold(tx.QueryRow(ctx,
			`INSERT INTO holds (id, wallet_id, amount_cents, status, idempotency_key, expires_at)
			 VALUES (coalesce(nullif($5, '')::uuid, gen_random_uuid()), $1, $2, 'pending', $3, $4) RETURNING `+holdColumns,
			walletID, amountCents, idemKey, expiresAt, id))
		if err != nil {
			return Hold{}, fmt.Errorf("insert hold: %w", err)
		}
		_, err = tx.Exec(ctx, `UPDATE wallets SET held_cents = held_cents + $1 WHERE id = $2`, amountCents, walletID)
		return h, err
	})
}

// lockHold locks the hold's wallet, then the hold - the same order as every
// other path, so capture, release and expiry cannot deadlock each other.
func lockHold(ctx context.Context, tx pgx.Tx, holdID string) (Hold, error) {
	var walletID string
	err := tx.QueryRow(ctx, `SELECT wallet_id FROM holds WHERE id = $1`, holdID).Scan(&walletID)
	if errors.Is(err, pgx.ErrNoRows) {
		return Hold{}, ErrHoldNotFound
	}
	if err != nil {
		return Hold{}, err
	}
	if _, err := tx.Exec(ctx, `SELECT 1 FROM wallets WHERE id = $1 FOR UPDATE`, walletID); err != nil {
		return Hold{}, fmt.Errorf("lock wallet: %w", err)
	}
	return scanHold(tx.QueryRow(ctx, `SELECT `+holdColumns+` FROM holds WHERE id = $1 FOR UPDATE`, holdID))
}

// endHold moves a pending hold to a final status and gives its amount back
// to the available balance. No-op for a hold that is already final.
func endHold(ctx context.Context, tx pgx.Tx, h Hold, status string, captured int64) error {
	if h.Status == "pending" {
		if _, err := tx.Exec(ctx, `UPDATE wallets SET held_cents = held_cents - $1 WHERE id = $2`, h.AmountCents, h.WalletID); err != nil {
			return err
		}
	}
	_, err := tx.Exec(ctx, `UPDATE holds SET status = $1, captured_cents = $2, updated_at = now() WHERE id = $3`, status, captured, h.ID)
	return err
}

// CaptureHold settles a hold: amountCents (may differ from the hold - tips,
// fuel, partial shipment) leaves the wallet for system:card_settlement.
// Card networks require the issuer to honor a capture even after the hold
// expired or was released and the money was spent; then the wallet goes
// negative (forced capture) and the customer owes the difference.
// Idempotent: capturing again returns the same transaction.
func (r *WalletRepository) CaptureHold(ctx context.Context, holdID string, amountCents int64) (Transaction, bool, error) {
	key := "card-capture:" + holdID
	var forced bool
	t, err := inTx(ctx, r, func(tx pgx.Tx) (Transaction, error) {
		h, err := lockHold(ctx, tx, holdID)
		if err != nil {
			return Transaction{}, err
		}
		if h.Status == "captured" {
			t, ok, err := findExistingTx(ctx, tx, h.WalletID, key, "card_capture", amountCents)
			if err == nil && !ok {
				err = ErrHoldCaptured
			}
			return t, err
		}
		if err := endHold(ctx, tx, h, "captured", amountCents); err != nil {
			return Transaction{}, err
		}
		var balance, held int64
		var currency string
		if err := tx.QueryRow(ctx, `SELECT balance_cents, held_cents, currency FROM wallets WHERE id = $1`, h.WalletID).Scan(&balance, &held, &currency); err != nil {
			return Transaction{}, err
		}
		newBalance := balance - amountCents
		if forced = newBalance < held; forced {
			if _, err := tx.Exec(ctx, `SET LOCAL wallet.forced_capture = 'on'`); err != nil {
				return Transaction{}, err
			}
		}
		if _, err := tx.Exec(ctx, `UPDATE wallets SET balance_cents = $1 WHERE id = $2`, newBalance, h.WalletID); err != nil {
			return Transaction{}, fmt.Errorf("update balance: %w", err)
		}
		rec, err := insertLedgerRow(ctx, tx, h.WalletID, "card_capture", amountCents, newBalance, nil, key)
		if err != nil {
			return Transaction{}, err
		}
		if err := postJournal(ctx, tx, rec.ID, currency,
			entry{walletAccount(h.WalletID), -amountCents}, entry{counterAccount(key, currency), amountCents}); err != nil {
			return Transaction{}, err
		}
		return rec, enqueueTxEvent(ctx, tx, rec)
	})
	return t, forced, err
}

// ReleaseHold voids a pending hold (merchant reversal). Releasing a hold
// that already ended is a no-op; a captured one cannot be released.
func (r *WalletRepository) ReleaseHold(ctx context.Context, holdID string) (Hold, error) {
	return inTx(ctx, r, func(tx pgx.Tx) (Hold, error) {
		h, err := lockHold(ctx, tx, holdID)
		if err != nil {
			return Hold{}, err
		}
		switch h.Status {
		case "captured":
			return h, ErrHoldCaptured
		case "pending":
			if err := endHold(ctx, tx, h, "released", 0); err != nil {
				return Hold{}, err
			}
			h.Status = "released"
		}
		return h, nil
	})
}

// ExpireHolds ends up to limit pending holds past their expiry and returns
// how many it expired. Replicas can run it concurrently: each hold is
// re-checked under its own locks.
func (r *WalletRepository) ExpireHolds(ctx context.Context, limit int) (int, error) {
	rows, _ := r.pool.Query(ctx, `SELECT id FROM holds WHERE status = 'pending' AND expires_at < now() ORDER BY expires_at LIMIT $1`, limit)
	ids, err := pgx.CollectRows(rows, pgx.RowTo[string])
	if err != nil {
		return 0, err
	}
	n := 0
	for _, id := range ids {
		expired, err := inTx(ctx, r, func(tx pgx.Tx) (bool, error) {
			h, err := lockHold(ctx, tx, id)
			if err != nil || h.Status != "pending" || h.ExpiresAt.After(time.Now()) {
				return false, err
			}
			return true, endHold(ctx, tx, h, "expired", 0)
		})
		if err != nil {
			return n, err
		}
		if expired {
			n++
		}
	}
	return n, nil
}

func inTx[T any](ctx context.Context, r *WalletRepository, fn func(pgx.Tx) (T, error)) (T, error) {
	var out T
	err := pgx.BeginFunc(ctx, r.pool, func(tx pgx.Tx) error {
		var err error
		out, err = fn(tx)
		return err
	})
	return out, err
}
