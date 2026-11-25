package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var (
	ErrNotFound = errors.New("invoice not found")
	ErrNotOpen  = errors.New("invoice is not open")
)

type Invoice struct {
	ID                  string
	UserID              string
	AmountCents         int64
	Currency            string
	Description         string
	Status              string
	WalletTransactionID *string
	CreatedAt           time.Time
	PaidAt              *time.Time
}

type BillingRepository struct {
	pool *pgxpool.Pool
}

func NewBillingRepository(pool *pgxpool.Pool) *BillingRepository {
	return &BillingRepository{pool: pool}
}

func (r *BillingRepository) CreateInvoice(ctx context.Context, userID string, amountCents int64, currency, description string) (Invoice, error) {
	return r.scanOne(ctx,
		`INSERT INTO invoices (user_id, amount_cents, currency, description)
		 VALUES ($1, $2, $3, $4)
		 RETURNING id, user_id, amount_cents, currency, description, status, wallet_transaction_id, created_at, paid_at`,
		userID, amountCents, currency, description,
	)
}

func (r *BillingRepository) GetInvoice(ctx context.Context, id string) (Invoice, error) {
	return r.scanOne(ctx,
		`SELECT id, user_id, amount_cents, currency, description, status, wallet_transaction_id, created_at, paid_at
		 FROM invoices WHERE id = $1`,
		id,
	)
}

func (r *BillingRepository) ListInvoices(ctx context.Context, userID string) ([]Invoice, error) {
	query := `SELECT id, user_id, amount_cents, currency, description, status, wallet_transaction_id, created_at, paid_at
	          FROM invoices`
	var rows pgx.Rows
	var err error
	if userID != "" {
		rows, err = r.pool.Query(ctx, query+` WHERE user_id = $1 ORDER BY created_at DESC LIMIT 200`, userID)
	} else {
		rows, err = r.pool.Query(ctx, query+` ORDER BY created_at DESC LIMIT 200`)
	}
	if err != nil {
		return nil, fmt.Errorf("list invoices: %w", err)
	}
	defer rows.Close()

	var invoices []Invoice
	for rows.Next() {
		inv, err := scanInvoice(rows)
		if err != nil {
			return nil, err
		}
		invoices = append(invoices, inv)
	}
	return invoices, rows.Err()
}

// MarkPaid is the guarded state transition that makes PayInvoice's
// orchestration idempotent: it only succeeds once, from status 'open'. A
// retried PayInvoice call that reaches this after a prior attempt already
// succeeded gets ErrNotOpen back and the caller (service layer) treats
// that as "already done", not as a failure.
func (r *BillingRepository) MarkPaid(ctx context.Context, invoiceID, walletTransactionID string) (Invoice, error) {
	rows, err := r.pool.Query(ctx,
		`UPDATE invoices SET status = 'paid', wallet_transaction_id = $1, paid_at = now()
		 WHERE id = $2 AND status = 'open'
		 RETURNING id, user_id, amount_cents, currency, description, status, wallet_transaction_id, created_at, paid_at`,
		walletTransactionID, invoiceID,
	)
	if err != nil {
		return Invoice{}, fmt.Errorf("mark invoice paid: %w", err)
	}
	defer rows.Close()

	if !rows.Next() {
		// Distinguish "doesn't exist" from "exists but not open" for a
		// clearer error to the caller.
		if _, err := r.GetInvoice(ctx, invoiceID); err != nil {
			return Invoice{}, err
		}
		return Invoice{}, ErrNotOpen
	}
	return scanInvoice(rows)
}

func (r *BillingRepository) scanOne(ctx context.Context, query string, args ...any) (Invoice, error) {
	var inv Invoice
	err := r.pool.QueryRow(ctx, query, args...).Scan(
		&inv.ID, &inv.UserID, &inv.AmountCents, &inv.Currency, &inv.Description,
		&inv.Status, &inv.WalletTransactionID, &inv.CreatedAt, &inv.PaidAt,
	)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Invoice{}, ErrNotFound
		}
		return Invoice{}, fmt.Errorf("query invoice: %w", err)
	}
	return inv, nil
}

func scanInvoice(rows pgx.Rows) (Invoice, error) {
	var inv Invoice
	err := rows.Scan(&inv.ID, &inv.UserID, &inv.AmountCents, &inv.Currency, &inv.Description,
		&inv.Status, &inv.WalletTransactionID, &inv.CreatedAt, &inv.PaidAt)
	if err != nil {
		return Invoice{}, fmt.Errorf("scan invoice: %w", err)
	}
	return inv, nil
}
