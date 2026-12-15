// Package repository persists risk-service's durable state: the blocklist
// and the record of every denial. Rolling counters (velocity, daily sums)
// are deliberately not here - see internal/risk/service.
package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrqwer/gateway-mesh/pkg/events"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
)

const eventSource = "risk-service"

type Decision struct {
	ID          string
	UserID      string
	WalletID    string
	Operation   string
	AmountCents int64
	Reason      string
	CreatedAt   time.Time
}

type RiskRepository struct {
	pool *pgxpool.Pool
}

func NewRiskRepository(pool *pgxpool.Pool) *RiskRepository {
	return &RiskRepository{pool: pool}
}

// BlockReason returns the reason userID is blocked, or "" if not blocked.
func (r *RiskRepository) BlockReason(ctx context.Context, userID string) (string, error) {
	var reason string
	err := r.pool.QueryRow(ctx, `SELECT reason FROM blocked_users WHERE user_id = $1`, userID).Scan(&reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", nil
	}
	if err != nil {
		return "", fmt.Errorf("check blocklist: %w", err)
	}
	return reason, nil
}

func (r *RiskRepository) Block(ctx context.Context, userID, reason string) error {
	_, err := r.pool.Exec(ctx,
		`INSERT INTO blocked_users (user_id, reason) VALUES ($1, $2)
		 ON CONFLICT (user_id) DO UPDATE SET reason = EXCLUDED.reason`, userID, reason)
	if err != nil {
		return fmt.Errorf("block user: %w", err)
	}
	return nil
}

func (r *RiskRepository) Unblock(ctx context.Context, userID string) error {
	if _, err := r.pool.Exec(ctx, `DELETE FROM blocked_users WHERE user_id = $1`, userID); err != nil {
		return fmt.Errorf("unblock user: %w", err)
	}
	return nil
}

// RecordDenial stores the denial and queues its event in one transaction.
// A retry of the same operation (same user + idempotency key) returns the
// original decision ID and queues nothing, so the user is notified once.
func (r *RiskRepository) RecordDenial(ctx context.Context, d Decision, idemKey string) (string, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return "", fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var id string
	err = tx.QueryRow(ctx,
		`INSERT INTO risk_decisions (user_id, wallet_id, operation, amount_cents, reason, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (user_id, idempotency_key) DO NOTHING
		 RETURNING id`,
		d.UserID, d.WalletID, d.Operation, d.AmountCents, d.Reason, idemKey,
	).Scan(&id)
	if errors.Is(err, pgx.ErrNoRows) {
		err = r.pool.QueryRow(ctx, `SELECT id FROM risk_decisions WHERE user_id = $1 AND idempotency_key = $2`,
			d.UserID, idemKey).Scan(&id)
		if err != nil {
			return "", fmt.Errorf("load existing decision: %w", err)
		}
		return id, nil
	}
	if err != nil {
		return "", fmt.Errorf("insert decision: %w", err)
	}

	payload := events.RiskDeniedPayload{
		DecisionID: id, UserID: d.UserID, WalletID: d.WalletID,
		Operation: d.Operation, AmountCents: d.AmountCents, Reason: d.Reason,
	}
	if err := outbox.Enqueue(ctx, tx, eventSource, events.TypeRiskDenied, d.UserID, payload); err != nil {
		return "", err
	}
	if err := tx.Commit(ctx); err != nil {
		return "", fmt.Errorf("commit decision: %w", err)
	}
	return id, nil
}

func (r *RiskRepository) ListDecisions(ctx context.Context, userID string, limit int) ([]Decision, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT id, user_id, wallet_id, operation, amount_cents, reason, created_at
		 FROM risk_decisions WHERE user_id = $1 ORDER BY created_at DESC LIMIT $2`, userID, limit)
	if err != nil {
		return nil, fmt.Errorf("list decisions: %w", err)
	}
	defer rows.Close()
	var out []Decision
	for rows.Next() {
		var d Decision
		if err := rows.Scan(&d.ID, &d.UserID, &d.WalletID, &d.Operation, &d.AmountCents, &d.Reason, &d.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan decision: %w", err)
		}
		out = append(out, d)
	}
	return out, rows.Err()
}
