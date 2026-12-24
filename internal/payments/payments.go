// Package payments implements card top-ups through an external PSP as a
// saga: pending -> captured (PSP took the money) -> completed (wallet
// credited), or pending -> failed. Every transition is a conditional
// UPDATE on the current status and the wallet deposit is idempotent per
// payment, so webhooks, their duplicates, the reconciler and several
// replicas can all race on one payment safely.
package payments

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"github.com/mrqwer/gateway-mesh/pkg/webhooksig"
	"io"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/pkg/events"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	paymentspb "github.com/mrqwer/gateway-mesh/proto/payments"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

const source = "payments-service"

type Payment struct {
	ID, UserID, WalletID string
	AmountCents          int64
	Currency, Status     string
	FailureReason        string
	PSPChargeID          string
	CreatedAt            time.Time
}

const cols = `id, user_id, wallet_id, amount_cents, currency, status,
	coalesce(failure_reason, ''), coalesce(psp_charge_id, ''), created_at`

func scanPayment(row pgx.Row) (Payment, error) {
	var p Payment
	err := row.Scan(&p.ID, &p.UserID, &p.WalletID, &p.AmountCents, &p.Currency, &p.Status,
		&p.FailureReason, &p.PSPChargeID, &p.CreatedAt)
	return p, err
}

type Service struct {
	paymentspb.UnimplementedPaymentsServiceServer
	db     *pgxpool.Pool
	wallet walletpb.WalletServiceClient
	psp    *PSP
	logger *zap.Logger
	// ReconcileAfter: how long a payment may sit unsettled before the
	// reconciler asks the PSP about it instead of waiting for a webhook.
	ReconcileAfter time.Duration
}

func New(db *pgxpool.Pool, wallet walletpb.WalletServiceClient, psp *PSP, logger *zap.Logger) *Service {
	return &Service{db: db, wallet: wallet, psp: psp, logger: logger, ReconcileAfter: 30 * time.Second}
}

func (s *Service) CreateTopUp(ctx context.Context, req *paymentspb.CreateTopUpRequest) (*paymentspb.Payment, error) {
	if req.GetUserId() == "" || req.GetWalletId() == "" || req.GetCurrency() == "" || req.GetCardToken() == "" || req.GetAmountCents() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id, wallet_id, currency, card_token and amount_cents > 0 are required")
	}
	p, err := scanPayment(s.db.QueryRow(ctx,
		`INSERT INTO payments (user_id, wallet_id, amount_cents, currency, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5)
		 ON CONFLICT (user_id, idempotency_key) WHERE idempotency_key <> '' DO NOTHING
		 RETURNING `+cols,
		req.GetUserId(), req.GetWalletId(), req.GetAmountCents(), req.GetCurrency(), req.GetIdempotencyKey()))
	if errors.Is(err, pgx.ErrNoRows) { // retry of an earlier request
		p, err = scanPayment(s.db.QueryRow(ctx,
			`SELECT `+cols+` FROM payments WHERE user_id = $1 AND idempotency_key = $2`,
			req.GetUserId(), req.GetIdempotencyKey()))
	}
	if err != nil {
		return nil, s.internal(err)
	}
	if p.Status != "pending" || p.PSPChargeID != "" {
		return toProto(p), nil
	}

	c, err := s.psp.Charge(ctx, p, req.GetCardToken())
	if err != nil {
		// The PSP may or may not have the charge. The client retries with
		// the same Idempotency-Key (PSP dedupes by payment id); if it never
		// does, the reconciler settles the payment.
		s.logger.Warn("psp charge failed", zap.String("payment_id", p.ID), zap.Error(err))
		return nil, status.Error(codes.Unavailable, "card processor unavailable, retry with the same Idempotency-Key")
	}
	if _, err := s.db.Exec(ctx, `UPDATE payments SET psp_charge_id = $2, updated_at = now() WHERE id = $1`, p.ID, c.ID); err != nil {
		return nil, s.internal(err)
	}
	p.PSPChargeID = c.ID
	return toProto(p), nil
}

// applyOutcome records what the PSP says happened to a payment.
func (s *Service) applyOutcome(ctx context.Context, c Charge) error {
	switch c.Status {
	case "succeeded":
		// An amount the PSP charged that differs from ours is never
		// credited automatically: a human looks at it.
		if _, err := s.db.Exec(ctx,
			`UPDATE payments SET
			   status = CASE WHEN amount_cents = $2 THEN 'captured' ELSE 'review' END,
			   failure_reason = CASE WHEN amount_cents = $2 THEN NULL ELSE 'psp_amount_mismatch' END,
			   updated_at = now()
			 WHERE id = $1 AND status = 'pending'`, c.Reference, c.AmountCents); err != nil {
			return err
		}
		return s.complete(ctx, c.Reference)
	case "failed":
		return s.finish(ctx, c.Reference, "pending", "failed", c.FailureReason, events.TypePaymentFailed)
	default:
		return nil // still pending at the PSP
	}
}

// complete credits the wallet for a captured payment. The deposit's
// idempotency key is the payment id, so a crash between the deposit and
// the status update just repeats a no-op deposit next time.
func (s *Service) complete(ctx context.Context, paymentID string) error {
	p, err := scanPayment(s.db.QueryRow(ctx, `SELECT `+cols+` FROM payments WHERE id = $1`, paymentID))
	if err != nil || p.Status != "captured" {
		return err
	}
	if _, err := s.wallet.Deposit(ctx, &walletpb.DepositRequest{
		WalletId: p.WalletID, AmountCents: p.AmountCents, IdempotencyKey: "payment:" + p.ID,
	}); err != nil {
		return fmt.Errorf("credit wallet: %w", err)
	}
	return s.finish(ctx, p.ID, "captured", "completed", "", events.TypePaymentCompleted)
}

// finish moves a payment from -> to and emits its event in one transaction.
func (s *Service) finish(ctx context.Context, id, from, to, reason, eventType string) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		p, err := scanPayment(tx.QueryRow(ctx,
			`UPDATE payments SET status = $3, failure_reason = nullif($4, ''), updated_at = now()
			 WHERE id = $1 AND status = $2 RETURNING `+cols, id, from, to, reason))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // someone else got there first
		}
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, source, eventType, p.UserID, events.PaymentPayload{
			PaymentID: p.ID, UserID: p.UserID, WalletID: p.WalletID,
			AmountCents: p.AmountCents, Currency: p.Currency, FailureReason: p.FailureReason,
		})
	})
}

// Webhook receives PSP outcome notifications. Non-2xx makes the PSP retry.
func (s *Service) Webhook(secret []byte) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != http.MethodPost {
			w.WriteHeader(http.StatusMethodNotAllowed)
			return
		}
		body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
		if err != nil {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		if err := webhooksig.Verify(secret, r.Header.Get("PSP-Signature"), body, time.Now()); err != nil {
			s.logger.Warn("rejected psp webhook", zap.Error(err))
			w.WriteHeader(http.StatusUnauthorized)
			return
		}
		var c Charge
		if err := json.Unmarshal(body, &c); err != nil || c.Reference == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		apply := s.applyOutcome
		if c.Kind == "payout" {
			apply = s.applyPayoutOutcome
		}
		if err := apply(r.Context(), c); err != nil {
			s.logger.Error("applying psp outcome failed, psp will retry", zap.String("payment_id", c.Reference), zap.Error(err))
			w.WriteHeader(http.StatusServiceUnavailable)
			return
		}
		w.WriteHeader(http.StatusOK)
	}
}

// pspGiveUpAfter: a payment the PSP has never heard of by then is failed.
const pspGiveUpAfter = 5 * time.Minute

// Reconcile settles payments a webhook did not: it finishes captured ones
// whose wallet credit failed and asks the PSP about stale pending ones.
// ponytail: every replica reconciles the same rows; harmless because every
// step is conditional/idempotent, wasteful past a few replicas. Add
// FOR UPDATE SKIP LOCKED batches when that matters.
func (s *Service) Reconcile(ctx context.Context) {
	t := time.NewTicker(5 * time.Second)
	defer t.Stop()
	for {
		select {
		case <-ctx.Done():
			return
		case <-t.C:
		}
		if err := s.reconcileOnce(ctx); err != nil && ctx.Err() == nil {
			s.logger.Warn("reconcile pass failed", zap.Error(err))
		}
	}
}

func (s *Service) reconcileOnce(ctx context.Context) error {
	rows, _ := s.db.Query(ctx,
		`SELECT `+cols+` FROM payments
		 WHERE status IN ('pending', 'captured') AND updated_at < now() - make_interval(secs => $1)
		 ORDER BY updated_at LIMIT 100`, s.ReconcileAfter.Seconds())
	stale, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Payment, error) { return scanPayment(r) })
	if err != nil {
		return err
	}
	for _, p := range stale {
		if err := s.reconcileOne(ctx, p); err != nil {
			s.logger.Warn("reconcile payment failed", zap.String("payment_id", p.ID), zap.Error(err))
		}
	}
	return s.reconcilePayouts(ctx)
}

func (s *Service) reconcileOne(ctx context.Context, p Payment) error {
	if p.Status == "captured" {
		return s.complete(ctx, p.ID)
	}
	c, err := s.psp.Lookup(ctx, "charges", p.ID)
	if errors.Is(err, errNoCharge) {
		if time.Since(p.CreatedAt) > pspGiveUpAfter {
			return s.finish(ctx, p.ID, "pending", "failed", "psp_no_charge", events.TypePaymentFailed)
		}
		return nil
	}
	if err != nil {
		return err
	}
	if c.Status != "pending" {
		s.logger.Info("reconciled payment from psp", zap.String("payment_id", p.ID), zap.String("psp_status", c.Status))
	}
	return s.applyOutcome(ctx, c)
}

func (s *Service) GetPayment(ctx context.Context, req *paymentspb.GetPaymentRequest) (*paymentspb.Payment, error) {
	p, err := scanPayment(s.db.QueryRow(ctx, `SELECT `+cols+` FROM payments WHERE id = $1`, req.GetId()))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "payment not found")
	}
	if err != nil {
		return nil, s.internal(err)
	}
	return toProto(p), nil
}

func (s *Service) ListPayments(ctx context.Context, req *paymentspb.ListPaymentsRequest) (*paymentspb.ListPaymentsResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	limit := req.GetLimit()
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, _ := s.db.Query(ctx, `SELECT `+cols+` FROM payments WHERE user_id = $1 ORDER BY created_at DESC LIMIT $2`, req.GetUserId(), limit)
	ps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*paymentspb.Payment, error) {
		p, err := scanPayment(r)
		return toProto(p), err
	})
	if err != nil {
		return nil, s.internal(err)
	}
	return &paymentspb.ListPaymentsResponse{Payments: ps}, nil
}

func toProto(p Payment) *paymentspb.Payment {
	return &paymentspb.Payment{
		Id: p.ID, UserId: p.UserID, WalletId: p.WalletID, AmountCents: p.AmountCents, Currency: p.Currency,
		Status: p.Status, FailureReason: p.FailureReason, PspChargeId: p.PSPChargeID,
		CreatedAt: p.CreatedAt.Format(time.RFC3339),
	}
}

func (s *Service) internal(err error) error {
	s.logger.Error("payments query failed", zap.Error(err))
	return status.Error(codes.Internal, "internal error")
}
