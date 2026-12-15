package payments

import (
	"context"
	"errors"
	"time"

	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/pkg/events"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	paymentspb "github.com/mrqwer/gateway-mesh/proto/payments"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

// Payout moves money out: debit the wallet (risk-checked, as every
// withdraw), then the PSP pays out. A PSP failure after the debit is
// compensated by an idempotent refund deposit - the saga's reverse step.
type Payout struct {
	ID, UserID, WalletID string
	AmountCents          int64
	Currency             string
	Destination          string
	Status               string
	FailureReason        string
	PSPPayoutID          string
	CreatedAt            time.Time
}

const payoutCols = `id, user_id, wallet_id, amount_cents, currency, destination, status,
	coalesce(failure_reason, ''), coalesce(psp_payout_id, ''), created_at`

func scanPayout(row pgx.Row) (Payout, error) {
	var p Payout
	err := row.Scan(&p.ID, &p.UserID, &p.WalletID, &p.AmountCents, &p.Currency, &p.Destination,
		&p.Status, &p.FailureReason, &p.PSPPayoutID, &p.CreatedAt)
	return p, err
}

func (s *Service) CreatePayout(ctx context.Context, req *paymentspb.CreatePayoutRequest) (*paymentspb.Payout, error) {
	if req.GetUserId() == "" || req.GetWalletId() == "" || req.GetCurrency() == "" || req.GetDestination() == "" || req.GetAmountCents() <= 0 {
		return nil, status.Error(codes.InvalidArgument, "user_id, wallet_id, currency, destination and amount_cents > 0 are required")
	}
	po, err := scanPayout(s.db.QueryRow(ctx,
		`INSERT INTO payouts (user_id, wallet_id, amount_cents, currency, destination, idempotency_key)
		 VALUES ($1, $2, $3, $4, $5, $6)
		 ON CONFLICT (user_id, idempotency_key) WHERE idempotency_key <> '' DO NOTHING
		 RETURNING `+payoutCols,
		req.GetUserId(), req.GetWalletId(), req.GetAmountCents(), req.GetCurrency(), req.GetDestination(), req.GetIdempotencyKey()))
	if errors.Is(err, pgx.ErrNoRows) { // retry of an earlier request
		po, err = scanPayout(s.db.QueryRow(ctx,
			`SELECT `+payoutCols+` FROM payouts WHERE user_id = $1 AND idempotency_key = $2`,
			req.GetUserId(), req.GetIdempotencyKey()))
	}
	if err != nil {
		return nil, s.internal(err)
	}
	if err := s.advancePayout(ctx, po); err != nil {
		// Not final: the reconciler keeps driving it. The caller polls.
		s.logger.Warn("payout not advanced yet", zap.String("payout_id", po.ID), zap.Error(err))
	}
	return s.GetPayout(ctx, &paymentspb.GetPayoutRequest{Id: po.ID})
}

// advancePayout drives a pending or debited payout as far as it can go now.
func (s *Service) advancePayout(ctx context.Context, po Payout) error {
	if po.Status == "pending" {
		_, err := s.wallet.Withdraw(ctx, &walletpb.WithdrawRequest{
			WalletId: po.WalletID, AmountCents: po.AmountCents, IdempotencyKey: "payout:" + po.ID,
		})
		if reason, final := debitRefused(err); final {
			return s.finishPayout(ctx, po.ID, "pending", "failed", reason, events.TypePayoutFailed)
		}
		if err != nil {
			return err // unknown outcome: retried with the same key, so never debited twice
		}
		if _, err := s.db.Exec(ctx, `UPDATE payouts SET status = 'debited', updated_at = now() WHERE id = $1 AND status = 'pending'`, po.ID); err != nil {
			return err
		}
		po.Status = "debited"
	}
	if po.Status != "debited" || po.PSPPayoutID != "" {
		return nil
	}
	c, err := s.psp.Payout(ctx, po)
	if err != nil {
		return err
	}
	_, err = s.db.Exec(ctx, `UPDATE payouts SET psp_payout_id = $2, updated_at = now() WHERE id = $1`, po.ID, c.ID)
	return err
}

// debitRefused tells a definite "no" from wallet-service (the payout fails
// without money having moved) from an unknown outcome (retry).
func debitRefused(err error) (reason string, final bool) {
	switch status.Code(err) {
	case codes.FailedPrecondition:
		return "insufficient_funds", true
	case codes.PermissionDenied:
		return "declined_by_risk", true
	case codes.InvalidArgument, codes.NotFound:
		return "invalid_wallet", true
	}
	return "", false
}

func (s *Service) applyPayoutOutcome(ctx context.Context, c Charge) error {
	switch c.Status {
	case "succeeded":
		return s.finishPayout(ctx, c.Reference, "debited", "completed", "", events.TypePayoutCompleted)
	case "failed":
		if _, err := s.db.Exec(ctx,
			`UPDATE payouts SET status = 'reversing', failure_reason = $2, updated_at = now()
			 WHERE id = $1 AND status = 'debited'`, c.Reference, c.FailureReason); err != nil {
			return err
		}
		return s.reversePayout(ctx, c.Reference)
	default:
		return nil
	}
}

// reversePayout refunds the wallet for a payout the PSP could not send.
func (s *Service) reversePayout(ctx context.Context, id string) error {
	po, err := scanPayout(s.db.QueryRow(ctx, `SELECT `+payoutCols+` FROM payouts WHERE id = $1`, id))
	if err != nil || po.Status != "reversing" {
		return err
	}
	if _, err := s.wallet.Deposit(ctx, &walletpb.DepositRequest{
		WalletId: po.WalletID, AmountCents: po.AmountCents, IdempotencyKey: "payout-reversal:" + po.ID,
	}); err != nil {
		return err
	}
	return s.finishPayout(ctx, po.ID, "reversing", "failed", "", events.TypePayoutFailed)
}

// finishPayout moves from -> to and emits its event in one transaction. An
// empty reason keeps the one already recorded.
func (s *Service) finishPayout(ctx context.Context, id, from, to, reason, eventType string) error {
	return pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		po, err := scanPayout(tx.QueryRow(ctx,
			`UPDATE payouts SET status = $3, failure_reason = coalesce(nullif($4, ''), failure_reason), updated_at = now()
			 WHERE id = $1 AND status = $2 RETURNING `+payoutCols, id, from, to, reason))
		if errors.Is(err, pgx.ErrNoRows) {
			return nil
		}
		if err != nil {
			return err
		}
		return outbox.Enqueue(ctx, tx, source, eventType, po.UserID, events.PaymentPayload{
			PaymentID: po.ID, UserID: po.UserID, WalletID: po.WalletID,
			AmountCents: po.AmountCents, Currency: po.Currency, FailureReason: po.FailureReason,
		})
	})
}

func (s *Service) reconcilePayouts(ctx context.Context) error {
	rows, _ := s.db.Query(ctx,
		`SELECT `+payoutCols+` FROM payouts
		 WHERE status IN ('pending', 'debited', 'reversing') AND updated_at < now() - make_interval(secs => $1)
		 ORDER BY updated_at LIMIT 100`, s.ReconcileAfter.Seconds())
	stale, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (Payout, error) { return scanPayout(r) })
	if err != nil {
		return err
	}
	for _, po := range stale {
		if err := s.reconcilePayout(ctx, po); err != nil {
			s.logger.Warn("reconcile payout failed", zap.String("payout_id", po.ID), zap.Error(err))
		}
	}
	return nil
}

func (s *Service) reconcilePayout(ctx context.Context, po Payout) error {
	switch po.Status {
	case "reversing":
		return s.reversePayout(ctx, po.ID)
	case "pending":
		return s.advancePayout(ctx, po)
	}
	c, err := s.psp.Lookup(ctx, "payouts", po.ID)
	if errors.Is(err, errNoCharge) { // PSP never got it: send again (idempotent)
		po.PSPPayoutID = ""
		return s.advancePayout(ctx, po)
	}
	if err != nil {
		return err
	}
	return s.applyPayoutOutcome(ctx, c)
}

func (s *Service) GetPayout(ctx context.Context, req *paymentspb.GetPayoutRequest) (*paymentspb.Payout, error) {
	po, err := scanPayout(s.db.QueryRow(ctx, `SELECT `+payoutCols+` FROM payouts WHERE id = $1`, req.GetId()))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "payout not found")
	}
	if err != nil {
		return nil, s.internal(err)
	}
	return payoutProto(po), nil
}

func (s *Service) ListPayouts(ctx context.Context, req *paymentspb.ListPaymentsRequest) (*paymentspb.ListPayoutsResponse, error) {
	if req.GetUserId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id is required")
	}
	rows, _ := s.db.Query(ctx, `SELECT `+payoutCols+` FROM payouts WHERE user_id = $1 ORDER BY created_at DESC LIMIT 50`, req.GetUserId())
	ps, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*paymentspb.Payout, error) {
		po, err := scanPayout(r)
		return payoutProto(po), err
	})
	if err != nil {
		return nil, s.internal(err)
	}
	return &paymentspb.ListPayoutsResponse{Payouts: ps}, nil
}

func payoutProto(po Payout) *paymentspb.Payout {
	return &paymentspb.Payout{
		Id: po.ID, UserId: po.UserID, WalletId: po.WalletID, AmountCents: po.AmountCents, Currency: po.Currency,
		Status: po.Status, FailureReason: po.FailureReason, CreatedAt: po.CreatedAt.Format(time.RFC3339),
	}
}
