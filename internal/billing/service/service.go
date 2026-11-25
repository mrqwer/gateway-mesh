package service

import (
	"context"
	"errors"
	"fmt"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/billing/repository"
	"github.com/mrqwer/gateway-mesh/pkg/events"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

var ErrInvalidAmount = errors.New("amount must be positive")

type Publisher interface {
	Publish(ctx context.Context, eventType, aggregateID, traceID string, data any) error
}

type BillingService struct {
	repo         *repository.BillingRepository
	walletClient walletpb.WalletServiceClient
	publisher    Publisher
	logger       *zap.Logger
}

func NewBillingService(repo *repository.BillingRepository, walletClient walletpb.WalletServiceClient, publisher Publisher, logger *zap.Logger) *BillingService {
	return &BillingService{repo: repo, walletClient: walletClient, publisher: publisher, logger: logger}
}

func (s *BillingService) CreateInvoice(ctx context.Context, userID string, amountCents int64, currency, description string) (repository.Invoice, error) {
	if amountCents <= 0 {
		return repository.Invoice{}, ErrInvalidAmount
	}
	if currency == "" {
		currency = "USD"
	}
	return s.repo.CreateInvoice(ctx, userID, amountCents, currency, description)
}

func (s *BillingService) GetInvoice(ctx context.Context, id string) (repository.Invoice, error) {
	return s.repo.GetInvoice(ctx, id)
}

func (s *BillingService) ListInvoices(ctx context.Context, userID string) ([]repository.Invoice, error) {
	return s.repo.ListInvoices(ctx, userID)
}

// PayInvoice orchestrates a distributed transaction across two services
// without two-phase commit: debit the wallet first (the side effect that
// actually moves money), then flip the invoice to 'paid'. If step two is
// lost (crash, network partition) the invoice is left 'open' with the
// money already debited - not silently inconsistent, just recoverable: a
// retry with the SAME idempotency_key re-enters this function, finds the
// invoice still 'open', calls Withdraw again, and wallet-service returns
// the original ledger entry instead of debiting twice (see
// wallet/repository package docs). This is the classic saga pattern
// (compensating orchestration instead of a distributed 2PC transaction).
func (s *BillingService) PayInvoice(ctx context.Context, invoiceID, walletID, idemKey string) (repository.Invoice, error) {
	inv, err := s.repo.GetInvoice(ctx, invoiceID)
	if err != nil {
		return repository.Invoice{}, err
	}

	if inv.Status == "paid" {
		return inv, nil // already done - idempotent no-op
	}
	if inv.Status != "open" {
		return repository.Invoice{}, fmt.Errorf("%w: invoice status is %q", repository.ErrNotOpen, inv.Status)
	}

	resp, err := s.walletClient.Withdraw(ctx, &walletpb.WithdrawRequest{
		WalletId:       walletID,
		AmountCents:    inv.AmountCents,
		IdempotencyKey: idemKey,
	})
	if err != nil {
		s.publishFailed(ctx, inv, err.Error())
		return repository.Invoice{}, fmt.Errorf("charge wallet: %w", err)
	}

	paid, err := s.repo.MarkPaid(ctx, invoiceID, resp.GetTransactionId())
	if err != nil {
		if errors.Is(err, repository.ErrNotOpen) {
			// A concurrent retry already completed this exact payment;
			// the Withdraw call above was a safe idempotent replay.
			return s.repo.GetInvoice(ctx, invoiceID)
		}
		return repository.Invoice{}, err
	}

	s.publishPaid(ctx, paid)
	return paid, nil
}

func (s *BillingService) publishPaid(ctx context.Context, inv repository.Invoice) {
	payload := events.InvoicePaidPayload{InvoiceID: inv.ID, UserID: inv.UserID, AmountCents: inv.AmountCents, Currency: inv.Currency}
	if err := s.publisher.Publish(ctx, events.TypeInvoicePaid, inv.ID, "", payload); err != nil {
		s.logger.Warn("failed to publish billing.invoice_paid event", zap.String("invoice_id", inv.ID), zap.Error(err))
	}
}

func (s *BillingService) publishFailed(ctx context.Context, inv repository.Invoice, reason string) {
	payload := events.InvoicePaymentFailedPayload{InvoiceID: inv.ID, UserID: inv.UserID, Reason: reason}
	if err := s.publisher.Publish(ctx, events.TypeInvoicePaymentFailed, inv.ID, "", payload); err != nil {
		s.logger.Warn("failed to publish billing.invoice_payment_failed event", zap.String("invoice_id", inv.ID), zap.Error(err))
	}
}
