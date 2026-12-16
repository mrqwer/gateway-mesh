package service

import (
	"context"
	"encoding/json"
	"fmt"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/analytics/repository"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/events"
)

type AnalyticsService struct {
	repo   *repository.AnalyticsRepository
	logger *zap.Logger
}

func NewAnalyticsService(repo *repository.AnalyticsRepository, logger *zap.Logger) *AnalyticsService {
	return &AnalyticsService{repo: repo, logger: logger}
}

func (s *AnalyticsService) GetMetric(ctx context.Context, date, name string) (repository.Metric, error) {
	return s.repo.Get(ctx, date, name)
}

func (s *AnalyticsService) ListMetrics(ctx context.Context) ([]repository.Metric, error) {
	return s.repo.List(ctx)
}

// HandleEvent aggregates the domain event stream into daily_metrics.
// Unrecognized event types are ignored (forward-compatible consumer).
func (s *AnalyticsService) HandleEvent(ctx context.Context, env events.Envelope) error {
	switch env.Type {
	case events.TypeUserRegistered:
		return s.repo.RecordEvent(ctx, env.ID, env.Timestamp, "signups", 0, 1)

	case events.TypeInvoicePaid:
		var p events.InvoicePaidPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode billing.invoice_paid payload: %w", err))
		}
		return s.repo.RecordEvent(ctx, env.ID, env.Timestamp, perCurrency("revenue_cents", p.Currency), p.AmountCents, 1)

	case events.TypeWalletTxCompleted:
		var p events.WalletTxCompletedPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode wallet.transaction_completed payload: %w", err))
		}
		return s.repo.RecordEvent(ctx, env.ID, env.Timestamp, perCurrency("wallet_tx_"+p.Type, p.Currency), p.AmountCents, 1)

	default:
		return nil
	}
}

// perCurrency keys money metrics by currency: summing USD cents with KZT
// tiyn is meaningless. Events from before currency was carried keep the
// bare name.
func perCurrency(metric, currency string) string {
	if currency == "" {
		return metric
	}
	return metric + ":" + currency
}
