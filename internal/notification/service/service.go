package service

import (
	"context"
	"encoding/json"
	"fmt"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/notification/repository"
	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/events"
)

type NotificationService struct {
	repo   *repository.NotificationRepository
	logger *zap.Logger
}

func NewNotificationService(repo *repository.NotificationRepository, logger *zap.Logger) *NotificationService {
	return &NotificationService{repo: repo, logger: logger}
}

func (s *NotificationService) GetNotification(ctx context.Context, id string) (repository.Notification, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *NotificationService) ListNotifications(ctx context.Context, userID string) ([]repository.Notification, error) {
	return s.repo.List(ctx, userID)
}

// HandleEvent is the Kafka consumer entry point (see pkg/eventbus.Handler).
// It only reacts to event types it understands and ignores the rest -
// additive, forward-compatible with new event types this consumer hasn't
// been taught about yet.
func (s *NotificationService) HandleEvent(ctx context.Context, env events.Envelope) error {
	switch env.Type {
	case events.TypeUserRegistered:
		var p events.UserRegisteredPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode user.registered payload: %w", err))
		}
		return s.notify(ctx, p.UserID, "email",
			fmt.Sprintf("Welcome %s! Your account is ready.", p.Name), env.ID)

	case events.TypeInvoicePaid:
		var p events.InvoicePaidPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode billing.invoice_paid payload: %w", err))
		}
		return s.notify(ctx, p.UserID, "email",
			fmt.Sprintf("Payment received: %.2f %s. Thank you!", float64(p.AmountCents)/100, p.Currency), env.ID)

	case events.TypeInvoicePaymentFailed:
		var p events.InvoicePaymentFailedPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode billing.invoice_payment_failed payload: %w", err))
		}
		return s.notify(ctx, p.UserID, "email",
			fmt.Sprintf("We couldn't process a payment on invoice %s: %s", p.InvoiceID, p.Reason), env.ID)

	case events.TypeRiskDenied:
		var p events.RiskDeniedPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode risk.transaction_denied payload: %w", err))
		}
		return s.notify(ctx, p.UserID, "email",
			fmt.Sprintf("We declined a %s of %.2f for your security (%s). Contact support if this was you.",
				p.Operation, float64(p.AmountCents)/100, riskReasonText(p.Reason)), env.ID)

	case events.TypePayoutCompleted, events.TypePayoutFailed:
		var p events.PaymentPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode %s payload: %w", env.Type, err))
		}
		msg := fmt.Sprintf("Payout of %.2f %s sent.", float64(p.AmountCents)/100, p.Currency)
		if env.Type == events.TypePayoutFailed {
			msg = fmt.Sprintf("Payout of %.2f %s failed (%s); any amount taken was returned to your wallet.",
				float64(p.AmountCents)/100, p.Currency, p.FailureReason)
		}
		return s.notify(ctx, p.UserID, "email", msg, env.ID)

	case events.TypePaymentCompleted, events.TypePaymentFailed:
		var p events.PaymentPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode %s payload: %w", env.Type, err))
		}
		msg := fmt.Sprintf("Top-up of %.2f %s credited to your wallet.", float64(p.AmountCents)/100, p.Currency)
		if env.Type == events.TypePaymentFailed {
			msg = fmt.Sprintf("Top-up of %.2f %s failed (%s). You were not charged.", float64(p.AmountCents)/100, p.Currency, p.FailureReason)
		}
		return s.notify(ctx, p.UserID, "email", msg, env.ID)

	case events.TypeCardAuthApproved, events.TypeCardAuthDeclined:
		var p events.CardAuthPayload
		if err := json.Unmarshal(env.Data, &p); err != nil {
			return eventbus.Permanent(fmt.Errorf("decode %s payload: %w", env.Type, err))
		}
		msg := fmt.Sprintf("Card payment of %.2f %s at %s.", float64(p.AmountCents)/100, p.Currency, p.Merchant)
		if env.Type == events.TypeCardAuthDeclined {
			msg = fmt.Sprintf("Card payment of %.2f %s at %s was declined (%s).", float64(p.AmountCents)/100, p.Currency, p.Merchant, p.DeclineReason)
		}
		return s.notify(ctx, p.UserID, "push", msg, env.ID)

	default:
		return nil // not interesting to this consumer
	}
}

func (s *NotificationService) notify(ctx context.Context, userID, channel, message, eventID string) error {
	created, err := s.repo.Create(ctx, userID, channel, message, eventID)
	if err != nil {
		return err
	}
	if created {
		s.logger.Info("notification sent", zap.String("user_id", userID), zap.String("channel", channel))
	}
	return nil
}

func riskReasonText(reason string) string {
	switch reason {
	case "amount_limit":
		return "amount above the single-payment limit"
	case "velocity":
		return "too many payments in a short time"
	case "daily_limit":
		return "daily spending limit reached"
	case "blocked":
		return "account under review"
	default:
		return reason
	}
}
