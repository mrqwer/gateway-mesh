// Package events defines the domain event envelope shared by every
// producer/consumer on the Kafka event bus (see pkg/eventbus). All domain
// events flow through a single topic ("domain-events") keyed by aggregate
// ID so per-user ordering is preserved; independent consumer groups
// (notification-service, analytics-service, ...) each get their own copy
// of the full stream and track their own offsets.
package events

import (
	"encoding/json"
	"time"
)

// Event types. Adding one is additive and does not require a schema
// migration - consumers ignore types they don't recognize.
const (
	TypeUserRegistered       = "user.registered"
	TypeWalletCreated        = "wallet.created"
	TypeWalletTxCompleted    = "wallet.transaction_completed"
	TypeInvoiceCreated       = "billing.invoice_created"
	TypeInvoicePaid          = "billing.invoice_paid"
	TypeInvoicePaymentFailed = "billing.invoice_payment_failed"
	TypeRiskDenied           = "risk.transaction_denied"
	TypePaymentCompleted     = "payment.completed"
	TypePaymentFailed        = "payment.failed"
	TypePayoutCompleted      = "payout.completed"
	TypePayoutFailed         = "payout.failed"
	TypeCardAuthApproved     = "card.authorization_approved"
	TypeCardAuthDeclined     = "card.authorization_declined"
	TypeAdminAction          = "admin.action"
)

// Envelope is the on-the-wire JSON shape for every event on the bus.
// AggregateID is used as the Kafka message key so all events for the same
// user/wallet land in the same partition and are processed in order.
type Envelope struct {
	ID          string          `json:"id"`
	Type        string          `json:"type"`
	Source      string          `json:"source"`
	AggregateID string          `json:"aggregate_id"`
	Timestamp   time.Time       `json:"timestamp"`
	TraceID     string          `json:"trace_id,omitempty"`
	Data        json.RawMessage `json:"data"`
}

func New(id, eventType, source, aggregateID, traceID string, data any) (Envelope, error) {
	raw, err := json.Marshal(data)
	if err != nil {
		return Envelope{}, err
	}
	return Envelope{
		ID:          id,
		Type:        eventType,
		Source:      source,
		AggregateID: aggregateID,
		Timestamp:   time.Now().UTC(),
		TraceID:     traceID,
		Data:        raw,
	}, nil
}

// --- Payload shapes (Data field, typed per event Type) ---

type UserRegisteredPayload struct {
	UserID string `json:"user_id"`
	Email  string `json:"email"`
	Name   string `json:"name"`
}

type WalletTxCompletedPayload struct {
	WalletID      string `json:"wallet_id"`
	UserID        string `json:"user_id"`
	Type          string `json:"type"` // deposit | withdraw | transfer_out | exchange_out
	AmountCents   int64  `json:"amount_cents"`
	Currency      string `json:"currency"`
	BalanceCents  int64  `json:"balance_cents"`
	TransactionID string `json:"transaction_id"`
}

type InvoicePaidPayload struct {
	InvoiceID   string `json:"invoice_id"`
	UserID      string `json:"user_id"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
}

type InvoicePaymentFailedPayload struct {
	InvoiceID string `json:"invoice_id"`
	UserID    string `json:"user_id"`
	Reason    string `json:"reason"`
}

// AdminActionPayload records an operator's action (block, unblock), so
// "who did this" lands in the hash-chained audit log.
type AdminActionPayload struct {
	Operator string `json:"operator"`
	Action   string `json:"action"`
	UserID   string `json:"user_id"`
	Reason   string `json:"reason,omitempty"`
}

type RiskDeniedPayload struct {
	DecisionID  string `json:"decision_id"`
	UserID      string `json:"user_id"`
	WalletID    string `json:"wallet_id"`
	Operation   string `json:"operation"`
	AmountCents int64  `json:"amount_cents"`
	Reason      string `json:"reason"`
}

// PaymentPayload is the Data of payment.* and payout.* events (PaymentID
// holds the payout id for payouts).
// CardAuthPayload describes a card authorization decision.
type CardAuthPayload struct {
	AuthorizationID string `json:"authorization_id"`
	CardID          string `json:"card_id"`
	UserID          string `json:"user_id"`
	AmountCents     int64  `json:"amount_cents"`
	Currency        string `json:"currency"`
	Merchant        string `json:"merchant"`
	DeclineReason   string `json:"decline_reason,omitempty"`
}

type PaymentPayload struct {
	PaymentID     string `json:"payment_id"`
	UserID        string `json:"user_id"`
	WalletID      string `json:"wallet_id"`
	AmountCents   int64  `json:"amount_cents"`
	Currency      string `json:"currency"`
	FailureReason string `json:"failure_reason,omitempty"`
}
