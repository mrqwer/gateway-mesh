package payments

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
)

// Charge is the PSP's view of a payment.
type Charge struct {
	ID            string `json:"id"`
	Kind          string `json:"kind"` // charge | payout
	Reference     string `json:"reference"`
	AmountCents   int64  `json:"amount_cents"`
	Status        string `json:"status"` // pending | succeeded | failed
	FailureReason string `json:"failure_reason"`
}

var errNoCharge = errors.New("psp has no charge for this reference")

// PSP is the HTTP client for the card processor (psp-sim locally).
type PSP struct {
	BaseURL     string
	CallbackURL string
	Secret      []byte
	HTTP        *http.Client
}

// Charge asks the PSP to charge the card. Idempotent by reference (our
// payment id), so a retry after a timeout cannot charge twice.
func (p *PSP) Charge(ctx context.Context, pay Payment, cardToken string) (Charge, error) {
	body, _ := json.Marshal(map[string]any{
		"reference": pay.ID, "amount_cents": pay.AmountCents, "currency": pay.Currency,
		"card_token": cardToken, "callback_url": p.CallbackURL,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL+"/charges", bytes.NewReader(body))
	if err != nil {
		return Charge{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	return p.do(req)
}

// Payout asks the PSP to send money to destination. Idempotent by
// reference (our payout id).
func (p *PSP) Payout(ctx context.Context, po Payout) (Charge, error) {
	body, _ := json.Marshal(map[string]any{
		"reference": po.ID, "amount_cents": po.AmountCents, "currency": po.Currency,
		"card_token": po.Destination, "callback_url": p.CallbackURL,
	})
	req, err := http.NewRequestWithContext(ctx, http.MethodPost, p.BaseURL+"/payouts", bytes.NewReader(body))
	if err != nil {
		return Charge{}, err
	}
	req.Header.Set("Content-Type", "application/json")
	return p.do(req)
}

// Lookup is what the reconciler uses when a webhook never arrived.
// kind: "charges" or "payouts".
func (p *PSP) Lookup(ctx context.Context, kind, reference string) (Charge, error) {
	req, err := http.NewRequestWithContext(ctx, http.MethodGet, p.BaseURL+"/"+kind+"?reference="+url.QueryEscape(reference), nil)
	if err != nil {
		return Charge{}, err
	}
	return p.do(req)
}

func (p *PSP) do(req *http.Request) (Charge, error) {
	resp, err := p.HTTP.Do(req)
	if err != nil {
		return Charge{}, fmt.Errorf("psp: %w", err)
	}
	defer func() { _ = resp.Body.Close() }()
	if resp.StatusCode == http.StatusNotFound {
		return Charge{}, errNoCharge
	}
	if resp.StatusCode >= 300 {
		b, _ := io.ReadAll(io.LimitReader(resp.Body, 512))
		return Charge{}, fmt.Errorf("psp: status %d: %s", resp.StatusCode, b)
	}
	var c Charge
	return c, json.NewDecoder(resp.Body).Decode(&c)
}
