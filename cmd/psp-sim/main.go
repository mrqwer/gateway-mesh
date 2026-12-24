// psp-sim stands in for an external card processor (Stripe/Adyen-shaped) so
// payments-service can be exercised end to end: asynchronous outcomes,
// HMAC-signed webhooks, retried and duplicated deliveries.
//
// Card tokens decide the outcome: tok_decline -> failed (card_declined),
// tok_insufficient -> failed (insufficient_funds), tok_nowebhook ->
// succeeds but the webhook is never sent (only reconciliation finds it),
// anything else -> succeeded. Payouts (POST /payouts): tok_payout_fail ->
// failed (destination_closed), anything else -> succeeded.
//
// It also plays the card network for cards-service (network.go).
//
// ponytail: charges live in memory and are lost on restart; a simulator
// does not need more.
package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"log"
	"math/rand/v2"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"

	"github.com/google/uuid"

	"github.com/mrqwer/gateway-mesh/pkg/webhooksig"
)

type charge struct {
	ID            string `json:"id"`
	Kind          string `json:"kind"` // charge | payout
	Reference     string `json:"reference"`
	AmountCents   int64  `json:"amount_cents"`
	Currency      string `json:"currency"`
	Status        string `json:"status"` // pending | succeeded | failed
	FailureReason string `json:"failure_reason,omitempty"`
	callbackURL   string
	cardToken     string
}

type psp struct {
	mu        sync.Mutex
	byRef     map[string]*charge
	secret    []byte
	minDelay  time.Duration
	maxDelay  time.Duration
	duplicate float64
	client    *http.Client
}

func main() {
	secret := os.Getenv("PSP_WEBHOOK_SECRET")
	if secret == "" {
		log.Fatal("PSP_WEBHOOK_SECRET is required")
	}
	p := &psp{
		byRef:     map[string]*charge{},
		secret:    []byte(secret),
		minDelay:  envMS("PSP_MIN_DELAY_MS", 50),
		maxDelay:  envMS("PSP_MAX_DELAY_MS", 500),
		duplicate: envFloat("PSP_DUPLICATE_RATE", 0.1),
		client:    &http.Client{Timeout: 5 * time.Second},
	}
	mux := http.NewServeMux()
	mux.HandleFunc("GET /health", func(w http.ResponseWriter, _ *http.Request) { _, _ = w.Write([]byte(`{"status":"OK"}`)) })
	mux.HandleFunc("POST /charges", p.create("charge"))
	mux.HandleFunc("POST /payouts", p.create("payout"))
	mux.HandleFunc("GET /charges", p.lookup)
	if s := os.Getenv("CARD_NETWORK_SECRET"); s != "" {
		n := &network{secret: []byte(s), issuerURL: envStr("CARDS_URL", "http://cards-service:8012"),
			client: &http.Client{Timeout: 2 * time.Second}, duplicate: p.duplicate}
		mux.HandleFunc("POST /network/purchases", n.purchase)
		mux.HandleFunc("POST /network/clearings", n.clearing)
	}
	mux.HandleFunc("GET /payouts", p.lookup)
	addr := ":" + envStr("PORT", "8090")
	log.Printf("psp-sim listening on %s", addr)
	log.Fatal((&http.Server{Addr: addr, Handler: mux, ReadHeaderTimeout: 5 * time.Second}).ListenAndServe())
}

// create is idempotent by reference (the merchant's payment/payout id).
func (p *psp) create(kind string) http.HandlerFunc {
	return func(w http.ResponseWriter, r *http.Request) { p.createKind(kind, w, r) }
}

func (p *psp) createKind(kind string, w http.ResponseWriter, r *http.Request) {
	var req struct {
		Reference   string `json:"reference"`
		AmountCents int64  `json:"amount_cents"`
		Currency    string `json:"currency"`
		CardToken   string `json:"card_token"`
		CallbackURL string `json:"callback_url"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil || req.Reference == "" || req.AmountCents <= 0 || req.CallbackURL == "" {
		http.Error(w, `{"error":"reference, amount_cents > 0 and callback_url are required"}`, http.StatusBadRequest)
		return
	}
	p.mu.Lock()
	c, exists := p.byRef[req.Reference]
	if !exists {
		c = &charge{ID: kind[:2] + "_" + uuid.NewString(), Kind: kind, Reference: req.Reference, AmountCents: req.AmountCents,
			Currency: req.Currency, Status: "pending", callbackURL: req.CallbackURL, cardToken: req.CardToken}
		p.byRef[req.Reference] = c
	}
	out := *c
	p.mu.Unlock()
	if !exists {
		go p.settle(c)
	}
	writeJSON(w, http.StatusCreated, out)
}

func (p *psp) lookup(w http.ResponseWriter, r *http.Request) {
	p.mu.Lock()
	c, ok := p.byRef[r.URL.Query().Get("reference")]
	var out charge
	if ok {
		out = *c
	}
	p.mu.Unlock()
	if !ok {
		http.Error(w, `{"error":"no such charge"}`, http.StatusNotFound)
		return
	}
	writeJSON(w, http.StatusOK, out)
}

func (p *psp) settle(c *charge) {
	time.Sleep(p.minDelay + time.Duration(rand.Int64N(int64(p.maxDelay-p.minDelay)+1)))
	p.mu.Lock()
	switch c.cardToken {
	case "tok_decline":
		c.Status, c.FailureReason = "failed", "card_declined"
	case "tok_insufficient":
		c.Status, c.FailureReason = "failed", "insufficient_funds"
	case "tok_payout_fail":
		c.Status, c.FailureReason = "failed", "destination_closed"
	default:
		c.Status = "succeeded"
	}
	out := *c
	p.mu.Unlock()

	if c.cardToken == "tok_nowebhook" {
		return
	}
	body, _ := json.Marshal(map[string]any{
		"id": out.ID, "kind": out.Kind, "reference": out.Reference, "status": out.Status,
		"amount_cents": out.AmountCents, "failure_reason": out.FailureReason,
	})
	p.deliver(out.callbackURL, body)
	if rand.Float64() < p.duplicate {
		p.deliver(out.callbackURL, body) // real PSPs deliver at least once
	}
}

// deliver retries non-2xx answers with backoff, like a real PSP (which
// keeps trying for days; we give up after ~1 minute).
func (p *psp) deliver(url string, body []byte) {
	for attempt := 0; attempt < 7; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1<<attempt) * 500 * time.Millisecond)
		}
		req, _ := http.NewRequest(http.MethodPost, url, bytes.NewReader(body))
		req.Header.Set("Content-Type", "application/json")
		req.Header.Set("PSP-Signature", webhooksig.Sign(p.secret, body, time.Now()))
		resp, err := p.client.Do(req)
		if err == nil {
			_ = resp.Body.Close()
			if resp.StatusCode < 300 {
				return
			}
			err = fmt.Errorf("status %d", resp.StatusCode)
		}
		log.Printf("webhook to %s failed (attempt %d): %v", url, attempt+1, err)
	}
}

func writeJSON(w http.ResponseWriter, code int, v any) {
	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(code)
	_ = json.NewEncoder(w).Encode(v)
}

func envStr(k, def string) string {
	if v := os.Getenv(k); v != "" {
		return v
	}
	return def
}

func envMS(k string, def int) time.Duration {
	n, err := strconv.Atoi(envStr(k, strconv.Itoa(def)))
	if err != nil {
		n = def
	}
	return time.Duration(n) * time.Millisecond
}

func envFloat(k string, def float64) float64 {
	f, err := strconv.ParseFloat(envStr(k, ""), 64)
	if err != nil {
		return def
	}
	return f
}
