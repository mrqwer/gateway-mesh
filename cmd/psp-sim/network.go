package main

import (
	"bytes"
	"encoding/json"
	"fmt"
	"io"
	"log"
	"math/rand/v2"
	"net/http"
	"time"

	"github.com/google/uuid"

	"github.com/mrqwer/gateway-mesh/pkg/webhooksig"
)

// network plays a card network (Visa/Mastercard-shaped) towards the card
// issuer, cards-service. A purchase is an authorization in real time;
// the merchant's clearing (or reversal) follows later, retried until the
// issuer acknowledges it, sometimes delivered twice.
type network struct {
	secret    []byte
	issuerURL string
	client    *http.Client
	duplicate float64
}

// POST /network/purchases
//
//	{"card_token","amount_cents","currency","merchant","mcc",
//	 "then": "clear" (default) | "reverse" | "none",
//	 "clear_amount_cents" (default: amount), "after_ms" (default 1000)}
func (n *network) purchase(w http.ResponseWriter, r *http.Request) {
	var req struct {
		CardToken   string `json:"card_token"`
		AmountCents int64  `json:"amount_cents"`
		Currency    string `json:"currency"`
		Merchant    string `json:"merchant"`
		MCC         string `json:"mcc"`
		Then        string `json:"then"`
		ClearAmount int64  `json:"clear_amount_cents"`
		AfterMS     int    `json:"after_ms"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		http.Error(w, err.Error(), http.StatusBadRequest)
		return
	}
	if req.Merchant == "" {
		req.Merchant = "Coffee Shop"
	}
	if req.MCC == "" {
		req.MCC = "5814"
	}
	id := "auth_" + uuid.NewString()
	msg, _ := json.Marshal(map[string]any{"id": id, "card_token": req.CardToken, "amount_cents": req.AmountCents,
		"currency": req.Currency, "merchant": req.Merchant, "mcc": req.MCC})

	var decision struct {
		Approved      bool   `json:"approved"`
		AuthCode      string `json:"auth_code"`
		DeclineReason string `json:"decline_reason"`
	}
	code, body, err := n.send("/network/authorize", msg)
	switch {
	case err != nil:
		// The issuer did not answer in time: the network declines on its
		// behalf (stand-in), and reverses in case the issuer did hold.
		decision.DeclineReason = "issuer_timeout"
		go n.deliver("/network/reversal", mustJSON(map[string]string{"auth_id": id}))
	case code != http.StatusOK:
		decision.DeclineReason = fmt.Sprintf("issuer_error_%d", code)
	default:
		_ = json.Unmarshal(body, &decision)
	}

	if decision.Approved {
		after := time.Duration(req.AfterMS) * time.Millisecond
		if req.AfterMS == 0 {
			after = time.Second
		}
		amount := req.ClearAmount
		if amount == 0 {
			amount = req.AmountCents
		}
		switch req.Then {
		case "", "clear":
			time.AfterFunc(after, func() {
				n.deliver("/network/clearing", mustJSON(map[string]any{"auth_id": id, "amount_cents": amount}))
			})
		case "reverse":
			time.AfterFunc(after, func() { n.deliver("/network/reversal", mustJSON(map[string]string{"auth_id": id})) })
		}
	}
	writeJSON(w, http.StatusOK, map[string]any{"id": id, "approved": decision.Approved,
		"auth_code": decision.AuthCode, "decline_reason": decision.DeclineReason})
}

// POST /network/clearings {"auth_id","amount_cents"}: a merchant settling
// on its own schedule, for example days after the hold expired.
func (n *network) clearing(w http.ResponseWriter, r *http.Request) {
	body, _ := io.ReadAll(io.LimitReader(r.Body, 64<<10))
	code, resp, err := n.send("/network/clearing", body)
	if err != nil {
		http.Error(w, err.Error(), http.StatusBadGateway)
		return
	}
	w.WriteHeader(code)
	_, _ = w.Write(resp)
}

func (n *network) send(path string, body []byte) (int, []byte, error) {
	req, _ := http.NewRequest(http.MethodPost, n.issuerURL+path, bytes.NewReader(body))
	req.Header.Set("Content-Type", "application/json")
	req.Header.Set("Network-Signature", webhooksig.Sign(n.secret, body, time.Now()))
	resp, err := n.client.Do(req)
	if err != nil {
		return 0, nil, err
	}
	defer func() { _ = resp.Body.Close() }()
	out, err := io.ReadAll(resp.Body)
	return resp.StatusCode, out, err
}

// deliver retries until the issuer answers 2xx (or a definitive 4xx).
func (n *network) deliver(path string, body []byte) {
	for attempt := 0; attempt < 8; attempt++ {
		if attempt > 0 {
			time.Sleep(time.Duration(1<<attempt) * 500 * time.Millisecond)
		}
		code, _, err := n.send(path, body)
		if err == nil && code < 500 {
			if code < 300 && rand.Float64() < n.duplicate {
				_, _, _ = n.send(path, body) // networks deliver twice sometimes
			}
			return
		}
		log.Printf("network %s failed (attempt %d): %v %d", path, attempt+1, err, code)
	}
}

func mustJSON(v any) []byte {
	b, _ := json.Marshal(v)
	return b
}
