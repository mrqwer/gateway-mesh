// Package cards is the card issuer: it issues debit cards on wallets and
// answers the card network.
//
// A card payment has two messages, as on Visa/Mastercard:
//
//  1. Authorization (real time, the shopper is waiting): the network asks
//     "may this card spend X at merchant M?". We check the card, the
//     merchant category and risk, and reserve X on the wallet (a hold). The
//     answer must come within the network's timeout or it declines for us.
//  2. Clearing (hours or days later): the merchant settles. The amount may
//     differ from the authorization (tips, fuel, partial shipment) and the
//     issuer must pay even if the hold has expired meanwhile.
//
// A reversal releases an authorization the merchant will not settle.
// Network messages are signed (pkg/webhooksig) and idempotent by the
// network's message id: networks retry, and a retry gets the same answer.
package cards

import (
	"context"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"math/big"
	"net/http"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/pkg/events"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
	"github.com/mrqwer/gateway-mesh/pkg/webhooksig"
	cardspb "github.com/mrqwer/gateway-mesh/proto/cards"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

const source = "cards-service"

// authBudget is how long we may take to answer an authorization. Networks
// give the issuer a couple of seconds before deciding without it.
const authBudget = 1500 * time.Millisecond

type Service struct {
	cardspb.UnimplementedCardsServiceServer
	db     *pgxpool.Pool
	wallet walletpb.WalletServiceClient
	logger *zap.Logger
	// HoldTTL: how long an authorization reserves money if the merchant
	// never clears it (7 days is a common default).
	HoldTTL time.Duration
	// BlockedMCC: merchant category codes declined for every card
	// (7995 = gambling, the usual default "gambling block").
	BlockedMCC map[string]bool
}

func New(db *pgxpool.Pool, wallet walletpb.WalletServiceClient, logger *zap.Logger) *Service {
	return &Service{db: db, wallet: wallet, logger: logger, HoldTTL: 7 * 24 * time.Hour, BlockedMCC: map[string]bool{"7995": true}}
}

// ---- customer API (gRPC, through the gateway) ----

const cardCols = `id, wallet_id, currency, last4, token, status, created_at`

func scanCard(row pgx.Row) (*cardspb.Card, error) {
	var c cardspb.Card
	var created time.Time
	err := row.Scan(&c.Id, &c.WalletId, &c.Currency, &c.Last4, &c.Token, &c.Status, &created)
	c.CreatedAt = created.UTC().Format(time.RFC3339)
	return &c, err
}

func (s *Service) IssueCard(ctx context.Context, req *cardspb.IssueCardRequest) (*cardspb.Card, error) {
	if req.GetUserId() == "" || req.GetWalletId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id and wallet_id are required")
	}
	w, err := s.wallet.GetWallet(ctx, &walletpb.GetWalletRequest{Id: req.GetWalletId()})
	if err != nil {
		return nil, err
	}
	if w.GetUserId() != req.GetUserId() {
		return nil, status.Error(codes.NotFound, "wallet not found")
	}
	n, _ := rand.Int(rand.Reader, big.NewInt(10000))
	tok := make([]byte, 12)
	_, _ = rand.Read(tok)
	c, err := scanCard(s.db.QueryRow(ctx,
		`INSERT INTO cards (user_id, wallet_id, currency, last4, token) VALUES ($1, $2, $3, $4, $5) RETURNING `+cardCols,
		req.GetUserId(), w.GetId(), w.GetCurrency(), fmt.Sprintf("%04d", n.Int64()), "tok_card_"+hex.EncodeToString(tok)))
	if err != nil {
		return nil, fmt.Errorf("insert card: %w", err)
	}
	return c, nil
}

func (s *Service) ListCards(ctx context.Context, req *cardspb.ListCardsRequest) (*cardspb.ListCardsResponse, error) {
	rows, _ := s.db.Query(ctx, `SELECT `+cardCols+` FROM cards WHERE user_id = $1 ORDER BY created_at`, req.GetUserId())
	cards, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*cardspb.Card, error) { return scanCard(r) })
	if err != nil {
		return nil, err
	}
	return &cardspb.ListCardsResponse{Cards: cards}, nil
}

func (s *Service) SetFrozen(ctx context.Context, req *cardspb.SetFrozenRequest) (*cardspb.Card, error) {
	st := "active"
	if req.GetFrozen() {
		st = "frozen"
	}
	c, err := scanCard(s.db.QueryRow(ctx,
		`UPDATE cards SET status = $1 WHERE id = $2 AND user_id = $3 RETURNING `+cardCols, st, req.GetCardId(), req.GetUserId()))
	if errors.Is(err, pgx.ErrNoRows) {
		return nil, status.Error(codes.NotFound, "card not found")
	}
	return c, err
}

const authCols = `a.id, a.card_id, a.amount_cents, a.captured_cents, a.currency, a.merchant, a.mcc, a.status, coalesce(a.decline_reason, ''), a.created_at`

func (s *Service) ListAuthorizations(ctx context.Context, req *cardspb.ListAuthorizationsRequest) (*cardspb.ListAuthorizationsResponse, error) {
	rows, _ := s.db.Query(ctx,
		`SELECT `+authCols+` FROM authorizations a JOIN cards c ON c.id = a.card_id
		 WHERE c.user_id = $1 AND a.card_id = $2 ORDER BY a.created_at DESC LIMIT 200`, req.GetUserId(), req.GetCardId())
	auths, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*cardspb.Authorization, error) {
		var a cardspb.Authorization
		var created time.Time
		err := r.Scan(&a.Id, &a.CardId, &a.AmountCents, &a.CapturedCents, &a.Currency, &a.Merchant, &a.Mcc, &a.Status, &a.DeclineReason, &created)
		a.CreatedAt = created.UTC().Format(time.RFC3339)
		return &a, err
	})
	if err != nil {
		return nil, err
	}
	return &cardspb.ListAuthorizationsResponse{Authorizations: auths}, nil
}

// ---- card network (signed HTTP) ----

type AuthRequest struct {
	ID          string `json:"id"` // the network's message id
	CardToken   string `json:"card_token"`
	AmountCents int64  `json:"amount_cents"`
	Currency    string `json:"currency"`
	Merchant    string `json:"merchant"`
	MCC         string `json:"mcc"`
}

type AuthResponse struct {
	Approved      bool   `json:"approved"`
	AuthCode      string `json:"auth_code,omitempty"`
	DeclineReason string `json:"decline_reason,omitempty"`
}

// Authorize decides one authorization.
func (s *Service) Authorize(ctx context.Context, req AuthRequest) (AuthResponse, error) {
	if req.ID == "" || req.AmountCents <= 0 {
		return AuthResponse{}, errBadRequest
	}
	if prev, ok, err := s.priorDecision(ctx, req.ID); err != nil || ok {
		return prev, err
	}

	var cardID, userID, walletID, currency, cardStatus string
	err := s.db.QueryRow(ctx, `SELECT id, user_id, wallet_id, currency, status FROM cards WHERE token = $1`, req.CardToken).
		Scan(&cardID, &userID, &walletID, &currency, &cardStatus)
	var reason, holdID string
	switch {
	case errors.Is(err, pgx.ErrNoRows):
		reason = "invalid_card"
	case err != nil:
		return AuthResponse{}, err
	case cardStatus == "frozen":
		reason = "card_frozen"
	case req.Currency != currency:
		// ponytail: no currency conversion on cards; a multi-currency card
		// would pick the wallet in the merchant's currency or convert via fx.
		reason = "currency_not_supported"
	case s.BlockedMCC[req.MCC]:
		reason = "merchant_category_blocked"
	default:
		holdCtx, cancel := context.WithTimeout(ctx, authBudget)
		hold, err := s.wallet.CreateHold(holdCtx, &walletpb.CreateHoldRequest{
			WalletId: walletID, AmountCents: req.AmountCents, IdempotencyKey: "card-auth:" + req.ID,
			TtlSeconds: int64(s.HoldTTL / time.Second),
		})
		cancel()
		switch status.Code(err) {
		case codes.OK:
			holdID = hold.GetHoldId()
		case codes.FailedPrecondition:
			reason = "insufficient_funds"
		case codes.PermissionDenied:
			reason = "risk_declined"
		default:
			// Unknown outcome: decline (the shopper can retry). A hold that
			// was in fact created is released by its expiry; the network's
			// retry of this message would find and use it.
			s.logger.Warn("authorization declined: wallet unavailable", zap.String("network_id", req.ID), zap.Error(err))
			return AuthResponse{DeclineReason: "issuer_unavailable"}, nil
		}
	}

	st := "approved"
	if reason != "" {
		st = "declined"
	}
	var card, hold *string
	if cardID != "" {
		card = &cardID
	}
	if holdID != "" {
		hold = &holdID
	}
	err = pgx.BeginFunc(ctx, s.db, func(tx pgx.Tx) error {
		var authID string
		err := tx.QueryRow(ctx,
			`INSERT INTO authorizations (network_id, card_id, amount_cents, currency, merchant, mcc, status, decline_reason, hold_id)
			 VALUES ($1, $2, $3, $4, $5, $6, $7, nullif($8, ''), $9) ON CONFLICT (network_id) DO NOTHING RETURNING id`,
			req.ID, card, req.AmountCents, req.Currency, req.Merchant, req.MCC, st, reason, hold).Scan(&authID)
		if errors.Is(err, pgx.ErrNoRows) {
			return nil // a concurrent retry recorded it first
		}
		if err != nil || userID == "" {
			return err
		}
		typ := events.TypeCardAuthApproved
		if reason != "" {
			typ = events.TypeCardAuthDeclined
		}
		return outbox.Enqueue(ctx, tx, source, typ, userID, events.CardAuthPayload{
			AuthorizationID: authID, CardID: cardID, UserID: userID, AmountCents: req.AmountCents,
			Currency: req.Currency, Merchant: req.Merchant, DeclineReason: reason,
		})
	})
	if err != nil {
		return AuthResponse{}, err
	}
	prev, _, err := s.priorDecision(ctx, req.ID)
	return prev, err
}

func (s *Service) priorDecision(ctx context.Context, networkID string) (AuthResponse, bool, error) {
	var id, st, reason string
	err := s.db.QueryRow(ctx, `SELECT id, status, coalesce(decline_reason, '') FROM authorizations WHERE network_id = $1`, networkID).Scan(&id, &st, &reason)
	if errors.Is(err, pgx.ErrNoRows) {
		return AuthResponse{}, false, nil
	}
	if err != nil {
		return AuthResponse{}, false, err
	}
	if st == "declined" {
		return AuthResponse{DeclineReason: reason}, true, nil
	}
	return AuthResponse{Approved: true, AuthCode: authCode(id)}, true, nil
}

// authCode is the 6-character approval code printed on the receipt.
func authCode(authID string) string { return hex.EncodeToString([]byte(authID))[:6] }

type ClearingRequest struct {
	AuthID      string `json:"auth_id"` // network id of the authorization
	AmountCents int64  `json:"amount_cents"`
}

var (
	errBadRequest = errors.New("bad request")
	errUnknown    = errors.New("unknown authorization")
	errState      = errors.New("authorization cannot take this message")
)

// Clear settles an authorization (merchant capture). Must be honored even
// after the hold expired: wallet turns that into a forced capture.
func (s *Service) Clear(ctx context.Context, req ClearingRequest) error {
	if req.AmountCents <= 0 {
		return errBadRequest
	}
	holdID, st, err := s.lookupAuth(ctx, req.AuthID)
	if err != nil {
		return err
	}
	if st == "declined" || st == "reversed" {
		return errState
	}
	resp, err := s.wallet.CaptureHold(ctx, &walletpb.CaptureHoldRequest{HoldId: holdID, AmountCents: req.AmountCents})
	if err != nil {
		return walletErr(err)
	}
	if resp.GetForced() {
		s.logger.Warn("late clearing captured beyond available balance", zap.String("auth_id", req.AuthID), zap.Int64("amount_cents", req.AmountCents))
	}
	_, err = s.db.Exec(ctx, `UPDATE authorizations SET status = 'captured', captured_cents = $1, updated_at = now() WHERE network_id = $2`,
		req.AmountCents, req.AuthID)
	return err
}

// Reverse releases an authorization the merchant will not settle.
func (s *Service) Reverse(ctx context.Context, authID string) error {
	holdID, st, err := s.lookupAuth(ctx, authID)
	if err != nil {
		return err
	}
	switch st {
	case "reversed", "declined":
		return nil
	case "captured":
		return errState
	}
	if _, err := s.wallet.ReleaseHold(ctx, &walletpb.ReleaseHoldRequest{HoldId: holdID}); err != nil {
		return walletErr(err)
	}
	_, err = s.db.Exec(ctx, `UPDATE authorizations SET status = 'reversed', updated_at = now() WHERE network_id = $1 AND status = 'approved'`, authID)
	return err
}

// walletErr turns wallet's definitive "no" into a 409 for the network;
// anything else is unknown and answered 503 so the network retries.
func walletErr(err error) error {
	switch status.Code(err) {
	case codes.FailedPrecondition, codes.AlreadyExists:
		return fmt.Errorf("%w: %v", errState, err)
	}
	return err
}

func (s *Service) lookupAuth(ctx context.Context, networkID string) (holdID, st string, err error) {
	var hold *string
	err = s.db.QueryRow(ctx, `SELECT hold_id::text, status FROM authorizations WHERE network_id = $1`, networkID).Scan(&hold, &st)
	if errors.Is(err, pgx.ErrNoRows) {
		return "", "", errUnknown
	}
	if hold != nil {
		holdID = *hold
	}
	return holdID, st, err
}

// NetworkHandler serves the card network's signed messages:
// POST /network/authorize, /network/clearing, /network/reversal.
func (s *Service) NetworkHandler(secret []byte) http.Handler {
	mux := http.NewServeMux()
	handle := func(path string, fn func(ctx context.Context, body []byte) (any, error)) {
		mux.HandleFunc("POST "+path, func(w http.ResponseWriter, r *http.Request) {
			body, err := io.ReadAll(io.LimitReader(r.Body, 64<<10))
			if err != nil {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			if err := webhooksig.Verify(secret, r.Header.Get("Network-Signature"), body, time.Now()); err != nil {
				s.logger.Warn("rejected network message", zap.String("path", path), zap.Error(err))
				w.WriteHeader(http.StatusUnauthorized)
				return
			}
			out, err := fn(r.Context(), body)
			code := http.StatusOK
			switch {
			case err == nil:
			case errors.Is(err, errBadRequest):
				code = http.StatusBadRequest
			case errors.Is(err, errUnknown):
				code = http.StatusNotFound
			case errors.Is(err, errState):
				code = http.StatusConflict
			default:
				s.logger.Error("network message failed", zap.String("path", path), zap.Error(err))
				code = http.StatusServiceUnavailable // network retries
			}
			w.Header().Set("Content-Type", "application/json")
			w.WriteHeader(code)
			if out == nil {
				out = map[string]bool{"ok": err == nil}
			}
			_ = json.NewEncoder(w).Encode(out)
		})
	}
	decode := func(body []byte, v any) error {
		if json.Unmarshal(body, v) != nil {
			return errBadRequest
		}
		return nil
	}
	handle("/network/authorize", func(ctx context.Context, body []byte) (any, error) {
		var req AuthRequest
		if err := decode(body, &req); err != nil {
			return nil, err
		}
		resp, err := s.Authorize(ctx, req)
		if err != nil {
			return nil, err
		}
		return resp, nil
	})
	handle("/network/clearing", func(ctx context.Context, body []byte) (any, error) {
		var req ClearingRequest
		if err := decode(body, &req); err != nil {
			return nil, err
		}
		return nil, s.Clear(ctx, req)
	})
	handle("/network/reversal", func(ctx context.Context, body []byte) (any, error) {
		var req struct {
			AuthID string `json:"auth_id"`
		}
		if err := decode(body, &req); err != nil {
			return nil, err
		}
		return nil, s.Reverse(ctx, req.AuthID)
	})
	return mux
}
