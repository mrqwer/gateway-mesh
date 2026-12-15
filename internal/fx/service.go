// Package fx quotes and executes currency conversions between a user's
// wallets. Money only moves in wallet-service (Exchange, one DB
// transaction); this service owns rates and the quote lifecycle.
package fx

import (
	"context"
	"errors"
	"strings"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	fxpb "github.com/mrqwer/gateway-mesh/proto/fx"
	walletpb "github.com/mrqwer/gateway-mesh/proto/wallet"
)

type Service struct {
	fxpb.UnimplementedFxServiceServer
	db       *pgxpool.Pool
	wallet   walletpb.WalletServiceClient
	rates    Rates
	quoteTTL time.Duration
	logger   *zap.Logger
}

func New(db *pgxpool.Pool, wallet walletpb.WalletServiceClient, rates Rates, quoteTTL time.Duration, logger *zap.Logger) *Service {
	return &Service{db: db, wallet: wallet, rates: rates, quoteTTL: quoteTTL, logger: logger}
}

func (s *Service) GetRates(context.Context, *fxpb.GetRatesRequest) (*fxpb.GetRatesResponse, error) {
	resp := &fxpb.GetRatesResponse{PerUsd: map[string]string{}, SpreadBps: int32(s.rates.SpreadBPS)}
	for cur, v := range s.rates.PerUSD {
		resp.PerUsd[cur] = v.FloatString(6)
	}
	return resp, nil
}

func (s *Service) CreateQuote(ctx context.Context, req *fxpb.CreateQuoteRequest) (*fxpb.Quote, error) {
	from, to := strings.ToUpper(req.GetFromCurrency()), strings.ToUpper(req.GetToCurrency())
	if req.GetUserId() == "" || req.GetAmountOutCents() <= 0 || from == to {
		return nil, status.Error(codes.InvalidArgument, "user_id, two different currencies and amount_out_cents > 0 are required")
	}
	in, rate, err := s.rates.Convert(from, to, req.GetAmountOutCents())
	if err != nil {
		return nil, status.Error(codes.InvalidArgument, err.Error())
	}
	if in <= 0 {
		return nil, status.Error(codes.InvalidArgument, "amount too small to convert")
	}
	q, err := scanQuote(s.db.QueryRow(ctx,
		`INSERT INTO quotes (user_id, from_currency, to_currency, amount_out_cents, amount_in_cents, rate, expires_at)
		 VALUES ($1, $2, $3, $4, $5, $6, now() + make_interval(secs => $7)) RETURNING `+quoteCols,
		req.GetUserId(), from, to, req.GetAmountOutCents(), in, rate.FloatString(6), s.quoteTTL.Seconds()))
	if err != nil {
		return nil, s.internal(err)
	}
	return q.proto(), nil
}

// ExecuteQuote moves the money for a quote, once. The quote is first
// claimed for one wallet pair (so it cannot be spent from two wallets),
// then wallet Exchange runs with the quote id as idempotency key, so a
// retry after an unknown outcome cannot convert twice.
func (s *Service) ExecuteQuote(ctx context.Context, req *fxpb.ExecuteQuoteRequest) (*fxpb.ExecuteQuoteResponse, error) {
	if req.GetUserId() == "" || req.GetQuoteId() == "" || req.GetFromWalletId() == "" || req.GetToWalletId() == "" {
		return nil, status.Error(codes.InvalidArgument, "user_id, quote_id, from_wallet_id and to_wallet_id are required")
	}
	// Claim: only an unclaimed, unexpired quote of this user.
	q, err := scanQuote(s.db.QueryRow(ctx,
		`UPDATE quotes SET from_wallet_id = $3, to_wallet_id = $4
		 WHERE id = $1 AND user_id = $2 AND from_wallet_id IS NULL AND expires_at > now()
		 RETURNING `+quoteCols, req.GetQuoteId(), req.GetUserId(), req.GetFromWalletId(), req.GetToWalletId()))
	if errors.Is(err, pgx.ErrNoRows) {
		if q, err = s.load(ctx, req.GetQuoteId(), req.GetUserId()); err != nil {
			return nil, err
		}
		switch {
		case q.fromWallet == "" && q.status() == "expired":
			return nil, status.Error(codes.FailedPrecondition, "quote expired, request a new one")
		case q.fromWallet != req.GetFromWalletId() || q.toWallet != req.GetToWalletId():
			return nil, status.Error(codes.FailedPrecondition, "quote already used for other wallets")
		case q.txID != "":
			return &fxpb.ExecuteQuoteResponse{Quote: q.proto(), TransactionId: q.txID}, nil
		}
		// Claimed by an earlier attempt with an unknown outcome: finish it,
		// even past expiry - the rate was locked before it expired.
	} else if err != nil {
		return nil, s.internal(err)
	}

	tx, err := s.wallet.Exchange(ctx, &walletpb.ExchangeRequest{
		UserId: req.GetUserId(), FromWalletId: q.fromWallet, ToWalletId: q.toWallet,
		FromCurrency: q.from, ToCurrency: q.to, AmountOutCents: q.out, AmountInCents: q.in,
		IdempotencyKey: "fx:" + q.id,
	})
	if err != nil {
		switch status.Code(err) {
		case codes.FailedPrecondition, codes.InvalidArgument, codes.NotFound, codes.PermissionDenied:
			// Definitely did not move: release the claim so the user can
			// fix it (top up, pick the right wallets) while the quote lives.
			if _, rerr := s.db.Exec(ctx, `UPDATE quotes SET from_wallet_id = NULL, to_wallet_id = NULL WHERE id = $1 AND transaction_id IS NULL`, q.id); rerr != nil {
				s.logger.Error("release quote claim", zap.String("quote_id", q.id), zap.Error(rerr))
			}
		}
		return nil, err
	}
	q, err = scanQuote(s.db.QueryRow(ctx,
		`UPDATE quotes SET transaction_id = $2, executed_at = now() WHERE id = $1 RETURNING `+quoteCols, q.id, tx.GetTransactionId()))
	if err != nil {
		return nil, s.internal(err) // money moved; a retry returns the same transaction
	}
	return &fxpb.ExecuteQuoteResponse{Quote: q.proto(), TransactionId: q.txID}, nil
}

const quoteCols = `id, from_currency, to_currency, amount_out_cents, amount_in_cents, rate, expires_at,
	coalesce(from_wallet_id::text, ''), coalesce(to_wallet_id::text, ''), coalesce(transaction_id, '')`

type quote struct {
	id, from, to         string
	out, in              int64
	rate                 string
	expires              time.Time
	fromWallet, toWallet string
	txID                 string
}

func scanQuote(row pgx.Row) (quote, error) {
	var q quote
	err := row.Scan(&q.id, &q.from, &q.to, &q.out, &q.in, &q.rate, &q.expires, &q.fromWallet, &q.toWallet, &q.txID)
	return q, err
}

func (s *Service) load(ctx context.Context, id, userID string) (quote, error) {
	q, err := scanQuote(s.db.QueryRow(ctx, `SELECT `+quoteCols+` FROM quotes WHERE id = $1 AND user_id = $2`, id, userID))
	if errors.Is(err, pgx.ErrNoRows) {
		return quote{}, status.Error(codes.NotFound, "quote not found")
	}
	if err != nil {
		return quote{}, s.internal(err)
	}
	return q, nil
}

func (q quote) status() string {
	switch {
	case q.txID != "":
		return "executed"
	case time.Now().After(q.expires):
		return "expired"
	}
	return "open"
}

func (q quote) proto() *fxpb.Quote {
	return &fxpb.Quote{
		Id: q.id, FromCurrency: q.from, ToCurrency: q.to, AmountOutCents: q.out, AmountInCents: q.in,
		Rate: q.rate, ExpiresAt: q.expires.UTC().Format(time.RFC3339), Status: q.status(),
	}
}

func (s *Service) internal(err error) error {
	s.logger.Error("fx query failed", zap.Error(err))
	return status.Error(codes.Internal, "internal error")
}
