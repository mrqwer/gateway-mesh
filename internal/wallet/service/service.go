package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/internal/wallet/shard"
	riskpb "github.com/mrqwer/gateway-mesh/proto/risk"
)

var (
	ErrInvalidAmount   = errors.New("amount must be positive")
	ErrRiskDenied      = errors.New("transaction declined by risk checks")
	ErrRiskUnavailable = errors.New("risk check unavailable")
	ErrInvalidHold     = errors.New("a hold needs an idempotency key and a positive ttl")
)

// riskBudget bounds what the fraud check may add to a money movement.
const riskBudget = 300 * time.Millisecond

// RiskPolicy configures the synchronous fraud check on outgoing money.
type RiskPolicy struct {
	Client riskpb.RiskServiceClient // nil disables the check
	// FailOpenMaxCents: when risk-service is down or too slow, movements up
	// to this amount proceed (keeps small everyday payments working through
	// an outage), larger ones are refused (fail closed). 0 = always closed.
	FailOpenMaxCents int64
}

// WalletService routes every call to the shard holding the wallet (see
// internal/wallet/shard). shards[0] is also the legacy cell.
type WalletService struct {
	shards []*repository.WalletRepository
	m      shard.Map
	risk   RiskPolicy
	logger *zap.Logger
}

func NewWalletService(shards []*repository.WalletRepository, risk RiskPolicy, logger *zap.Logger) *WalletService {
	return &WalletService{shards: shards, m: shard.Map{N: len(shards)}, risk: risk, logger: logger}
}

// at is the shard holding a wallet or hold id.
func (s *WalletService) at(id string) *repository.WalletRepository { return s.shards[s.m.OfWallet(id)] }

// CreateWallet puts every wallet of a user on one shard, so exchanges
// between them stay one local transaction: next to the user's existing
// wallet (legacy users stay in the legacy cell), else on the user's shard.
func (s *WalletService) CreateWallet(ctx context.Context, userID, currency string) (repository.Wallet, error) {
	if currency == "" {
		currency = "USD"
	}
	logical := shard.ForUser(userID)
	existing, err := s.GetWalletByUser(ctx, userID)
	switch {
	case err == nil:
		l, ok := shard.LogicalOf(existing.ID)
		if !ok {
			return s.shards[0].Create(ctx, "", userID, currency)
		}
		logical = l
	case !errors.Is(err, repository.ErrNotFound):
		return repository.Wallet{}, err
	}
	return s.shards[s.m.Physical(logical)].Create(ctx, shard.NewID(logical), userID, currency)
}

func (s *WalletService) GetWallet(ctx context.Context, id string) (repository.Wallet, error) {
	return s.at(id).GetByID(ctx, id)
}

func (s *WalletService) GetWalletByUser(ctx context.Context, userID string) (repository.Wallet, error) {
	i := s.m.Physical(shard.ForUser(userID))
	w, err := s.shards[i].GetByUserID(ctx, userID)
	if errors.Is(err, repository.ErrNotFound) && i != 0 {
		return s.shards[0].GetByUserID(ctx, userID) // legacy cell
	}
	return w, err
}

// ListWallets is an admin view over every shard.
// ponytail: concatenates full lists; paginate before shards hold millions.
func (s *WalletService) ListWallets(ctx context.Context) ([]repository.Wallet, error) {
	var all []repository.Wallet
	for _, r := range s.shards {
		ws, err := r.List(ctx)
		if err != nil {
			return nil, err
		}
		all = append(all, ws...)
	}
	return all, nil
}

func (s *WalletService) Deposit(ctx context.Context, walletID string, amountCents int64, idemKey string) (repository.Transaction, error) {
	if amountCents <= 0 {
		return repository.Transaction{}, ErrInvalidAmount
	}
	tx, err := s.at(walletID).Deposit(ctx, walletID, amountCents, idemKey)
	if err != nil {
		return repository.Transaction{}, err
	}
	return tx, nil
}

func (s *WalletService) Withdraw(ctx context.Context, walletID string, amountCents int64, idemKey string) (repository.Transaction, error) {
	if amountCents <= 0 {
		return repository.Transaction{}, ErrInvalidAmount
	}
	if err := s.assessOutgoing(ctx, walletID, "withdraw", amountCents, idemKey); err != nil {
		return repository.Transaction{}, err
	}
	tx, err := s.at(walletID).Withdraw(ctx, walletID, amountCents, idemKey)
	if err != nil {
		return repository.Transaction{}, err
	}
	return tx, nil
}

func (s *WalletService) Transfer(ctx context.Context, fromWalletID, toWalletID string, amountCents int64, idemKey string) (repository.Transaction, error) {
	if amountCents <= 0 {
		return repository.Transaction{}, ErrInvalidAmount
	}
	if err := s.assessOutgoing(ctx, fromWalletID, "transfer", amountCents, idemKey); err != nil {
		return repository.Transaction{}, err
	}
	from, to := s.m.OfWallet(fromWalletID), s.m.OfWallet(toWalletID)
	if from == to {
		return s.shards[from].Transfer(ctx, fromWalletID, toWalletID, amountCents, idemKey)
	}
	// Two databases, no shared transaction: the sender's shard commits the
	// debit plus an outgoing_transfers row, the receiver's shard is
	// credited after (now, or by DeliverLoop if this fails), idempotently.
	// So the receiver must be checked before the commit: after it the
	// transfer can only move forward.
	recv, err := s.shards[to].GetByID(ctx, toWalletID)
	if err != nil {
		return repository.Transaction{}, err
	}
	tx, err := s.shards[from].SendCrossShard(ctx, fromWalletID, toWalletID, recv.Currency, amountCents, idemKey)
	if err != nil {
		return repository.Transaction{}, err
	}
	o := repository.Outgoing{ID: tx.ID, FromWalletID: fromWalletID, ToWalletID: toWalletID, Currency: recv.Currency, AmountCents: amountCents}
	if err := s.deliver(ctx, from, o); err != nil {
		s.logger.Warn("cross-shard credit deferred to the delivery loop", zap.String("transfer_id", tx.ID), zap.Error(err))
	}
	return tx, nil
}

func (s *WalletService) deliver(ctx context.Context, from int, o repository.Outgoing) error {
	err := s.at(o.ToWalletID).ReceiveCrossShard(ctx, o)
	if errors.Is(err, repository.ErrNotFound) || errors.Is(err, repository.ErrCurrencyMismatch) {
		// Permanent: retrying cannot help. The failed credit rolled back,
		// and an earlier successful one would have been found by its key
		// first, so the receiver holds none of this money.
		s.logger.Warn("cross-shard transfer refused by the receiver, returning it", zap.String("transfer_id", o.ID), zap.Error(err))
		return s.shards[from].ReturnCrossShard(ctx, o, err.Error())
	}
	if err != nil {
		return err
	}
	return s.shards[from].MarkDelivered(ctx, o.ID)
}

func (s *WalletService) DeliverLoop(interval time.Duration) func(context.Context) {
	return func(ctx context.Context) {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			for i, r := range s.shards {
				pending, err := r.PendingOutgoing(ctx, 200)
				if err != nil {
					s.logger.Error("listing outgoing transfers failed", zap.Int("shard", i), zap.Error(err))
					continue
				}
				for _, o := range pending {
					if err := s.deliver(ctx, i, o); err != nil {
						s.logger.Warn("cross-shard credit failed, will retry", zap.String("transfer_id", o.ID), zap.Error(err))
					}
				}
			}
		}
	}
}

// Exchange converts between the same user's wallets at quoted amounts.
// Risk-checked like outgoing money (see risk-service's operations).
func (s *WalletService) Exchange(ctx context.Context, userID, fromWalletID, toWalletID, fromCurrency, toCurrency string, amountOut, amountIn int64, idemKey string) (repository.Transaction, error) {
	if amountOut <= 0 || amountIn <= 0 {
		return repository.Transaction{}, ErrInvalidAmount
	}
	if err := s.assessOutgoing(ctx, fromWalletID, "exchange", amountOut, idemKey); err != nil {
		return repository.Transaction{}, err
	}
	// Both wallets are the user's, so on one shard (CreateWallet).
	return s.at(fromWalletID).Exchange(ctx, fromWalletID, toWalletID, userID, fromCurrency, toCurrency, amountOut, amountIn, idemKey)
}

func (s *WalletService) ListTransactions(ctx context.Context, walletID string) ([]repository.Transaction, error) {
	return s.at(walletID).ListTransactions(ctx, walletID)
}

// assessOutgoing runs the fraud check for money leaving walletID. Every
// outgoing path goes through Withdraw or Transfer, so billing's invoice
// payments are covered too.
// CreateHold authorizes a card payment: risk-checked like any outgoing
// money, then reserved until ttl passes.
func (s *WalletService) CreateHold(ctx context.Context, walletID string, amountCents int64, idemKey string, ttl time.Duration) (repository.Hold, error) {
	if amountCents <= 0 {
		return repository.Hold{}, ErrInvalidAmount
	}
	if idemKey == "" || ttl <= 0 {
		return repository.Hold{}, ErrInvalidHold
	}
	if err := s.assessOutgoing(ctx, walletID, "card", amountCents, idemKey); err != nil {
		return repository.Hold{}, err
	}
	id := "" // legacy wallet: legacy hold id, same cell
	if l, ok := shard.LogicalOf(walletID); ok {
		id = shard.NewID(l)
	}
	return s.at(walletID).CreateHold(ctx, id, walletID, amountCents, idemKey, time.Now().Add(ttl))
}

func (s *WalletService) CaptureHold(ctx context.Context, holdID string, amountCents int64) (repository.Transaction, bool, error) {
	if amountCents <= 0 {
		return repository.Transaction{}, false, ErrInvalidAmount
	}
	tx, forced, err := s.at(holdID).CaptureHold(ctx, holdID, amountCents)
	if err == nil && forced {
		s.logger.Warn("forced card capture beyond available balance", zap.String("hold_id", holdID), zap.Int64("amount_cents", amountCents))
	}
	return tx, forced, err
}

func (s *WalletService) ReleaseHold(ctx context.Context, holdID string) (repository.Hold, error) {
	return s.at(holdID).ReleaseHold(ctx, holdID)
}

// ExpireLoop gives expired holds back to the available balance.
func (s *WalletService) ExpireLoop(interval time.Duration) func(context.Context) {
	return func(ctx context.Context) {
		t := time.NewTicker(interval)
		defer t.Stop()
		for {
			select {
			case <-ctx.Done():
				return
			case <-t.C:
			}
			for i, r := range s.shards {
				if n, err := r.ExpireHolds(ctx, 500); err != nil {
					s.logger.Error("expiring holds failed", zap.Int("shard", i), zap.Error(err))
				} else if n > 0 {
					s.logger.Info("holds expired", zap.Int("shard", i), zap.Int("count", n))
				}
			}
		}
	}
}

func (s *WalletService) assessOutgoing(ctx context.Context, walletID, op string, amountCents int64, idemKey string) error {
	if s.risk.Client == nil {
		return nil
	}
	w, err := s.at(walletID).GetByID(ctx, walletID)
	if err != nil {
		return err
	}
	return s.checkRisk(ctx, w.UserID, walletID, w.Currency, op, amountCents, idemKey)
}

func (s *WalletService) checkRisk(ctx context.Context, userID, walletID, currency, op string, amountCents int64, idemKey string) error {
	callCtx, cancel := context.WithTimeout(ctx, riskBudget)
	defer cancel()
	resp, err := s.risk.Client.Assess(callCtx, &riskpb.AssessRequest{
		UserId: userID, WalletId: walletID, Operation: op, AmountCents: amountCents, IdempotencyKey: idemKey, Currency: currency,
	})
	if err != nil {
		if amountCents <= s.risk.FailOpenMaxCents {
			s.logger.Warn("risk check failed, failing open for small amount",
				zap.String("wallet_id", walletID), zap.Int64("amount_cents", amountCents), zap.Error(err))
			return nil
		}
		s.logger.Warn("risk check failed, failing closed",
			zap.String("wallet_id", walletID), zap.Int64("amount_cents", amountCents), zap.Error(err))
		return fmt.Errorf("%w: %v", ErrRiskUnavailable, err)
	}
	if !resp.GetAllowed() {
		return fmt.Errorf("%w: %s", ErrRiskDenied, resp.GetReason())
	}
	return nil
}
