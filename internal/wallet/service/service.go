package service

import (
	"context"
	"errors"
	"fmt"
	"time"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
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

type WalletService struct {
	repo   *repository.WalletRepository
	risk   RiskPolicy
	logger *zap.Logger
}

func NewWalletService(repo *repository.WalletRepository, risk RiskPolicy, logger *zap.Logger) *WalletService {
	return &WalletService{repo: repo, risk: risk, logger: logger}
}

func (s *WalletService) CreateWallet(ctx context.Context, userID, currency string) (repository.Wallet, error) {
	if currency == "" {
		currency = "USD"
	}
	return s.repo.Create(ctx, userID, currency)
}

func (s *WalletService) GetWallet(ctx context.Context, id string) (repository.Wallet, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *WalletService) GetWalletByUser(ctx context.Context, userID string) (repository.Wallet, error) {
	return s.repo.GetByUserID(ctx, userID)
}

func (s *WalletService) ListWallets(ctx context.Context) ([]repository.Wallet, error) {
	return s.repo.List(ctx)
}

func (s *WalletService) Deposit(ctx context.Context, walletID string, amountCents int64, idemKey string) (repository.Transaction, error) {
	if amountCents <= 0 {
		return repository.Transaction{}, ErrInvalidAmount
	}
	tx, err := s.repo.Deposit(ctx, walletID, amountCents, idemKey)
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
	tx, err := s.repo.Withdraw(ctx, walletID, amountCents, idemKey)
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
	tx, err := s.repo.Transfer(ctx, fromWalletID, toWalletID, amountCents, idemKey)
	if err != nil {
		return repository.Transaction{}, err
	}
	return tx, nil
}

// Exchange converts between the same user's wallets at quoted amounts.
// ponytail: no risk check - money stays with its owner. Add one if FX
// becomes a fraud vector (e.g. rate arbitrage on stale quotes).
func (s *WalletService) Exchange(ctx context.Context, userID, fromWalletID, toWalletID, fromCurrency, toCurrency string, amountOut, amountIn int64, idemKey string) (repository.Transaction, error) {
	if amountOut <= 0 || amountIn <= 0 {
		return repository.Transaction{}, ErrInvalidAmount
	}
	return s.repo.Exchange(ctx, fromWalletID, toWalletID, userID, fromCurrency, toCurrency, amountOut, amountIn, idemKey)
}

func (s *WalletService) ListTransactions(ctx context.Context, walletID string) ([]repository.Transaction, error) {
	return s.repo.ListTransactions(ctx, walletID)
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
	return s.repo.CreateHold(ctx, walletID, amountCents, idemKey, time.Now().Add(ttl))
}

func (s *WalletService) CaptureHold(ctx context.Context, holdID string, amountCents int64) (repository.Transaction, bool, error) {
	if amountCents <= 0 {
		return repository.Transaction{}, false, ErrInvalidAmount
	}
	tx, forced, err := s.repo.CaptureHold(ctx, holdID, amountCents)
	if err == nil && forced {
		s.logger.Warn("forced card capture beyond available balance", zap.String("hold_id", holdID), zap.Int64("amount_cents", amountCents))
	}
	return tx, forced, err
}

func (s *WalletService) ReleaseHold(ctx context.Context, holdID string) (repository.Hold, error) {
	return s.repo.ReleaseHold(ctx, holdID)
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
			if n, err := s.repo.ExpireHolds(ctx, 500); err != nil {
				s.logger.Error("expiring holds failed", zap.Error(err))
			} else if n > 0 {
				s.logger.Info("holds expired", zap.Int("count", n))
			}
		}
	}
}

func (s *WalletService) assessOutgoing(ctx context.Context, walletID, op string, amountCents int64, idemKey string) error {
	if s.risk.Client == nil {
		return nil
	}
	w, err := s.repo.GetByID(ctx, walletID)
	if err != nil {
		return err
	}
	return s.checkRisk(ctx, w.UserID, walletID, op, amountCents, idemKey)
}

func (s *WalletService) checkRisk(ctx context.Context, userID, walletID, op string, amountCents int64, idemKey string) error {
	callCtx, cancel := context.WithTimeout(ctx, riskBudget)
	defer cancel()
	resp, err := s.risk.Client.Assess(callCtx, &riskpb.AssessRequest{
		UserId: userID, WalletId: walletID, Operation: op, AmountCents: amountCents, IdempotencyKey: idemKey,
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
