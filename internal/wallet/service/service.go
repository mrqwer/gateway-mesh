package service

import (
	"context"
	"errors"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
)

var ErrInvalidAmount = errors.New("amount must be positive")

type WalletService struct {
	repo   *repository.WalletRepository
	logger *zap.Logger
}

func NewWalletService(repo *repository.WalletRepository, logger *zap.Logger) *WalletService {
	return &WalletService{repo: repo, logger: logger}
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
	tx, err := s.repo.Transfer(ctx, fromWalletID, toWalletID, amountCents, idemKey)
	if err != nil {
		return repository.Transaction{}, err
	}
	return tx, nil
}

func (s *WalletService) ListTransactions(ctx context.Context, walletID string) ([]repository.Transaction, error) {
	return s.repo.ListTransactions(ctx, walletID)
}
