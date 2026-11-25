package service

import (
	"context"
	"errors"

	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/wallet/repository"
	"github.com/mrqwer/gateway-mesh/pkg/events"
)

var ErrInvalidAmount = errors.New("amount must be positive")

type Publisher interface {
	Publish(ctx context.Context, eventType, aggregateID, traceID string, data any) error
}

type WalletService struct {
	repo      *repository.WalletRepository
	publisher Publisher
	logger    *zap.Logger
}

func NewWalletService(repo *repository.WalletRepository, publisher Publisher, logger *zap.Logger) *WalletService {
	return &WalletService{repo: repo, publisher: publisher, logger: logger}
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
	s.publishTxEvent(ctx, tx)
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
	s.publishTxEvent(ctx, tx)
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
	s.publishTxEvent(ctx, tx)
	return tx, nil
}

func (s *WalletService) ListTransactions(ctx context.Context, walletID string) ([]repository.Transaction, error) {
	return s.repo.ListTransactions(ctx, walletID)
}

func (s *WalletService) publishTxEvent(ctx context.Context, tx repository.Transaction) {
	payload := events.WalletTxCompletedPayload{
		WalletID:      tx.WalletID,
		Type:          tx.Type,
		AmountCents:   tx.AmountCents,
		BalanceCents:  tx.BalanceAfterCents,
		TransactionID: tx.ID,
	}
	if err := s.publisher.Publish(ctx, events.TypeWalletTxCompleted, tx.WalletID, "", payload); err != nil {
		s.logger.Warn("failed to publish wallet.transaction_completed event",
			zap.String("transaction_id", tx.ID), zap.Error(err))
	}
}
