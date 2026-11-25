package service

import (
	"context"
	"errors"
	"testing"

	"go.uber.org/zap"
)

// TestWalletService_RejectsNonPositiveAmount guards the one piece of wallet
// business logic that lives outside the database: amount validation.
// Ledger correctness (idempotency, insufficient-funds, deadlock-safe
// transfer ordering) is exercised against a real Postgres by
// scripts/smoke_test.sh - unit-faking the repository would test the mock,
// not the SQL that actually has to be correct.
func TestWalletService_RejectsNonPositiveAmount(t *testing.T) {
	svc := &WalletService{logger: zap.NewNop()}
	ctx := context.Background()

	for _, amount := range []int64{0, -1, -100} {
		if _, err := svc.Deposit(ctx, "wallet-1", amount, ""); !errors.Is(err, ErrInvalidAmount) {
			t.Errorf("Deposit(%d) error = %v, want ErrInvalidAmount", amount, err)
		}
		if _, err := svc.Withdraw(ctx, "wallet-1", amount, ""); !errors.Is(err, ErrInvalidAmount) {
			t.Errorf("Withdraw(%d) error = %v, want ErrInvalidAmount", amount, err)
		}
		if _, err := svc.Transfer(ctx, "wallet-1", "wallet-2", amount, ""); !errors.Is(err, ErrInvalidAmount) {
			t.Errorf("Transfer(%d) error = %v, want ErrInvalidAmount", amount, err)
		}
	}
}
