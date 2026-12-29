package service

import (
	"context"
	"errors"
	"testing"

	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	riskpb "github.com/mrqwer/gateway-mesh/proto/risk"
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

type fakeRisk struct {
	riskpb.RiskServiceClient // only Assess is used
	resp                     *riskpb.AssessResponse
	err                      error
}

func (f fakeRisk) Assess(context.Context, *riskpb.AssessRequest, ...grpc.CallOption) (*riskpb.AssessResponse, error) {
	return f.resp, f.err
}

func TestCheckRisk_DecisionAndFailPolicy(t *testing.T) {
	down := status.Error(codes.Unavailable, "risk-service down")
	cases := []struct {
		name   string
		risk   fakeRisk
		amount int64
		want   error
	}{
		{"allowed", fakeRisk{resp: &riskpb.AssessResponse{Allowed: true}}, 5_000_000, nil},
		{"denied", fakeRisk{resp: &riskpb.AssessResponse{Allowed: false, Reason: "velocity"}}, 100, ErrRiskDenied},
		{"down, small amount fails open", fakeRisk{err: down}, 10_000, nil},
		{"down, large amount fails closed", fakeRisk{err: down}, 10_001, ErrRiskUnavailable},
	}
	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			svc := &WalletService{risk: RiskPolicy{Client: tc.risk, FailOpenMaxCents: 10_000}, logger: zap.NewNop()}
			err := svc.checkRisk(context.Background(), "u1", "w1", "USD", "withdraw", tc.amount, "k1")
			if !errors.Is(err, tc.want) || (tc.want == nil && err != nil) {
				t.Fatalf("checkRisk() = %v, want %v", err, tc.want)
			}
		})
	}
}
