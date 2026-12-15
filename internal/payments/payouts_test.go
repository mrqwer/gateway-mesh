package payments

import (
	"context"
	"testing"

	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// A wrong "final" here either strands debited money (unknown treated as
// refused) or retries a refusal forever, so pin the classification.
func TestDebitRefused(t *testing.T) {
	cases := []struct {
		err    error
		reason string
		final  bool
	}{
		{status.Error(codes.FailedPrecondition, "insufficient funds"), "insufficient_funds", true},
		{status.Error(codes.PermissionDenied, "risk"), "declined_by_risk", true},
		{status.Error(codes.NotFound, "wallet"), "invalid_wallet", true},
		{status.Error(codes.Unavailable, "risk check unavailable"), "", false},
		{status.Error(codes.DeadlineExceeded, "slow"), "", false},
		{context.DeadlineExceeded, "", false},
		{nil, "", false},
	}
	for _, tc := range cases {
		if reason, final := debitRefused(tc.err); reason != tc.reason || final != tc.final {
			t.Errorf("debitRefused(%v) = %q, %v; want %q, %v", tc.err, reason, final, tc.reason, tc.final)
		}
	}
}
