package resilience

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestRetryUnaryInterceptor_RetriesOnlyTransientCodes(t *testing.T) {
	cases := []struct {
		name         string
		failCode     codes.Code
		wantAttempts int
	}{
		{"unavailable retries up to max", codes.Unavailable, 3},
		{"deadline exceeded retries up to max", codes.DeadlineExceeded, 3},
		{"invalid argument does not retry", codes.InvalidArgument, 1},
		{"not found does not retry", codes.NotFound, 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			attempts := 0
			invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
				attempts++
				return status.Error(tc.failCode, "boom")
			}

			interceptor := retryUnaryInterceptor(3)
			err := interceptor(context.Background(), "/test/Method", nil, nil, nil, invoker)

			if attempts != tc.wantAttempts {
				t.Errorf("attempts = %d, want %d", attempts, tc.wantAttempts)
			}
			if err == nil {
				t.Error("expected an error to be returned after exhausting attempts")
			}
		})
	}
}

func TestRetryUnaryInterceptor_StopsOnFirstSuccess(t *testing.T) {
	attempts := 0
	invoker := func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, opts ...grpc.CallOption) error {
		attempts++
		if attempts < 2 {
			return status.Error(codes.Unavailable, "transient")
		}
		return nil
	}

	interceptor := retryUnaryInterceptor(3)
	err := interceptor(context.Background(), "/test/Method", nil, nil, nil, invoker)

	if err != nil {
		t.Fatalf("expected eventual success, got %v", err)
	}
	if attempts != 2 {
		t.Errorf("attempts = %d, want 2 (fail once, then succeed)", attempts)
	}
}
