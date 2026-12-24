package resilience

import (
	"context"
	"testing"

	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// Business answers ("insufficient funds", "not found", risk decline) are a
// healthy dependency saying no. If they trip the breaker, one user's
// failing withdraws cut every user off from wallet-service.
func TestBreaker_BusinessErrorsDoNotTrip(t *testing.T) {
	call := breakerUnaryInterceptor(NewBreaker("test"))
	invoke := func(code codes.Code) error {
		return call(context.Background(), "/m", nil, nil, &grpc.ClientConn{},
			func(context.Context, string, any, any, *grpc.ClientConn, ...grpc.CallOption) error {
				return status.Error(code, "x")
			})
	}
	for i := 0; i < 50; i++ {
		for _, c := range []codes.Code{codes.FailedPrecondition, codes.NotFound, codes.PermissionDenied, codes.InvalidArgument, codes.AlreadyExists} {
			if got := status.Code(invoke(c)); got != c {
				t.Fatalf("after %d business errors the breaker answered %v instead of passing %v through", i, got, c)
			}
		}
	}
	for i := 0; i < 5; i++ {
		_ = invoke(codes.Unavailable)
	}
	if err := invoke(codes.OK); status.Code(err) != codes.Unavailable {
		t.Fatalf("5 consecutive Unavailable did not open the breaker: %v", err)
	}
}
