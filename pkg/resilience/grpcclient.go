package resilience

import (
	"context"
	"fmt"
	"math/rand"
	"time"

	"github.com/sony/gobreaker/v2"
	"go.opentelemetry.io/contrib/instrumentation/google.golang.org/grpc/otelgrpc"
	"go.uber.org/zap"
	"google.golang.org/grpc"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/credentials/insecure"
	"google.golang.org/grpc/keepalive"
	"google.golang.org/grpc/status"
)

// defaultCallTimeout bounds any outbound RPC that doesn't already carry a
// deadline. Per-request path budgets should set their own via
// context.WithTimeout upstream (e.g. the gateway's request timeout); this
// is the last-resort ceiling so nothing can block a goroutine forever.
const defaultCallTimeout = 5 * time.Second

var retriableCodes = map[codes.Code]bool{
	codes.Unavailable:       true,
	codes.DeadlineExceeded:  true,
	codes.ResourceExhausted: true,
}

// breakerUnaryInterceptor short-circuits calls to a dependency that is
// already failing instead of piling up more timeouts on top of it.
func breakerUnaryInterceptor(cb *gobreaker.CircuitBreaker[any]) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		_, err := cb.Execute(func() (any, error) {
			return nil, invoker(ctx, method, req, reply, cc, opts...)
		})
		if err == gobreaker.ErrOpenState || err == gobreaker.ErrTooManyRequests {
			return status.Errorf(codes.Unavailable, "circuit breaker open for %s: %v", cc.Target(), err)
		}
		return err
	}
}

// retryUnaryInterceptor retries only the error classes that indicate a
// transient problem (overload, downstream restart, brief network blip).
// Application errors (InvalidArgument, NotFound, ...) pass straight
// through - retrying those would just repeat the same mistake.
func retryUnaryInterceptor(maxAttempts int) grpc.UnaryClientInterceptor {
	return func(ctx context.Context, method string, req, reply any, cc *grpc.ClientConn, invoker grpc.UnaryInvoker, opts ...grpc.CallOption) error {
		var lastErr error
		for attempt := 0; attempt < maxAttempts; attempt++ {
			callCtx := ctx
			var cancel context.CancelFunc
			if _, hasDeadline := ctx.Deadline(); !hasDeadline {
				callCtx, cancel = context.WithTimeout(ctx, defaultCallTimeout)
			}

			lastErr = invoker(callCtx, method, req, reply, cc, opts...)
			if cancel != nil {
				cancel()
			}

			if lastErr == nil || !retriableCodes[status.Code(lastErr)] {
				return lastErr
			}
			if attempt == maxAttempts-1 {
				break
			}

			backoff := time.Duration(1<<attempt) * 50 * time.Millisecond
			jitter := time.Duration(rand.Int63n(int64(backoff) + 1))
			select {
			case <-time.After(backoff + jitter):
			case <-ctx.Done():
				return ctx.Err()
			}
		}
		return fmt.Errorf("%s: exhausted %d attempts: %w", method, maxAttempts, lastErr)
	}
}

// DialService opens a production-shaped gRPC client connection: keepalive
// tuned for a service mesh, OpenTelemetry propagation, retry with backoff,
// and a circuit breaker - the same stack for every inter-service call in
// the mesh (gateway -> auth/user/wallet/billing/..., auth -> user,
// billing -> wallet).
func DialService(ctx context.Context, target, breakerName string, logger *zap.Logger, extra ...grpc.DialOption) (*grpc.ClientConn, error) {
	cb := NewBreaker(breakerName)

	opts := append([]grpc.DialOption{
		grpc.WithTransportCredentials(insecure.NewCredentials()),
		// Spread calls across every resolved replica. The default
		// (pick_first) pins one long-lived HTTP/2 connection to a single
		// instance, so adding replicas would add zero capacity.
		grpc.WithDefaultServiceConfig(`{"loadBalancingConfig":[{"round_robin":{}}]}`),
		grpc.WithStatsHandler(otelgrpc.NewClientHandler()),
		grpc.WithKeepaliveParams(keepalive.ClientParameters{
			Time:                10 * time.Second,
			Timeout:             5 * time.Second,
			PermitWithoutStream: true,
		}),
		grpc.WithChainUnaryInterceptor(
			retryUnaryInterceptor(3),
			breakerUnaryInterceptor(cb),
		),
	}, extra...)

	conn, err := grpc.NewClient(target, opts...)
	if err != nil {
		return nil, fmt.Errorf("dial %s: %w", target, err)
	}

	logger.Info("gRPC client ready", zap.String("target", target), zap.String("breaker", breakerName))
	return conn, nil
}
