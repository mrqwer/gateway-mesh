// Package resilience provides the client-side reliability pattern every
// inter-service gRPC call goes through: bounded timeout, jittered retry on
// transient failures, and a circuit breaker that stops hammering a
// dependency that is already down. See docs/OPERATIONS.md "Resilience"
// section for the failure scenarios this is designed against.
package resilience

import (
	"time"

	"github.com/sony/gobreaker/v2"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

// dependencyFailure lists the codes that mean "the dependency is unwell".
// Everything else - FailedPrecondition (insufficient funds), NotFound,
// PermissionDenied (risk decline), InvalidArgument, AlreadyExists - is a
// healthy service answering no. Counting those as failures let one user's
// failing withdraws open the breaker and cut every user off from
// wallet-service for 10s.
var dependencyFailure = map[codes.Code]bool{
	codes.Unavailable:       true,
	codes.DeadlineExceeded:  true,
	codes.ResourceExhausted: true,
	codes.Internal:          true,
	codes.Unknown:           true,
	codes.DataLoss:          true,
}

// NewBreaker builds a per-dependency circuit breaker. It trips to Open
// after 5 consecutive failures (or a >=50% failure rate with at least 10
// samples in the rolling window), then allows a handful of probe requests
// through in Half-Open state after a 10s cooldown.
func NewBreaker(name string) *gobreaker.CircuitBreaker[any] {
	settings := gobreaker.Settings{
		Name:        name,
		MaxRequests: 3,
		Interval:    30 * time.Second,
		Timeout:     10 * time.Second,
		IsSuccessful: func(err error) bool {
			return err == nil || !dependencyFailure[status.Code(err)]
		},
		ReadyToTrip: func(counts gobreaker.Counts) bool {
			if counts.ConsecutiveFailures >= 5 {
				return true
			}
			return counts.Requests >= 10 && float64(counts.TotalFailures)/float64(counts.Requests) >= 0.5
		},
	}
	return gobreaker.NewCircuitBreaker[any](settings)
}
