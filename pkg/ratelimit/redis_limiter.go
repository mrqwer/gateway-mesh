// Package ratelimit implements a distributed token-bucket rate limiter
// backed by Redis. Why Redis instead of the in-memory per-IP limiter this
// replaced: the gateway is meant to scale horizontally (README "Horizontal
// scaling for stateless components"). An in-memory limiter's state lives
// inside one gateway pod, so with N replicas behind a load balancer a
// client actually gets N times its intended quota, split unevenly by
// whichever pod happens to handle each request. A shared Redis-backed
// bucket gives every replica the same view of the client's remaining
// quota, so the limit holds regardless of how many gateway pods are
// running - the property you actually want at "millions of requests"
// scale.
package ratelimit

import (
	"context"
	_ "embed"
	"errors"
	"fmt"
	"time"

	"github.com/redis/go-redis/v9"
	"github.com/sony/gobreaker/v2"

	"github.com/mrqwer/gateway-mesh/pkg/resilience"
)

// checkBudget caps what the limiter may add to any request. It guards the
// API, it is not part of it: a slow or dead Redis must cost at most this.
const checkBudget = 50 * time.Millisecond

//go:embed token_bucket.lua
var tokenBucketScript string

// Limiter enforces a token bucket per key (user or client IP) with capacity
// burstSize, refilling at rps tokens/second. The bucket state (current
// tokens + last refill time) lives in one Redis hash per key; the whole
// check-and-decrement happens in a single Lua script so concurrent
// requests from the same client, hitting different gateway replicas
// simultaneously, still serialize correctly through Redis instead of
// racing on a read-then-write.
type Limiter struct {
	client    *redis.Client
	rps       float64
	burstSize int
	script    *redis.Script
	// Once Redis is known to be down, stop paying checkBudget on every
	// request: the open breaker fails open instantly and re-probes Redis
	// after its cooldown.
	breaker *gobreaker.CircuitBreaker[any]
}

func NewLimiter(client *redis.Client, rps, burstSize int) *Limiter {
	return &Limiter{
		client:    client,
		rps:       float64(rps),
		burstSize: burstSize,
		script:    redis.NewScript(tokenBucketScript),
		breaker:   resilience.NewBreaker("redis-ratelimit"),
	}
}

// Allow reports whether the request identified by key may proceed. On any
// Redis error it fails open (allows the request) and returns the error for
// logging - an outage of the limiter must not turn into a full traffic
// outage. While the breaker is open it allows silently and immediately.
func (l *Limiter) Allow(ctx context.Context, key string) (bool, error) {
	res, err := l.breaker.Execute(func() (any, error) {
		ctx, cancel := context.WithTimeout(ctx, checkBudget)
		defer cancel()
		now := float64(time.Now().UnixMilli()) / 1000.0
		return l.script.Run(ctx, l.client, []string{"ratelimit:" + key}, l.burstSize, l.rps, now).Int()
	})
	if errors.Is(err, gobreaker.ErrOpenState) || errors.Is(err, gobreaker.ErrTooManyRequests) {
		return true, nil
	}
	if err != nil {
		return true, fmt.Errorf("rate limit check: %w", err)
	}
	return res.(int) == 1, nil
}
