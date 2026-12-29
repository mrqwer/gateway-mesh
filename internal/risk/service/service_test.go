package service

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/internal/fx"
	"github.com/mrqwer/gateway-mesh/internal/risk/repository"
)

// fakeStore stands in for Postgres; the rule logic under test is the
// ordering and the Lua script, which runs against a real Redis.
type fakeStore struct {
	blocked map[string]string
	denials map[string]string // idemKey -> reason
}

func (f *fakeStore) BlockReason(_ context.Context, userID string) (string, error) {
	return f.blocked[userID], nil
}

func (f *fakeStore) RecordDenial(_ context.Context, d repository.Decision, idemKey string) (string, error) {
	f.denials[idemKey] = d.Reason
	return "decision-" + idemKey, nil
}

// realRedis connects to REDIS_ADDR (default localhost:6379, which
// `make docker-up` publishes; CI runs a Redis service container).
func realRedis(t *testing.T) *redis.Client {
	t.Helper()
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx, cancel := context.WithTimeout(context.Background(), time.Second)
	defer cancel()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("no Redis at %s (%v): the limit script needs a real one", addr, err)
	}
	t.Cleanup(func() { _ = rdb.Close() })
	return rdb
}

func TestAssess_RulesAndIdempotency(t *testing.T) {
	rdb := realRedis(t)
	store := &fakeStore{blocked: map[string]string{}, denials: map[string]string{}}
	svc := NewRiskService(store, rdb, Limits{MaxSingleCents: 1000, MaxOpsPerMinute: 3, MaxDailyCents: 2500}, zap.NewNop())
	// Pin the clock mid-minute so the test can't straddle a window boundary.
	svc.now = func() time.Time { return time.Date(2030, 1, 2, 3, 4, 30, 0, time.UTC) }
	ctx := context.Background()
	user := uuid.NewString()

	assess := func(amount int64, key string) Result {
		t.Helper()
		r, err := svc.Assess(ctx, Assessment{UserID: user, WalletID: "w1", Operation: "withdraw", AmountCents: amount, IdempotencyKey: key})
		if err != nil {
			t.Fatalf("assess(%d, %s): %v", amount, key, err)
		}
		return r
	}

	if r := assess(1001, "big"); r.Allowed || r.Reason != "amount_limit" {
		t.Fatalf("over single limit: got %+v, want amount_limit", r)
	}
	if r := assess(900, "a"); !r.Allowed {
		t.Fatalf("first op denied: %+v", r)
	}
	// Retry of the same operation: same answer, quota not spent again.
	if r := assess(900, "a"); !r.Allowed {
		t.Fatalf("retry denied: %+v", r)
	}
	if r := assess(900, "b"); !r.Allowed {
		t.Fatalf("second op denied: %+v", r)
	}
	// 900+900+900 > 2500 daily
	if r := assess(900, "c"); r.Allowed || r.Reason != "daily_limit" {
		t.Fatalf("daily limit: got %+v", r)
	}
	if r := assess(10, "d"); !r.Allowed {
		t.Fatalf("third op denied: %+v", r) // ops: a, b, d = 3 (c was denied, uses no quota)
	}
	if r := assess(10, "e"); r.Allowed || r.Reason != "velocity" {
		t.Fatalf("velocity: got %+v", r)
	}

	store.blocked[user] = "fraud ring"
	if r := assess(1, "f"); r.Allowed || r.Reason != "blocked" {
		t.Fatalf("blocked user: got %+v", r)
	}
	if len(store.denials) != 4 { // big, c, e, f
		t.Fatalf("recorded %d denials, want 4: %v", len(store.denials), store.denials)
	}
}

// Limits are USD: ¥150000 ($955) passes a $1000 single limit that 150000
// "cents" would fail, 1.000 KWD ($3.26) is not read as 1000 cents, and a
// currency without a rate is refused, not waved through as USD.
func TestAssess_ValuesOtherCurrenciesInUSD(t *testing.T) {
	rdb := realRedis(t)
	rates, _ := fx.ParseRates("JPY=157,KWD=0.307", 0)
	store := &fakeStore{blocked: map[string]string{}, denials: map[string]string{}}
	svc := NewRiskService(store, rdb, Limits{MaxSingleCents: 100_000, MaxOpsPerMinute: 100, MaxDailyCents: 1_000_000, Rates: rates}, zap.NewNop())
	ctx := context.Background()
	user := uuid.NewString()
	for _, c := range []struct {
		cur    string
		amount int64
		reason string
	}{
		{"JPY", 150_000, ""},
		{"JPY", 160_000, "amount_limit"}, // $1019
		{"KWD", 1_000, ""},
		{"XYZ", 1, "unknown_currency"},
		{"", 100_001, "amount_limit"}, // no currency = USD
	} {
		r, err := svc.Assess(ctx, Assessment{UserID: user, WalletID: "w1", Operation: "exchange", Currency: c.cur, AmountCents: c.amount, IdempotencyKey: uuid.NewString()})
		if err != nil || r.Allowed != (c.reason == "") || r.Reason != c.reason {
			t.Errorf("%s %d: %+v %v, want reason %q", c.cur, c.amount, r, err, c.reason)
		}
	}
}
