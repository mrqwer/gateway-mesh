package authtoken

import (
	"context"
	"os"
	"testing"
	"time"

	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

func TestRevocation(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	ctx := context.Background()
	if err := rdb.Ping(ctx).Err(); err != nil {
		t.Skipf("no Redis at %s: %v", addr, err)
	}
	r := NewRevocations(rdb)
	user := uuid.NewString()
	issue := func() Claims {
		raw, _ := Issue("s", Refresh, user, "a@b.c", 0, time.Hour)
		c, err := Parse("s", raw, Refresh)
		if err != nil {
			t.Fatal(err)
		}
		return c
	}

	a, b := issue(), issue()
	if _, err := Parse("s", mustIssue(t, Access, user), Refresh); err == nil {
		t.Fatal("access token parsed as refresh")
	}
	if r.Check(ctx, a) != nil || r.Check(ctx, b) != nil {
		t.Fatal("fresh tokens refused")
	}
	// Logout of one session leaves the other.
	if err := r.Revoke(ctx, a); err != nil {
		t.Fatal(err)
	}
	if r.Check(ctx, a) == nil || r.Check(ctx, b) != nil {
		t.Fatal("single revoke")
	}
	// Logout everywhere kills the rest; tokens issued after carry the new
	// generation and work.
	if err := r.RevokeAll(ctx, user); err != nil {
		t.Fatal(err)
	}
	if r.Check(ctx, b) == nil {
		t.Fatal("revoke all left a token alive")
	}
	gen, _ := r.Generation(ctx, user)
	raw, _ := Issue("s", Refresh, user, "a@b.c", gen, time.Hour)
	c, _ := Parse("s", raw, Refresh)
	if r.Check(ctx, c) != nil {
		t.Fatal("token issued after logout-all refused")
	}
}

func mustIssue(t *testing.T, typ, user string) string {
	raw, err := Issue("s", typ, user, "a@b.c", 0, time.Hour)
	if err != nil {
		t.Fatal(err)
	}
	return raw
}
