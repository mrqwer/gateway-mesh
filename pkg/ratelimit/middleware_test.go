package ratelimit

import (
	"context"
	"net/http"
	"net/http/httptest"
	"os"
	"testing"

	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
	"go.uber.org/zap"
)

// Two users behind one IP (corporate NAT) must not share a bucket.
func TestByKey_UsersBehindOneIPHaveSeparateBuckets(t *testing.T) {
	addr := os.Getenv("REDIS_ADDR")
	if addr == "" {
		addr = "localhost:6379"
	}
	rdb := redis.NewClient(&redis.Options{Addr: addr})
	if err := rdb.Ping(context.Background()).Err(); err != nil {
		t.Skipf("redis not available at %s: %v", addr, err)
	}
	defer func() { _ = rdb.Close() }()

	gin.SetMode(gin.TestMode)
	l := NewLimiter(rdb, 1, 1) // one request, then empty for ~1s
	r := gin.New()
	r.Use(func(c *gin.Context) { c.Set("userID", c.GetHeader("X-User")) })
	r.Use(l.GinMiddleware(zap.NewNop(), ByKey("userID")))
	r.GET("/", func(c *gin.Context) { c.Status(http.StatusOK) })

	call := func(user string) int {
		req := httptest.NewRequest(http.MethodGet, "/", nil)
		req.RemoteAddr = "203.0.113.7:1234" // same IP for everyone
		req.Header.Set("X-User", user)
		w := httptest.NewRecorder()
		r.ServeHTTP(w, req)
		return w.Code
	}
	alice, bob := uuid.NewString(), uuid.NewString()
	if got := call(alice); got != http.StatusOK {
		t.Fatalf("alice first: %d", got)
	}
	if got := call(alice); got != http.StatusTooManyRequests {
		t.Fatalf("alice second: %d, want 429", got)
	}
	if got := call(bob); got != http.StatusOK {
		t.Fatalf("bob behind the same IP: %d, want 200 (own bucket)", got)
	}
}
