package handlers

import (
	"context"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/internal/gateway/middleware"
	"github.com/mrqwer/gateway-mesh/pkg/apperr"
)

// requestTimeout bounds every downstream gRPC call issued from an HTTP
// handler. It's independent of resilience.DialService's own per-attempt
// timeout: this is the end-to-end budget for the whole request, retries
// included.
const requestTimeout = 8 * time.Second

func withTimeout(c *gin.Context) (context.Context, context.CancelFunc) {
	return context.WithTimeout(c.Request.Context(), requestTimeout)
}

// idempotencyKey reads the client-supplied Idempotency-Key header (Stripe
// convention). Empty means "no dedup" - the mutation still succeeds, it
// just isn't safe to blindly retry. Client keys are namespaced so they can
// never collide with keys services derive for themselves ("payment:<id>",
// "payout:<id>", "fx:<id>", ...).
func idempotencyKey(c *gin.Context) string {
	if k := c.GetHeader("Idempotency-Key"); k != "" {
		return "client:" + k
	}
	return ""
}

// requireOwner aborts the request with 403 unless resourceUserID matches
// the caller's own JWT-authenticated identity. Every "fetch/mutate a
// specific resource by ID" handler calls this before acting on it - a
// wallet or invoice ID alone is not authorization to touch it.
func requireOwner(c *gin.Context, resourceUserID string) bool {
	if resourceUserID != middleware.CurrentUserID(c) {
		apperr.Write(c, apperr.Forbidden("you do not own this resource"))
		return false
	}
	return true
}
