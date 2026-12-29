package middleware

import (
	"context"
	"net/http"
	"strings"
	"time"

	"github.com/gin-gonic/gin"

	"github.com/mrqwer/gateway-mesh/pkg/authtoken"
	"github.com/mrqwer/gateway-mesh/pkg/resilience"
)

// Generations reads a user's token generation (authtoken.Revocations).
type Generations interface {
	Generation(ctx context.Context, userID string) (int64, error)
}

const revocationBudget = 50 * time.Millisecond

// JWTAuth accepts access tokens issued by auth-service (never refresh
// tokens) whose generation is still the user's: "log out everywhere"
// takes effect on the next request, not when the token expires. gens nil
// skips that check.
//
// Redis down: the check fails open (breaker, like the rate limiter). An
// access token lives 15 minutes, so the worst case is a logged-out token
// working until then during an outage; failing closed would log every
// user out instead.
func JWTAuth(secret string, gens Generations) gin.HandlerFunc {
	breaker := resilience.NewBreaker("redis-revocation")
	return func(c *gin.Context) {
		authHeader := c.GetHeader("Authorization")
		if authHeader == "" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": gin.H{"code": "MISSING_AUTH_HEADER", "message": "Authorization header required"}})
			return
		}

		parts := strings.SplitN(authHeader, " ", 2)
		if len(parts) != 2 || parts[0] != "Bearer" {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": gin.H{"code": "INVALID_AUTH_FORMAT", "message": "expected \"Bearer <token>\""}})
			return
		}

		claims, err := authtoken.Parse(secret, parts[1], authtoken.Access)
		if err != nil {
			c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": gin.H{"code": "INVALID_TOKEN", "message": "invalid or expired token"}})
			return
		}

		if gens != nil {
			gen, err := breaker.Execute(func() (any, error) {
				ctx, cancel := context.WithTimeout(c.Request.Context(), revocationBudget)
				defer cancel()
				return gens.Generation(ctx, claims.UserID)
			})
			if err == nil && gen.(int64) != claims.Gen {
				c.AbortWithStatusJSON(http.StatusUnauthorized, gin.H{"error": gin.H{"code": "TOKEN_REVOKED", "message": "session ended, log in again"}})
				return
			}
		}

		c.Set("userID", claims.UserID)
		c.Set("email", claims.Email)
		c.Next()
	}
}

// CurrentUserID reads the caller's identity set by JWTAuth. Every
// "resource owner" check in the gateway goes through this - never trust a
// client-supplied user_id in a request body/path for "my own resource"
// endpoints.
func CurrentUserID(c *gin.Context) string {
	v, _ := c.Get("userID")
	s, _ := v.(string)
	return s
}
