package ratelimit

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"go.uber.org/zap"
)

// ByIP keys the bucket by client IP (unauthenticated routes).
func ByIP(c *gin.Context) string { return "ip:" + c.ClientIP() }

// ByKey keys the bucket by a value an earlier middleware put in the gin
// context (e.g. the authenticated user id), falling back to the IP.
func ByKey(ctxKey string) func(*gin.Context) string {
	return func(c *gin.Context) string {
		if v := c.GetString(ctxKey); v != "" {
			return "user:" + v
		}
		return ByIP(c)
	}
}

// GinMiddleware rate-limits by the bucket key returns.
func (l *Limiter) GinMiddleware(logger *zap.Logger, key func(*gin.Context) string) gin.HandlerFunc {
	return func(c *gin.Context) {
		allowed, err := l.Allow(c.Request.Context(), key(c))
		if err != nil {
			logger.Warn("rate limiter check failed, failing open", zap.Error(err))
		}
		if !allowed {
			c.AbortWithStatusJSON(http.StatusTooManyRequests, gin.H{"error": gin.H{
				"code":    "RATE_LIMIT_EXCEEDED",
				"message": "too many requests, slow down",
			}})
			return
		}
		c.Next()
	}
}
