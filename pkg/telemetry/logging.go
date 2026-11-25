package telemetry

import (
	"github.com/gin-gonic/gin"
	"github.com/google/uuid"
	"go.uber.org/zap"
	"go.uber.org/zap/zapcore"
)

// NewLogger centralizes the zap construction that used to be copy-pasted
// (with slightly different behavior) into every cmd/*/main.go.
func NewLogger(serviceName, level, environment string) (*zap.Logger, error) {
	var cfg zap.Config
	if environment == "production" {
		cfg = zap.NewProductionConfig()
	} else {
		cfg = zap.NewDevelopmentConfig()
	}

	if lvl, err := zapcore.ParseLevel(level); err == nil {
		cfg.Level = zap.NewAtomicLevelAt(lvl)
	}

	logger, err := cfg.Build()
	if err != nil {
		return nil, err
	}
	return logger.With(zap.String("service", serviceName)), nil
}

const RequestIDKey = "request_id"
const RequestIDHeader = "X-Request-ID"

// RequestIDMiddleware assigns a correlation ID to every inbound HTTP
// request (reusing an inbound X-Request-ID if the caller already set one)
// so gateway <-> service log lines can be joined by grep even without a
// full tracing backend.
func RequestIDMiddleware() gin.HandlerFunc {
	return func(c *gin.Context) {
		reqID := c.GetHeader(RequestIDHeader)
		if reqID == "" {
			reqID = uuid.NewString()
		}
		c.Set(RequestIDKey, reqID)
		c.Header(RequestIDHeader, reqID)
		c.Next()
	}
}
