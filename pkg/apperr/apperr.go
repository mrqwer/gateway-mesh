// Package apperr is the gateway's edge error model: it maps internal gRPC
// statuses to a stable, versioned external JSON shape so client code never
// has to parse gRPC codes and so raw infrastructure errors (DB DSNs,
// internal hostnames, stack traces) never leak past the edge.
package apperr

import (
	"net/http"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

type Body struct {
	Error struct {
		Code      string `json:"code"`
		Message   string `json:"message"`
		RequestID string `json:"request_id,omitempty"`
	} `json:"error"`
}

var grpcToHTTP = map[codes.Code]struct {
	status int
	code   string
	public bool // if false, the internal message is replaced with a generic one
}{
	codes.InvalidArgument:    {http.StatusBadRequest, "INVALID_ARGUMENT", true},
	codes.NotFound:           {http.StatusNotFound, "NOT_FOUND", true},
	codes.AlreadyExists:      {http.StatusConflict, "ALREADY_EXISTS", true},
	codes.Unauthenticated:    {http.StatusUnauthorized, "UNAUTHENTICATED", true},
	codes.PermissionDenied:   {http.StatusForbidden, "PERMISSION_DENIED", true},
	codes.ResourceExhausted:  {http.StatusTooManyRequests, "RATE_LIMITED", true},
	codes.FailedPrecondition: {http.StatusConflict, "FAILED_PRECONDITION", true},
	codes.DeadlineExceeded:   {http.StatusGatewayTimeout, "UPSTREAM_TIMEOUT", false},
	codes.Unavailable:        {http.StatusServiceUnavailable, "UPSTREAM_UNAVAILABLE", false},
}

// Forbidden builds a gRPC-status-shaped error for gateway-local authorization
// failures (e.g. "you don't own this wallet") that never touched a
// downstream service, so Write can map it through the same table as every
// other error.
func Forbidden(msg string) error {
	return status.Error(codes.PermissionDenied, msg)
}

// BadRequest builds a gRPC-status-shaped error for gateway-local input
// validation failures (malformed JSON, missing required field) that never
// reached a downstream service.
func BadRequest(msg string) error {
	return status.Error(codes.InvalidArgument, msg)
}

// Write renders err (typically returned from a gRPC client call) as the
// standardized error envelope and aborts the Gin context with the mapped
// HTTP status.
func Write(c *gin.Context, err error) {
	st, ok := status.FromError(err)
	if !ok {
		// A bare context error (the request's deadline passed inside the
		// retry loop) is a timeout - outcome unknown, retry with the same
		// Idempotency-Key - not an internal error.
		st = status.FromContextError(err)
	}
	mapping, known := grpcToHTTP[st.Code()]

	body := Body{}
	if reqID, ok := c.Get("request_id"); ok {
		body.Error.RequestID, _ = reqID.(string)
	}
	if !known {
		body.Error.Code = "INTERNAL"
		body.Error.Message = "internal error"
		c.AbortWithStatusJSON(http.StatusInternalServerError, body)
		return
	}

	body.Error.Code = mapping.code
	if mapping.public {
		body.Error.Message = st.Message()
	} else {
		body.Error.Message = mapping.code
	}
	c.AbortWithStatusJSON(mapping.status, body)
}
