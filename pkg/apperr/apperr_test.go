package apperr

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/gin-gonic/gin"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"
)

func TestWrite_MapsKnownCodes(t *testing.T) {
	gin.SetMode(gin.TestMode)

	cases := []struct {
		name       string
		err        error
		wantStatus int
		wantCode   string
	}{
		{"not found", status.Error(codes.NotFound, "x"), http.StatusNotFound, "NOT_FOUND"},
		// Retry gives up with the bare context error when the request's
		// deadline passes: still a timeout (outcome unknown), not a 500.
		{"bare deadline", fmt.Errorf("retry: %w", context.DeadlineExceeded), http.StatusGatewayTimeout, "UPSTREAM_TIMEOUT"},
		{"already exists", status.Error(codes.AlreadyExists, "x"), http.StatusConflict, "ALREADY_EXISTS"},
		{"invalid argument", status.Error(codes.InvalidArgument, "x"), http.StatusBadRequest, "INVALID_ARGUMENT"},
		{"unauthenticated", status.Error(codes.Unauthenticated, "x"), http.StatusUnauthorized, "UNAUTHENTICATED"},
		{"permission denied", status.Error(codes.PermissionDenied, "x"), http.StatusForbidden, "PERMISSION_DENIED"},
		{"failed precondition", status.Error(codes.FailedPrecondition, "x"), http.StatusConflict, "FAILED_PRECONDITION"},
		{"resource exhausted", status.Error(codes.ResourceExhausted, "x"), http.StatusTooManyRequests, "RATE_LIMITED"},
		// Unknown/Internal must NEVER leak the raw message - only the generic shape.
		{"internal (unmapped)", status.Error(codes.Internal, "raw db dsn leaked here"), http.StatusInternalServerError, "INTERNAL"},
		{"plain go error (no status)", errNotAStatus{}, http.StatusInternalServerError, "INTERNAL"},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			w := httptest.NewRecorder()
			c, _ := gin.CreateTestContext(w)
			c.Request = httptest.NewRequest(http.MethodGet, "/", nil)

			Write(c, tc.err)

			if w.Code != tc.wantStatus {
				t.Fatalf("status = %d, want %d", w.Code, tc.wantStatus)
			}
			if got := w.Body.String(); !strings.Contains(got, tc.wantCode) {
				t.Fatalf("body = %q, want to contain code %q", got, tc.wantCode)
			}
		})
	}
}

func TestWrite_InternalNeverLeaksMessage(t *testing.T) {
	gin.SetMode(gin.TestMode)
	w := httptest.NewRecorder()
	c, _ := gin.CreateTestContext(w)
	c.Request = httptest.NewRequest(http.MethodGet, "/", nil)

	Write(c, status.Error(codes.Internal, "postgres://user:hunter2@internal-db:5432/prod"))

	if strings.Contains(w.Body.String(), "hunter2") {
		t.Fatalf("internal error leaked raw message: %s", w.Body.String())
	}
}

type errNotAStatus struct{}

func (errNotAStatus) Error() string { return "boom" }
