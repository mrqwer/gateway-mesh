package middleware

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"testing"
	"time"

	"github.com/gin-gonic/gin"
	"github.com/golang-jwt/jwt/v5"
)

const testSecret = "test-secret"

func signToken(t *testing.T, claims jwt.MapClaims) string {
	t.Helper()
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, claims)
	s, err := token.SignedString([]byte(testSecret))
	if err != nil {
		t.Fatalf("sign token: %v", err)
	}
	return s
}

func runThroughMiddleware(t *testing.T, authHeader string) (*httptest.ResponseRecorder, string) {
	t.Helper()
	return runWith(t, authHeader, nil)
}

func runWith(t *testing.T, authHeader string, gens Generations) (*httptest.ResponseRecorder, string) {
	t.Helper()
	gin.SetMode(gin.TestMode)

	var seenUserID string
	router := gin.New()
	router.Use(JWTAuth(testSecret, gens))
	router.GET("/protected", func(c *gin.Context) {
		seenUserID = CurrentUserID(c)
		c.Status(http.StatusOK)
	})

	req := httptest.NewRequest(http.MethodGet, "/protected", nil)
	if authHeader != "" {
		req.Header.Set("Authorization", authHeader)
	}
	w := httptest.NewRecorder()
	router.ServeHTTP(w, req)
	return w, seenUserID
}

func TestJWTAuth_ValidToken(t *testing.T) {
	token := signToken(t, jwt.MapClaims{
		"user_id": "user-123",
		"email":   "alice@example.com",
		"typ":     "access",
		"exp":     time.Now().Add(time.Hour).Unix(),
	})

	w, userID := runThroughMiddleware(t, "Bearer "+token)

	if w.Code != http.StatusOK {
		t.Fatalf("status = %d, want 200; body = %s", w.Code, w.Body.String())
	}
	if userID != "user-123" {
		t.Errorf("CurrentUserID = %q, want %q", userID, "user-123")
	}
}

func TestJWTAuth_RejectsExpiredToken(t *testing.T) {
	token := signToken(t, jwt.MapClaims{
		"user_id": "user-123",
		"typ":     "access",
		"exp":     time.Now().Add(-time.Hour).Unix(),
	})

	w, _ := runThroughMiddleware(t, "Bearer "+token)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestJWTAuth_RejectsMissingUserIDClaim(t *testing.T) {
	token := signToken(t, jwt.MapClaims{"typ": "access", "exp": time.Now().Add(time.Hour).Unix()})

	w, _ := runThroughMiddleware(t, "Bearer "+token)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestJWTAuth_RejectsWrongSigningSecret(t *testing.T) {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"user_id": "user-123",
		"typ":     "access",
		"exp":     time.Now().Add(time.Hour).Unix(),
	})
	signed, _ := token.SignedString([]byte("a-completely-different-secret"))

	w, _ := runThroughMiddleware(t, "Bearer "+signed)

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestJWTAuth_RejectsMissingHeader(t *testing.T) {
	w, _ := runThroughMiddleware(t, "")

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

func TestJWTAuth_RejectsMalformedHeader(t *testing.T) {
	w, _ := runThroughMiddleware(t, "NotBearer sometoken")

	if w.Code != http.StatusUnauthorized {
		t.Fatalf("status = %d, want 401", w.Code)
	}
}

// A week-long refresh token must not work as an access token, and a token
// without a kind (issued before kinds existed) is not one either.
func TestJWTAuth_RejectsRefreshAndUntypedTokens(t *testing.T) {
	for _, typ := range []any{"refresh", nil} {
		claims := jwt.MapClaims{"user_id": "user-123", "exp": time.Now().Add(time.Hour).Unix()}
		if typ != nil {
			claims["typ"] = typ
		}
		if w, _ := runThroughMiddleware(t, "Bearer "+signToken(t, claims)); w.Code != http.StatusUnauthorized {
			t.Errorf("typ %v: status = %d, want 401", typ, w.Code)
		}
	}
}

type fakeGens struct {
	gen int64
	err error
}

func (f fakeGens) Generation(context.Context, string) (int64, error) { return f.gen, f.err }

// After "log out everywhere" (generation bumped) the old access token is
// refused at once; with Redis down the check fails open.
func TestJWTAuth_Generation(t *testing.T) {
	token := "Bearer " + signToken(t, jwt.MapClaims{"user_id": "u", "typ": "access", "gen": 0, "exp": time.Now().Add(time.Hour).Unix()})
	if w, _ := runWith(t, token, fakeGens{gen: 0}); w.Code != http.StatusOK {
		t.Errorf("current generation: %d", w.Code)
	}
	if w, _ := runWith(t, token, fakeGens{gen: 1}); w.Code != http.StatusUnauthorized {
		t.Errorf("revoked generation: %d", w.Code)
	}
	if w, _ := runWith(t, token, fakeGens{err: errors.New("redis down")}); w.Code != http.StatusOK {
		t.Errorf("redis down should fail open: %d", w.Code)
	}
}
