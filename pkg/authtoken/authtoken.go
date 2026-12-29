// Package authtoken issues and checks the platform's JWTs, shared by
// auth-service (issues, refreshes, revokes) and the gateway (checks).
//
// Two kinds, told apart by the "typ" claim: short access tokens for API
// calls and long refresh tokens that only buy new access tokens. Without
// it a stolen week-long refresh token would work as an access token.
//
// Revocation without a lookup per token: each user has a generation
// number in Redis, and every token carries the one it was issued under.
// "Log out everywhere" increments it, which kills all the user's tokens at
// once; one refresh token alone (plain logout) is revoked by its jti.
package authtoken

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"github.com/google/uuid"
	"github.com/redis/go-redis/v9"
)

const (
	Access  = "access"
	Refresh = "refresh"
)

var ErrInvalid = errors.New("invalid token")

type Claims struct {
	UserID, Email, Type, ID string
	Gen                     int64
	Expires                 time.Time
}

func Issue(secret, typ, userID, email string, gen int64, ttl time.Duration) (string, error) {
	return jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"user_id": userID,
		"email":   email,
		"typ":     typ,
		"gen":     gen,
		"jti":     uuid.NewString(),
		"iat":     time.Now().Unix(),
		"exp":     time.Now().Add(ttl).Unix(),
	}).SignedString([]byte(secret))
}

// Parse verifies signature, expiry and kind.
func Parse(secret, raw, wantType string) (Claims, error) {
	token, err := jwt.Parse(raw, func(*jwt.Token) (any, error) { return []byte(secret), nil },
		jwt.WithValidMethods([]string{jwt.SigningMethodHS256.Alg()}), jwt.WithExpirationRequired())
	if err != nil || !token.Valid {
		return Claims{}, ErrInvalid
	}
	m, _ := token.Claims.(jwt.MapClaims)
	c := Claims{}
	c.UserID, _ = m["user_id"].(string)
	c.Email, _ = m["email"].(string)
	c.Type, _ = m["typ"].(string)
	c.ID, _ = m["jti"].(string)
	gen, _ := m["gen"].(float64)
	c.Gen = int64(gen)
	if exp, err := m.GetExpirationTime(); err == nil && exp != nil {
		c.Expires = exp.Time
	}
	if c.UserID == "" || c.Type != wantType {
		return Claims{}, ErrInvalid
	}
	return c, nil
}

// Revocations is the Redis side. Keys share the {user} hash tag where a
// user is involved, so they work on Redis Cluster.
type Revocations struct{ rdb redis.Cmdable }

func NewRevocations(rdb redis.Cmdable) *Revocations { return &Revocations{rdb: rdb} }

func genKey(userID string) string { return "auth:{" + userID + "}:gen" }

// Generation is the user's current one (0 until the first logout-all).
func (r *Revocations) Generation(ctx context.Context, userID string) (int64, error) {
	n, err := r.rdb.Get(ctx, genKey(userID)).Int64()
	if errors.Is(err, redis.Nil) {
		return 0, nil
	}
	return n, err
}

// RevokeAll invalidates every token the user holds. The key never
// expires: dropping it would bring old refresh tokens back to life.
func (r *Revocations) RevokeAll(ctx context.Context, userID string) error {
	return r.rdb.Incr(ctx, genKey(userID)).Err()
}

// Revoke kills one token until it would have expired anyway.
func (r *Revocations) Revoke(ctx context.Context, c Claims) error {
	ttl := time.Until(c.Expires)
	if c.ID == "" || ttl <= 0 {
		return nil
	}
	return r.rdb.Set(ctx, "auth:revoked:"+c.ID, 1, ttl).Err()
}

// Check is the full check for a refresh token: still its user's
// generation and not revoked by itself.
func (r *Revocations) Check(ctx context.Context, c Claims) error {
	gen, err := r.Generation(ctx, c.UserID)
	if err != nil {
		return fmt.Errorf("read token generation: %w", err)
	}
	if c.Gen != gen {
		return ErrInvalid
	}
	n, err := r.rdb.Exists(ctx, "auth:revoked:"+c.ID).Result()
	if err != nil {
		return fmt.Errorf("read revocation: %w", err)
	}
	if n > 0 {
		return ErrInvalid
	}
	return nil
}
