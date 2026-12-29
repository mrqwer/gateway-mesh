package service

import (
	"context"
	"errors"
	"time"

	"golang.org/x/crypto/bcrypt"

	"github.com/mrqwer/gateway-mesh/internal/auth/repository"
	"github.com/mrqwer/gateway-mesh/pkg/authtoken"
)

// ErrInvalidCredentials is returned for both "no such user" and "wrong
// password" - deliberately the same error, so a client can't use the
// response to enumerate which emails are registered.
var ErrInvalidCredentials = errors.New("invalid credentials")
var ErrInvalidRefreshToken = errors.New("invalid refresh token")

type AuthService struct {
	Repo        *repository.AuthRepository
	Revocations *authtoken.Revocations
	JWTSecret   string
	AccessTTL   time.Duration
	RefreshTTL  time.Duration
}

func NewAuthService(repo *repository.AuthRepository, rev *authtoken.Revocations, secret string, accessTTL, refreshTTL time.Duration) *AuthService {
	return &AuthService{Repo: repo, Revocations: rev, JWTSecret: secret, AccessTTL: accessTTL, RefreshTTL: refreshTTL}
}

// Register creates the user via user-service, then issues the same token
// pair Login would - registration immediately signs the caller in, which
// is what every client of this API expects (a separate login round trip
// right after signup would just be extra latency for no benefit).
func (s *AuthService) Register(ctx context.Context, name, email, password string) (userID, accessToken, refreshToken string, err error) {
	user, err := s.Repo.CreateUser(ctx, name, email, password)
	if err != nil {
		return "", "", "", err // propagate user-service's status (e.g. AlreadyExists) as-is
	}

	accessToken, refreshToken, err = s.issuePair(ctx, user.Id, user.Email)
	if err != nil {
		return "", "", "", err
	}

	return user.Id, accessToken, refreshToken, nil
}

func (s *AuthService) Login(ctx context.Context, email, password string) (string, string, error) {
	user, err := s.Repo.GetUserByEmail(ctx, email)
	if err != nil {
		return "", "", ErrInvalidCredentials
	}

	if bcrypt.CompareHashAndPassword([]byte(user.PasswordHash), []byte(password)) != nil {
		return "", "", ErrInvalidCredentials
	}

	return s.issuePair(ctx, user.Id, user.Email)
}

// Refresh trades a live refresh token for a new access token. Revocation
// is checked here, every time: this is where a logged-out session ends.
// ponytail: no rotation (a new refresh token per use, reuse = theft
// detected); add it if refresh tokens leave trusted devices.
func (s *AuthService) Refresh(ctx context.Context, refreshToken string) (string, error) {
	c, err := authtoken.Parse(s.JWTSecret, refreshToken, authtoken.Refresh)
	if err != nil {
		return "", ErrInvalidRefreshToken
	}
	if err := s.Revocations.Check(ctx, c); err != nil {
		if errors.Is(err, authtoken.ErrInvalid) {
			return "", ErrInvalidRefreshToken
		}
		return "", err
	}
	return authtoken.Issue(s.JWTSecret, authtoken.Access, c.UserID, c.Email, c.Gen, s.AccessTTL)
}

// Logout revokes the session of this refresh token, or with all every
// token of its user (access tokens too: the gateway checks generations).
// An invalid or expired token has nothing left to revoke: no error, so
// logout is safe to retry.
func (s *AuthService) Logout(ctx context.Context, refreshToken string, all bool) error {
	c, err := authtoken.Parse(s.JWTSecret, refreshToken, authtoken.Refresh)
	if err != nil {
		return nil
	}
	if all {
		return s.Revocations.RevokeAll(ctx, c.UserID)
	}
	return s.Revocations.Revoke(ctx, c)
}

func (s *AuthService) issuePair(ctx context.Context, userID, email string) (access, refresh string, err error) {
	gen, err := s.Revocations.Generation(ctx, userID)
	if err != nil {
		return "", "", err
	}
	if access, err = authtoken.Issue(s.JWTSecret, authtoken.Access, userID, email, gen, s.AccessTTL); err != nil {
		return "", "", err
	}
	refresh, err = authtoken.Issue(s.JWTSecret, authtoken.Refresh, userID, email, gen, s.RefreshTTL)
	return access, refresh, err
}
