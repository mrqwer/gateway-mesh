package service

import (
	"context"
	"errors"
	"time"

	"github.com/golang-jwt/jwt/v5"
	"golang.org/x/crypto/bcrypt"

	"github.com/mrqwer/gateway-mesh/internal/auth/repository"
)

// ErrInvalidCredentials is returned for both "no such user" and "wrong
// password" - deliberately the same error, so a client can't use the
// response to enumerate which emails are registered.
var ErrInvalidCredentials = errors.New("invalid credentials")
var ErrInvalidRefreshToken = errors.New("invalid refresh token")

type AuthService struct {
	Repo       *repository.AuthRepository
	JWTSecret  string
	AccessTTL  time.Duration
	RefreshTTL time.Duration
}

func NewAuthService(repo *repository.AuthRepository, secret string, accessTTL, refreshTTL time.Duration) *AuthService {
	return &AuthService{Repo: repo, JWTSecret: secret, AccessTTL: accessTTL, RefreshTTL: refreshTTL}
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

	accessToken, err = s.issueToken(user.Id, user.Email, s.AccessTTL)
	if err != nil {
		return "", "", "", err
	}
	refreshToken, err = s.issueToken(user.Id, user.Email, s.RefreshTTL)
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

	accessToken, err := s.issueToken(user.Id, user.Email, s.AccessTTL)
	if err != nil {
		return "", "", err
	}

	refreshToken, err := s.issueToken(user.Id, user.Email, s.RefreshTTL)
	if err != nil {
		return "", "", err
	}

	return accessToken, refreshToken, nil
}

func (s *AuthService) Refresh(refreshToken string) (string, error) {
	token, err := jwt.Parse(refreshToken, func(token *jwt.Token) (interface{}, error) {
		if _, ok := token.Method.(*jwt.SigningMethodHMAC); !ok {
			return nil, jwt.ErrSignatureInvalid
		}
		return []byte(s.JWTSecret), nil
	})
	if err != nil || !token.Valid {
		return "", ErrInvalidRefreshToken
	}

	claims, ok := token.Claims.(jwt.MapClaims)
	if !ok {
		return "", ErrInvalidRefreshToken
	}

	userID, _ := claims["user_id"].(string)
	email, _ := claims["email"].(string)
	if userID == "" || email == "" {
		return "", ErrInvalidRefreshToken
	}

	return s.issueToken(userID, email, s.AccessTTL)
}

func (s *AuthService) issueToken(userID, email string, ttl time.Duration) (string, error) {
	token := jwt.NewWithClaims(jwt.SigningMethodHS256, jwt.MapClaims{
		"user_id": userID,
		"email":   email,
		"exp":     time.Now().Add(ttl).Unix(),
	})

	return token.SignedString([]byte(s.JWTSecret))
}
