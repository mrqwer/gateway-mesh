package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"

	"github.com/mrqwer/gateway-mesh/internal/user/repository"
)

var ErrInvalidInput = errors.New("invalid input")

// Publisher is the subset of eventbus.Publisher the service needs -
// declared here (consumer side) so this package doesn't depend on Kafka
// wiring details and stays trivially unit-testable with a fake.

type UserService struct {
	repo   *repository.UserRepository
	logger *zap.Logger
}

func NewUserService(repo *repository.UserRepository, logger *zap.Logger) *UserService {
	return &UserService{repo: repo, logger: logger}
}

// CreateUser owns password hashing: user-service is the sole custodian of
// credentials, so callers (auth-service) always send a plaintext password
// over the internal network and never see or store a hash themselves.
func (s *UserService) CreateUser(ctx context.Context, name, email, password string) (repository.User, error) {
	name = strings.TrimSpace(name)
	email = strings.TrimSpace(strings.ToLower(email))
	if name == "" || email == "" || len(password) < 8 {
		return repository.User{}, fmt.Errorf("%w: name/email required, password must be >= 8 chars", ErrInvalidInput)
	}

	hash, err := bcrypt.GenerateFromPassword([]byte(password), bcrypt.DefaultCost)
	if err != nil {
		return repository.User{}, fmt.Errorf("hash password: %w", err)
	}

	user, err := s.repo.Create(ctx, name, email, string(hash))
	if err != nil {
		return repository.User{}, err
	}

	return user, nil
}

func (s *UserService) GetUser(ctx context.Context, id string) (repository.User, error) {
	return s.repo.GetByID(ctx, id)
}

func (s *UserService) GetUserByEmail(ctx context.Context, email string) (repository.User, error) {
	return s.repo.GetByEmail(ctx, email)
}

func (s *UserService) ListUsers(ctx context.Context, afterID string, pageSize int) ([]repository.User, error) {
	if pageSize <= 0 || pageSize > 200 {
		pageSize = 50
	}
	return s.repo.List(ctx, afterID, pageSize)
}
