package service

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"go.uber.org/zap"
	"golang.org/x/crypto/bcrypt"

	"github.com/mrqwer/gateway-mesh/internal/user/repository"
	"github.com/mrqwer/gateway-mesh/pkg/events"
)

var ErrInvalidInput = errors.New("invalid input")

// Publisher is the subset of eventbus.Publisher the service needs -
// declared here (consumer side) so this package doesn't depend on Kafka
// wiring details and stays trivially unit-testable with a fake.
type Publisher interface {
	Publish(ctx context.Context, eventType, aggregateID, traceID string, data any) error
}

type UserService struct {
	repo      *repository.UserRepository
	publisher Publisher
	logger    *zap.Logger
}

func NewUserService(repo *repository.UserRepository, publisher Publisher, logger *zap.Logger) *UserService {
	return &UserService{repo: repo, publisher: publisher, logger: logger}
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

	// Best-effort: a failed publish must not fail registration (the user
	// row is already committed). Downstream services simply won't see a
	// welcome notification - acceptable, logged, and the trade-off a full
	// transactional outbox would remove (see docs/ARCHITECTURE.md).
	payload := events.UserRegisteredPayload{UserID: user.ID, Email: user.Email, Name: user.Name}
	if err := s.publisher.Publish(ctx, events.TypeUserRegistered, user.ID, "", payload); err != nil {
		s.logger.Warn("failed to publish user.registered event", zap.String("user_id", user.ID), zap.Error(err))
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
