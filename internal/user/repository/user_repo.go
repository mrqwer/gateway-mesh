package repository

import (
	"context"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"

	"github.com/mrqwer/gateway-mesh/pkg/events"
	"github.com/mrqwer/gateway-mesh/pkg/outbox"
)

var (
	ErrNotFound   = errors.New("user not found")
	ErrEmailTaken = errors.New("email already registered")
)

type User struct {
	ID           string
	Name         string
	Email        string
	PasswordHash string
}

type UserRepository struct {
	pool *pgxpool.Pool
}

func NewUserRepository(pool *pgxpool.Pool) *UserRepository {
	return &UserRepository{pool: pool}
}

// Create inserts the user and its user.registered event atomically
// (pkg/outbox): a registered user always gets the welcome notification,
// even if Kafka is down at the moment of signup.
func (r *UserRepository) Create(ctx context.Context, name, email, passwordHash string) (User, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return User{}, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var u User
	err = tx.QueryRow(ctx,
		`INSERT INTO users (name, email, password_hash) VALUES ($1, $2, $3)
		 RETURNING id, name, email, password_hash`,
		name, email, passwordHash,
	).Scan(&u.ID, &u.Name, &u.Email, &u.PasswordHash)
	if err != nil {
		var pgErr *pgconn.PgError
		if errors.As(err, &pgErr) && pgErr.Code == "23505" { // unique_violation
			return User{}, ErrEmailTaken
		}
		return User{}, fmt.Errorf("insert user: %w", err)
	}

	payload := events.UserRegisteredPayload{UserID: u.ID, Email: u.Email, Name: u.Name}
	if err := outbox.Enqueue(ctx, tx, "user-service", events.TypeUserRegistered, u.ID, payload); err != nil {
		return User{}, err
	}
	if err := tx.Commit(ctx); err != nil {
		return User{}, fmt.Errorf("commit user: %w", err)
	}
	return u, nil
}

func (r *UserRepository) GetByID(ctx context.Context, id string) (User, error) {
	return r.scanOne(ctx, `SELECT id, name, email, password_hash FROM users WHERE id = $1`, id)
}

func (r *UserRepository) GetByEmail(ctx context.Context, email string) (User, error) {
	return r.scanOne(ctx, `SELECT id, name, email, password_hash FROM users WHERE lower(email) = lower($1)`, email)
}

func (r *UserRepository) scanOne(ctx context.Context, query string, arg any) (User, error) {
	var u User
	err := r.pool.QueryRow(ctx, query, arg).Scan(&u.ID, &u.Name, &u.Email, &u.PasswordHash)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return User{}, ErrNotFound
		}
		return User{}, fmt.Errorf("query user: %w", err)
	}
	return u, nil
}

// List returns up to limit users ordered by id, offset by afterID (keyset
// pagination - stable and index-friendly, unlike OFFSET, even though this
// dataset is small today).
func (r *UserRepository) List(ctx context.Context, afterID string, limit int) ([]User, error) {
	query := `SELECT id, name, email, password_hash FROM users ORDER BY id ASC LIMIT $1`
	args := []any{limit}
	if afterID != "" {
		query = `SELECT id, name, email, password_hash FROM users WHERE id > $1 ORDER BY id ASC LIMIT $2`
		args = []any{afterID, limit}
	}

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list users: %w", err)
	}
	defer rows.Close()

	var users []User
	for rows.Next() {
		var u User
		if err := rows.Scan(&u.ID, &u.Name, &u.Email, &u.PasswordHash); err != nil {
			return nil, fmt.Errorf("scan user: %w", err)
		}
		users = append(users, u)
	}
	return users, rows.Err()
}
