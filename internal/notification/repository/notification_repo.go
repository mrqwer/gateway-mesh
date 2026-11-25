package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrNotFound = errors.New("notification not found")

type Notification struct {
	ID            string
	UserID        string
	Channel       string
	Message       string
	Status        string
	SourceEventID *string
	CreatedAt     time.Time
}

type NotificationRepository struct {
	pool *pgxpool.Pool
}

func NewNotificationRepository(pool *pgxpool.Pool) *NotificationRepository {
	return &NotificationRepository{pool: pool}
}

// Create is idempotent on sourceEventID: redelivering the same Kafka event
// (at-least-once delivery) must not produce a second notification. When
// the row already exists, created reports false and the existing record's
// fields are not returned (callers only need to know "already handled").
func (r *NotificationRepository) Create(ctx context.Context, userID, channel, message, sourceEventID string) (created bool, err error) {
	var eventIDArg any
	if sourceEventID != "" {
		eventIDArg = sourceEventID
	}

	tag, err := r.pool.Exec(ctx,
		`INSERT INTO notifications (user_id, channel, message, status, source_event_id)
		 VALUES ($1, $2, $3, 'sent', $4)
		 ON CONFLICT (source_event_id) WHERE source_event_id IS NOT NULL DO NOTHING`,
		userID, channel, message, eventIDArg,
	)
	if err != nil {
		return false, fmt.Errorf("insert notification: %w", err)
	}
	return tag.RowsAffected() > 0, nil
}

func (r *NotificationRepository) GetByID(ctx context.Context, id string) (Notification, error) {
	var n Notification
	err := r.pool.QueryRow(ctx,
		`SELECT id, user_id, channel, message, status, source_event_id, created_at FROM notifications WHERE id = $1`,
		id,
	).Scan(&n.ID, &n.UserID, &n.Channel, &n.Message, &n.Status, &n.SourceEventID, &n.CreatedAt)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Notification{}, ErrNotFound
		}
		return Notification{}, fmt.Errorf("query notification: %w", err)
	}
	return n, nil
}

func (r *NotificationRepository) List(ctx context.Context, userID string) ([]Notification, error) {
	query := `SELECT id, user_id, channel, message, status, source_event_id, created_at FROM notifications`
	args := []any{}
	if userID != "" {
		query += ` WHERE user_id = $1`
		args = append(args, userID)
	}
	query += ` ORDER BY created_at DESC LIMIT 200`

	rows, err := r.pool.Query(ctx, query, args...)
	if err != nil {
		return nil, fmt.Errorf("list notifications: %w", err)
	}
	defer rows.Close()

	var notifications []Notification
	for rows.Next() {
		var n Notification
		if err := rows.Scan(&n.ID, &n.UserID, &n.Channel, &n.Message, &n.Status, &n.SourceEventID, &n.CreatedAt); err != nil {
			return nil, fmt.Errorf("scan notification: %w", err)
		}
		notifications = append(notifications, n)
	}
	return notifications, rows.Err()
}
