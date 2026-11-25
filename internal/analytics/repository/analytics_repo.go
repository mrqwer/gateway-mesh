package repository

import (
	"context"
	"errors"
	"fmt"
	"time"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
)

var ErrNotFound = errors.New("metric not found")

type Metric struct {
	Date       time.Time
	Name       string
	ValueCents int64
	Count      int64
}

type AnalyticsRepository struct {
	pool *pgxpool.Pool
}

func NewAnalyticsRepository(pool *pgxpool.Pool) *AnalyticsRepository {
	return &AnalyticsRepository{pool: pool}
}

// RecordEvent atomically (a) marks eventID as processed and (b) increments
// the named daily counter, or does neither if eventID was already seen.
// Both writes share one transaction specifically so a crash between them
// can never leave "processed" true but the counter un-incremented (which
// would silently undercount forever, since a later redelivery of the same
// event would then be skipped as already-processed).
func (r *AnalyticsRepository) RecordEvent(ctx context.Context, eventID string, date time.Time, metricName string, deltaValueCents, deltaCount int64) error {
	dbtx, err := r.pool.Begin(ctx)
	if err != nil {
		return fmt.Errorf("begin tx: %w", err)
	}
	defer func() { _ = dbtx.Rollback(ctx) }()

	tag, err := dbtx.Exec(ctx, `INSERT INTO processed_events (event_id) VALUES ($1) ON CONFLICT DO NOTHING`, eventID)
	if err != nil {
		return fmt.Errorf("mark event processed: %w", err)
	}
	if tag.RowsAffected() == 0 {
		return nil // already processed - redelivered event, no-op
	}

	_, err = dbtx.Exec(ctx,
		`INSERT INTO daily_metrics (metric_date, metric_name, value_cents, count)
		 VALUES ($1, $2, $3, $4)
		 ON CONFLICT (metric_date, metric_name) DO UPDATE
		 SET value_cents = daily_metrics.value_cents + EXCLUDED.value_cents,
		     count = daily_metrics.count + EXCLUDED.count,
		     updated_at = now()`,
		date.Format("2006-01-02"), metricName, deltaValueCents, deltaCount,
	)
	if err != nil {
		return fmt.Errorf("upsert metric: %w", err)
	}

	return dbtx.Commit(ctx)
}

func (r *AnalyticsRepository) Get(ctx context.Context, date, name string) (Metric, error) {
	var m Metric
	err := r.pool.QueryRow(ctx,
		`SELECT metric_date, metric_name, value_cents, count FROM daily_metrics WHERE metric_date = $1 AND metric_name = $2`,
		date, name,
	).Scan(&m.Date, &m.Name, &m.ValueCents, &m.Count)
	if err != nil {
		if errors.Is(err, pgx.ErrNoRows) {
			return Metric{}, ErrNotFound
		}
		return Metric{}, fmt.Errorf("query metric: %w", err)
	}
	return m, nil
}

func (r *AnalyticsRepository) List(ctx context.Context) ([]Metric, error) {
	rows, err := r.pool.Query(ctx,
		`SELECT metric_date, metric_name, value_cents, count FROM daily_metrics ORDER BY metric_date DESC, metric_name ASC LIMIT 500`)
	if err != nil {
		return nil, fmt.Errorf("list metrics: %w", err)
	}
	defer rows.Close()

	var metrics []Metric
	for rows.Next() {
		var m Metric
		if err := rows.Scan(&m.Date, &m.Name, &m.ValueCents, &m.Count); err != nil {
			return nil, fmt.Errorf("scan metric: %w", err)
		}
		metrics = append(metrics, m)
	}
	return metrics, rows.Err()
}
