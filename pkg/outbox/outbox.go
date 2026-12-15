// Package outbox implements the transactional outbox pattern: a service
// writes its domain event into an `outbox` table in the SAME database
// transaction as the state change, and a background Relay ships those rows
// to Kafka afterwards.
//
// It replaces "commit to Postgres, then publish to Kafka", which has two
// failure modes no retry can fix: Kafka down after the commit loses the
// event forever (a deposit with no notification, analytics out of sync with
// balances), and every request blocks on Kafka's latency. With the outbox
// the request path only touches Postgres; Kafka can be down for an hour and
// every event is still delivered, in order, once it is back.
//
// Delivery is at-least-once: a crash between the Kafka write and the DELETE
// re-sends that batch. Consumers dedupe by envelope ID.
package outbox

import (
	"context"
	"encoding/json"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5/pgconn"
	"github.com/jackc/pgx/v5/pgxpool"
	"github.com/prometheus/client_golang/prometheus"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/pkg/events"
)

// Execer is satisfied by pgx.Tx (the normal case: enqueue inside the
// business transaction) and by *pgxpool.Pool (an event with no state change
// of its own to be atomic with).
type Execer interface {
	Exec(ctx context.Context, sql string, args ...any) (pgconn.CommandTag, error)
}

// Enqueue records an event for delivery. Call it with the transaction that
// makes the state change, so both commit or neither does.
func Enqueue(ctx context.Context, db Execer, source, eventType, aggregateID string, data any) error {
	env, err := events.New(uuid.NewString(), eventType, source, aggregateID, "", data)
	if err != nil {
		return fmt.Errorf("build %s event: %w", eventType, err)
	}
	payload, err := json.Marshal(env)
	if err != nil {
		return fmt.Errorf("marshal %s event: %w", eventType, err)
	}
	if _, err := db.Exec(ctx, `INSERT INTO outbox (aggregate_id, payload) VALUES ($1, $2)`, aggregateID, payload); err != nil {
		return fmt.Errorf("enqueue %s event: %w", eventType, err)
	}
	return nil
}

// Writer is the Kafka side; *kafka.Writer and eventbus.Publisher satisfy it.
type Writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
}

const (
	batchSize = 500
	// One relay per database at a time (the other replicas stand by), so
	// events leave in commit order. pg_try_advisory_xact_lock releases
	// itself when the relaying transaction ends, including on crash.
	advisoryLockKey = 0x6f7574626f78 // "outbox"
	// ponytail: polling, not LISTEN/NOTIFY. Adds up to idlePoll of event
	// latency; switch to NOTIFY if sub-50ms event delivery ever matters.
	idlePoll   = 50 * time.Millisecond
	maxBackoff = 5 * time.Second
)

type Relay struct {
	pool      *pgxpool.Pool
	writer    Writer
	logger    *zap.Logger
	published prometheus.Counter
	pending   prometheus.Gauge
	failures  prometheus.Counter
}

// NewRelay registers its metrics on reg (nil: unregistered, for tests).
func NewRelay(pool *pgxpool.Pool, writer Writer, logger *zap.Logger, reg prometheus.Registerer) *Relay {
	r := &Relay{
		pool:   pool,
		writer: writer,
		logger: logger,
		published: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_published_total", Help: "Events relayed from the outbox to Kafka.",
		}),
		pending: prometheus.NewGauge(prometheus.GaugeOpts{
			Name: "outbox_pending_events", Help: "Events committed but not yet relayed (backlog, sampled by the active relay).",
		}),
		failures: prometheus.NewCounter(prometheus.CounterOpts{
			Name: "outbox_relay_failures_total", Help: "Relay batches that failed and will be retried.",
		}),
	}
	if reg != nil {
		reg.MustRegister(r.published, r.pending, r.failures)
	}
	return r
}

// Run relays until ctx is cancelled.
func (r *Relay) Run(ctx context.Context) {
	backoff := 100 * time.Millisecond
	for ctx.Err() == nil {
		n, err := r.relayOnce(ctx)
		switch {
		case err != nil:
			if ctx.Err() != nil {
				return
			}
			r.failures.Inc()
			r.logger.Warn("outbox relay failed, events stay queued", zap.Error(err), zap.Duration("retry_in", backoff))
			sleep(ctx, backoff)
			backoff = min(backoff*2, maxBackoff)
		case n == batchSize:
			backoff = 100 * time.Millisecond // backlog: drain without pausing
		default:
			backoff = 100 * time.Millisecond
			sleep(ctx, idlePoll)
		}
	}
}

func (r *Relay) relayOnce(ctx context.Context) (int, error) {
	tx, err := r.pool.Begin(ctx)
	if err != nil {
		return 0, fmt.Errorf("begin: %w", err)
	}
	defer func() { _ = tx.Rollback(ctx) }()

	var leader bool
	if err := tx.QueryRow(ctx, `SELECT pg_try_advisory_xact_lock($1)`, advisoryLockKey).Scan(&leader); err != nil {
		return 0, fmt.Errorf("advisory lock: %w", err)
	}
	if !leader {
		return 0, nil
	}

	rows, err := tx.Query(ctx, `SELECT id, aggregate_id, payload FROM outbox ORDER BY id LIMIT $1`, batchSize)
	if err != nil {
		return 0, fmt.Errorf("select: %w", err)
	}
	var ids []int64
	var msgs []kafka.Message
	for rows.Next() {
		var id int64
		var key string
		var payload []byte
		if err := rows.Scan(&id, &key, &payload); err != nil {
			rows.Close()
			return 0, fmt.Errorf("scan: %w", err)
		}
		ids = append(ids, id)
		msgs = append(msgs, kafka.Message{Key: []byte(key), Value: payload})
	}
	rows.Close()
	if err := rows.Err(); err != nil {
		return 0, fmt.Errorf("rows: %w", err)
	}

	if len(ids) < batchSize {
		r.pending.Set(float64(len(ids)))
	} else {
		var backlog int64
		if err := tx.QueryRow(ctx, `SELECT count(*) FROM outbox`).Scan(&backlog); err == nil {
			r.pending.Set(float64(backlog))
		}
	}
	if len(ids) == 0 {
		return 0, tx.Commit(ctx)
	}

	writeCtx, cancel := context.WithTimeout(ctx, 10*time.Second)
	defer cancel()
	if err := r.writer.WriteMessages(writeCtx, msgs...); err != nil {
		return 0, fmt.Errorf("kafka write of %d events: %w", len(msgs), err)
	}
	if _, err := tx.Exec(ctx, `DELETE FROM outbox WHERE id = ANY($1)`, ids); err != nil {
		return 0, fmt.Errorf("delete relayed: %w", err)
	}
	if err := tx.Commit(ctx); err != nil {
		return 0, fmt.Errorf("commit: %w", err)
	}
	r.published.Add(float64(len(ids)))
	return len(ids), nil
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
