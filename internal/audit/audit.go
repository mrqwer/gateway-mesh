// Package audit appends every domain event to a hash-chained log and
// verifies the chain. The trigger in migrations/audit forbids UPDATE and
// DELETE; the chain catches what the trigger cannot (a superuser editing
// rows with the trigger disabled, a restored tampered backup).
package audit

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"

	"github.com/jackc/pgx/v5"
	"github.com/jackc/pgx/v5/pgxpool"
	"go.uber.org/zap"
	"google.golang.org/grpc/codes"
	"google.golang.org/grpc/status"

	"github.com/mrqwer/gateway-mesh/pkg/eventbus"
	"github.com/mrqwer/gateway-mesh/pkg/events"
	auditpb "github.com/mrqwer/gateway-mesh/proto/audit"
)

// appendLock serializes appends: each record needs the previous hash.
// ponytail: one global chain, so audit throughput is one fsync'd
// transaction at a time (~350 events/s measured on the lab disk) and it
// lags under highload. Upgrade path: one chain per Kafka partition (lock key =
// partition, chain head per partition) or batch many events per transaction.
const appendLock = 0x6175646974 // "audit"

func chainHash(prevHash, record string) string {
	sum := sha256.Sum256([]byte(prevHash + record))
	return hex.EncodeToString(sum[:])
}

type Log struct {
	auditpb.UnimplementedAuditServiceServer
	db     *pgxpool.Pool
	logger *zap.Logger
}

func New(db *pgxpool.Pool, logger *zap.Logger) *Log { return &Log{db: db, logger: logger} }

// HandleEvent is the Kafka consumer entry point: every event type is kept.
func (l *Log) HandleEvent(ctx context.Context, env events.Envelope) error {
	if env.ID == "" {
		return eventbus.Permanent(errors.New("event without id"))
	}
	record, err := json.Marshal(env)
	if err != nil {
		return eventbus.Permanent(fmt.Errorf("encode event: %w", err))
	}
	return pgx.BeginFunc(ctx, l.db, func(tx pgx.Tx) error {
		if _, err := tx.Exec(ctx, `SELECT pg_advisory_xact_lock($1)`, appendLock); err != nil {
			return err
		}
		var prev string
		err := tx.QueryRow(ctx, `SELECT hash FROM audit_log ORDER BY seq DESC LIMIT 1`).Scan(&prev)
		if err != nil && !errors.Is(err, pgx.ErrNoRows) {
			return err
		}
		_, err = tx.Exec(ctx,
			`INSERT INTO audit_log (record, hash) VALUES ($1, $2)
			 ON CONFLICT (((record::jsonb) ->> 'id')) DO NOTHING`,
			string(record), chainHash(prev, string(record)))
		return err
	})
}

// Verify recomputes the whole chain.
// ponytail: full scan on every call (~1 s per million rows here). Add
// periodic checkpoints (verified seq + hash) once the log is much larger.
func (l *Log) Verify(ctx context.Context, _ *auditpb.VerifyRequest) (*auditpb.VerifyResponse, error) {
	rows, err := l.db.Query(ctx, `SELECT seq, record, hash FROM audit_log ORDER BY seq`)
	if err != nil {
		return nil, l.internal(err)
	}
	defer rows.Close()

	resp := &auditpb.VerifyResponse{Ok: true}
	var seq int64
	var record, hash, prev string
	for rows.Next() {
		if err := rows.Scan(&seq, &record, &hash); err != nil {
			return nil, l.internal(err)
		}
		resp.Checked++
		if resp.Ok && chainHash(prev, record) != hash {
			resp.Ok, resp.BrokenAtSeq = false, seq
		}
		prev = hash
	}
	if err := rows.Err(); err != nil {
		return nil, l.internal(err)
	}
	resp.HeadSeq, resp.HeadHash = seq, prev
	if !resp.Ok {
		l.logger.Error("audit chain broken", zap.Int64("seq", resp.BrokenAtSeq))
	}
	return resp, nil
}

func (l *Log) ListEvents(ctx context.Context, req *auditpb.ListEventsRequest) (*auditpb.ListEventsResponse, error) {
	if req.GetAggregateId() == "" {
		return nil, status.Error(codes.InvalidArgument, "aggregate_id is required")
	}
	limit := req.GetLimit()
	if limit <= 0 || limit > 200 {
		limit = 50
	}
	rows, err := l.db.Query(ctx,
		`SELECT seq, record, hash FROM audit_log
		 WHERE ((record::jsonb) ->> 'aggregate_id') = $1 ORDER BY seq DESC LIMIT $2`,
		req.GetAggregateId(), limit)
	if err != nil {
		return nil, l.internal(err)
	}
	evs, err := pgx.CollectRows(rows, func(r pgx.CollectableRow) (*auditpb.AuditEvent, error) {
		var e auditpb.AuditEvent
		return &e, r.Scan(&e.Seq, &e.Record, &e.Hash)
	})
	if err != nil {
		return nil, l.internal(err)
	}
	return &auditpb.ListEventsResponse{Events: evs}, nil
}

func (l *Log) internal(err error) error {
	l.logger.Error("audit query failed", zap.Error(err))
	return status.Error(codes.Internal, "internal error")
}
