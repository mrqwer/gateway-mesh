// Package eventbus wraps Kafka producer/consumer wiring around the
// pkg/events envelope. Design choice: ONE topic ("domain-events") keyed by
// aggregate ID (user/wallet id) rather than one topic per event type. That
// keeps per-aggregate ordering (same key -> same partition) and lets
// independent consumer groups (notification-service, analytics-service)
// each replay the full stream at their own pace - the classic Kafka
// fan-out pattern, cheaper to operate than one topic per consumer.
package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"time"

	"github.com/google/uuid"
	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/pkg/events"
)

func marshalEnvelope(env events.Envelope) ([]byte, error) {
	payload, err := json.Marshal(env)
	if err != nil {
		return nil, fmt.Errorf("marshal event envelope: %w", err)
	}
	return payload, nil
}

func unmarshalEnvelope(raw []byte) (events.Envelope, error) {
	var env events.Envelope
	if err := json.Unmarshal(raw, &env); err != nil {
		return events.Envelope{}, fmt.Errorf("unmarshal event envelope: %w", err)
	}
	return env, nil
}

type Publisher struct {
	writer *kafka.Writer
	source string
}

func NewPublisher(brokers []string, topic, source string) *Publisher {
	return &Publisher{
		source: source,
		writer: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic,
			Balancer:     &kafka.Hash{}, // same aggregate id -> same partition -> ordering preserved
			RequiredAcks: kafka.RequireAll,
			BatchTimeout: 10 * time.Millisecond,
			MaxAttempts:  5,
		},
	}
}

// Publish emits a domain event. aggregateID becomes the Kafka partition
// key. Financial events (wallet/billing) go through this synchronously so
// a failed publish surfaces as an RPC error instead of being silently lost.
func (p *Publisher) Publish(ctx context.Context, eventType, aggregateID, traceID string, data any) error {
	env, err := events.New(uuid.NewString(), eventType, p.source, aggregateID, traceID, data)
	if err != nil {
		return fmt.Errorf("build event envelope: %w", err)
	}

	payload, err := marshalEnvelope(env)
	if err != nil {
		return err
	}

	writeCtx, cancel := context.WithTimeout(ctx, 5*time.Second)
	defer cancel()

	return p.writer.WriteMessages(writeCtx, kafka.Message{
		Key:   []byte(aggregateID),
		Value: payload,
		Time:  time.Now(),
	})
}

// WriteMessages sends pre-encoded messages (the outbox relay's path).
func (p *Publisher) WriteMessages(ctx context.Context, msgs ...kafka.Message) error {
	return p.writer.WriteMessages(ctx, msgs...)
}

func (p *Publisher) Close() error { return p.writer.Close() }

// Handler processes one event. It MUST be idempotent: delivery is
// at-least-once. Return Permanent(err) for an event that can never succeed
// (undecodable payload, ...) and a plain error for anything that may
// succeed on retry (database or network down).
type Handler func(ctx context.Context, env events.Envelope) error

type permanentError struct{ err error }

func (e permanentError) Error() string { return e.err.Error() }
func (e permanentError) Unwrap() error { return e.err }

// Permanent marks err as non-retryable: the event goes to the dead-letter
// topic instead of being retried.
func Permanent(err error) error { return permanentError{err} }

// IsPermanent reports whether err was marked with Permanent.
func IsPermanent(err error) bool {
	var p permanentError
	return errors.As(err, &p)
}

type reader interface {
	FetchMessage(ctx context.Context) (kafka.Message, error)
	CommitMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

type writer interface {
	WriteMessages(ctx context.Context, msgs ...kafka.Message) error
	Close() error
}

const maxRetryBackoff = 10 * time.Second

type Consumer struct {
	reader  reader
	dlq     writer
	group   string
	logger  *zap.Logger
	backoff func(attempt int) time.Duration
}

// NewConsumer reads topic as consumer group groupID. Undeliverable events
// go to "<topic>.dlq" (provisioned by kafka-init next to the main topic).
func NewConsumer(brokers []string, topic, groupID string, logger *zap.Logger) *Consumer {
	return &Consumer{
		logger: logger,
		group:  groupID,
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			Topic:       topic,
			GroupID:     groupID,
			MinBytes:    1,
			MaxBytes:    10e6,
			StartOffset: kafka.FirstOffset,
		}),
		dlq: &kafka.Writer{
			Addr:         kafka.TCP(brokers...),
			Topic:        topic + ".dlq",
			RequiredAcks: kafka.RequireAll,
			BatchTimeout: 10 * time.Millisecond,
		},
		backoff: func(attempt int) time.Duration {
			return min(time.Duration(1<<min(attempt, 10))*100*time.Millisecond, maxRetryBackoff)
		},
	}
}

// Run blocks, fetching and dispatching messages until ctx is cancelled.
//
// An offset is committed only once its message is done: handled, or safely
// written to the dead-letter topic. kafka-go's reader advances past a
// fetched message whether or not it is committed, so "skip and don't
// commit" would silently drop it (the next commit moves past it) - the
// failed message is therefore retried in place, which also preserves
// per-key ordering. A long outage shows up as consumer lag, not data loss.
func (c *Consumer) Run(ctx context.Context, handle Handler) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.logger.Error("kafka fetch failed", zap.Error(err))
			continue
		}

		c.process(ctx, msg, handle)
		if ctx.Err() != nil {
			return nil // not committed: redelivered after restart, handlers are idempotent
		}
		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("commit failed", zap.Error(err))
		}
	}
}

// BatchHandler processes several events at once (one database transaction
// for all of them, say). Same contract as Handler: idempotent per event,
// Permanent for "can never succeed".
type BatchHandler func(ctx context.Context, envs []events.Envelope) error

// RunBatch is Run for handlers that amortize a per-call cost (an fsync'd
// commit) over many events: it collects up to maxBatch messages, waiting
// at most maxWait after the first, handles them together and commits
// their offsets once the batch is done. A Permanent error from a batch is
// isolated by retrying its events one by one, so only the bad event is
// dead-lettered.
func (c *Consumer) RunBatch(ctx context.Context, maxBatch int, maxWait time.Duration, handle BatchHandler) error {
	for {
		msg, err := c.reader.FetchMessage(ctx)
		if err != nil {
			if ctx.Err() != nil {
				return nil
			}
			c.logger.Error("kafka fetch failed", zap.Error(err))
			continue
		}
		batch := []kafka.Message{msg}
		fillCtx, cancel := context.WithTimeout(ctx, maxWait)
		for len(batch) < maxBatch {
			m, err := c.reader.FetchMessage(fillCtx)
			if err != nil {
				break // maxWait passed (or shutdown): go with what we have
			}
			batch = append(batch, m)
		}
		cancel()

		c.processBatch(ctx, batch, handle)
		if ctx.Err() != nil {
			return nil // not committed: redelivered after restart
		}
		if err := c.reader.CommitMessages(ctx, batch...); err != nil {
			c.logger.Error("commit failed", zap.Error(err))
		}
	}
}

func (c *Consumer) processBatch(ctx context.Context, msgs []kafka.Message, handle BatchHandler) {
	envs := make([]events.Envelope, 0, len(msgs))
	kept := make([]kafka.Message, 0, len(msgs))
	for _, m := range msgs {
		env, err := unmarshalEnvelope(m.Value)
		if err != nil {
			c.deadLetter(ctx, m, err)
			continue
		}
		envs, kept = append(envs, env), append(kept, m)
	}
	if len(envs) == 0 {
		return
	}
	for attempt := 1; ; attempt++ {
		err := handle(ctx, envs)
		if err == nil || ctx.Err() != nil {
			return
		}
		if IsPermanent(err) {
			if len(kept) == 1 {
				c.deadLetter(ctx, kept[0], err)
				return
			}
			for _, m := range kept { // find the bad one
				c.processBatch(ctx, []kafka.Message{m}, handle)
			}
			return
		}
		delay := c.backoff(attempt)
		c.logger.Warn("event batch failed, retrying",
			zap.Int("events", len(envs)), zap.Int("attempt", attempt), zap.Duration("retry_in", delay), zap.Error(err))
		sleep(ctx, delay)
	}
}

// process returns once msg is handled or dead-lettered, or ctx is done.
func (c *Consumer) process(ctx context.Context, msg kafka.Message, handle Handler) {
	env, err := unmarshalEnvelope(msg.Value)
	if err != nil {
		c.deadLetter(ctx, msg, err)
		return
	}
	for attempt := 1; ; attempt++ {
		err := handle(ctx, env)
		if err == nil || ctx.Err() != nil {
			return
		}
		if IsPermanent(err) {
			c.deadLetter(ctx, msg, err)
			return
		}
		delay := c.backoff(attempt)
		c.logger.Warn("event handler failed, retrying",
			zap.String("event_type", env.Type), zap.String("event_id", env.ID),
			zap.Int("attempt", attempt), zap.Duration("retry_in", delay), zap.Error(err))
		sleep(ctx, delay)
	}
}

// deadLetter parks msg on the DLQ with the reason, retrying the write until
// it succeeds: the offset must never move past a message that is in
// neither place. Inspect/replay with kafka-console-consumer on <topic>.dlq.
func (c *Consumer) deadLetter(ctx context.Context, msg kafka.Message, cause error) {
	dead := kafka.Message{
		Key:   msg.Key,
		Value: msg.Value,
		Headers: append(msg.Headers,
			kafka.Header{Key: "dlq-error", Value: []byte(cause.Error())},
			kafka.Header{Key: "dlq-consumer-group", Value: []byte(c.group)},
			kafka.Header{Key: "dlq-source", Value: []byte(fmt.Sprintf("%s/%d/%d", msg.Topic, msg.Partition, msg.Offset))},
		),
	}
	for attempt := 1; ctx.Err() == nil; attempt++ {
		err := c.dlq.WriteMessages(ctx, dead)
		if err == nil {
			c.logger.Error("event dead-lettered", zap.String("source", string(dead.Headers[len(dead.Headers)-1].Value)), zap.Error(cause))
			return
		}
		c.logger.Error("dead-letter write failed, retrying", zap.Error(err))
		sleep(ctx, c.backoff(attempt))
	}
}

func (c *Consumer) Close() error {
	return errors.Join(c.reader.Close(), c.dlq.Close())
}

func sleep(ctx context.Context, d time.Duration) {
	select {
	case <-ctx.Done():
	case <-time.After(d):
	}
}
