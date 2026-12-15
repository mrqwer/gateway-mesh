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

// Handler processes one event. Returning an error prevents the offset from
// being committed, so a crashed/restarted consumer will redeliver the
// message - at-least-once delivery. Handlers MUST be idempotent.
type Handler func(ctx context.Context, env events.Envelope) error

type Consumer struct {
	reader *kafka.Reader
	logger *zap.Logger
}

func NewConsumer(brokers []string, topic, groupID string, logger *zap.Logger) *Consumer {
	return &Consumer{
		logger: logger,
		reader: kafka.NewReader(kafka.ReaderConfig{
			Brokers:     brokers,
			Topic:       topic,
			GroupID:     groupID,
			MinBytes:    1,
			MaxBytes:    10e6,
			StartOffset: kafka.FirstOffset,
		}),
	}
}

// Run blocks, fetching and dispatching messages until ctx is cancelled.
// Offsets are committed manually only after the handler succeeds.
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

		env, err := unmarshalEnvelope(msg.Value)
		if err != nil {
			c.logger.Error("dropping malformed event (not retryable)", zap.Error(err))
			_ = c.reader.CommitMessages(ctx, msg) // poison message: commit past it, don't block the partition
			continue
		}

		if err := handle(ctx, env); err != nil {
			c.logger.Warn("event handler failed, will redeliver",
				zap.String("event_type", env.Type), zap.String("event_id", env.ID), zap.Error(err))
			continue // offset not committed -> redelivered on next fetch
		}

		if err := c.reader.CommitMessages(ctx, msg); err != nil {
			c.logger.Error("commit failed", zap.Error(err))
		}
	}
}

func (c *Consumer) Close() error { return c.reader.Close() }
