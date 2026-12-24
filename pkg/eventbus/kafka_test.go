package eventbus

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/segmentio/kafka-go"
	"go.uber.org/zap"

	"github.com/mrqwer/gateway-mesh/pkg/events"
)

// fakeReader serves msgs once, then blocks until ctx is cancelled.
type fakeReader struct {
	msgs      []kafka.Message
	committed []int64
}

func (r *fakeReader) FetchMessage(ctx context.Context) (kafka.Message, error) {
	if len(r.msgs) == 0 {
		<-ctx.Done()
		return kafka.Message{}, ctx.Err()
	}
	m := r.msgs[0]
	r.msgs = r.msgs[1:]
	return m, nil
}

func (r *fakeReader) CommitMessages(_ context.Context, msgs ...kafka.Message) error {
	for _, m := range msgs {
		r.committed = append(r.committed, m.Offset)
	}
	return nil
}
func (r *fakeReader) Close() error { return nil }

type fakeWriter struct{ got []kafka.Message }

func (w *fakeWriter) WriteMessages(_ context.Context, msgs ...kafka.Message) error {
	w.got = append(w.got, msgs...)
	return nil
}
func (w *fakeWriter) Close() error { return nil }

func msg(t *testing.T, offset int64, id string) kafka.Message {
	b, err := json.Marshal(events.Envelope{ID: id, Type: "t"})
	if err != nil {
		t.Fatal(err)
	}
	return kafka.Message{Offset: offset, Value: b}
}

// A transient failure must be retried in place, never skipped: the
// regression was that a failed event was left uncommitted, the next
// message's commit moved the offset past it and it was lost for good.
func TestRun_RetriesTransientFailuresInPlaceAndDeadLettersPermanent(t *testing.T) {
	r := &fakeReader{msgs: []kafka.Message{
		msg(t, 0, "flaky"), msg(t, 1, "poison"), {Offset: 2, Value: []byte("not json")}, msg(t, 3, "ok"),
	}}
	dlq := &fakeWriter{}
	c := &Consumer{reader: r, dlq: dlq, group: "g", logger: zap.NewNop(), backoff: func(int) time.Duration { return 0 }}

	ctx, cancel := context.WithCancel(context.Background())
	var handled []string
	flakyFails := 3
	_ = c.Run(ctx, func(_ context.Context, env events.Envelope) error {
		handled = append(handled, env.ID)
		switch {
		case env.ID == "flaky" && flakyFails > 0:
			flakyFails--
			return errors.New("db down")
		case env.ID == "poison":
			return Permanent(errors.New("bad payload"))
		case env.ID == "ok":
			cancel()
		}
		return nil
	})

	want := []string{"flaky", "flaky", "flaky", "flaky", "poison", "ok"}
	if len(handled) != len(want) {
		t.Fatalf("handled %v, want %v", handled, want)
	}
	for i := range want {
		if handled[i] != want[i] {
			t.Fatalf("handled %v, want %v", handled, want)
		}
	}
	// "ok" stopped the consumer: shutdown leaves it uncommitted (redelivered).
	if len(r.committed) != 3 || r.committed[0] != 0 || r.committed[1] != 1 || r.committed[2] != 2 {
		t.Fatalf("committed offsets %v, want [0 1 2]", r.committed)
	}
	if len(dlq.got) != 2 {
		t.Fatalf("dead-lettered %d messages, want 2 (poison + malformed)", len(dlq.got))
	}
}

func TestRunBatch_BatchesAndIsolatesPoison(t *testing.T) {
	r := &fakeReader{msgs: []kafka.Message{
		msg(t, 0, "a"), msg(t, 1, "b"), msg(t, 2, "poison"), msg(t, 3, "c"), msg(t, 4, "stop"),
	}}
	dlq := &fakeWriter{}
	c := &Consumer{reader: r, dlq: dlq, group: "g", logger: zap.NewNop(), backoff: func(int) time.Duration { return 0 }}

	ctx, cancel := context.WithCancel(context.Background())
	var calls [][]string
	_ = c.RunBatch(ctx, 3, 10*time.Millisecond, func(_ context.Context, envs []events.Envelope) error {
		var ids []string
		for _, e := range envs {
			ids = append(ids, e.ID)
		}
		calls = append(calls, ids)
		for _, id := range ids {
			if id == "poison" {
				return Permanent(errors.New("bad"))
			}
			if id == "stop" {
				cancel()
			}
		}
		return nil
	})

	// [a b poison] fails as a batch, is split into a, b, poison; then [c stop].
	want := [][]string{{"a", "b", "poison"}, {"a"}, {"b"}, {"poison"}, {"c", "stop"}}
	if fmt.Sprint(calls) != fmt.Sprint(want) {
		t.Fatalf("handler calls %v, want %v", calls, want)
	}
	if len(dlq.got) != 1 {
		t.Fatalf("dead-lettered %d, want only the poison event", len(dlq.got))
	}
	if fmt.Sprint(r.committed) != "[0 1 2]" {
		t.Fatalf("committed %v, want [0 1 2] (the stopped batch is redelivered)", r.committed)
	}
}
