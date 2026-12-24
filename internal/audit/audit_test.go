package audit

import (
	"context"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"
	"go.uber.org/zap"

	migrations "github.com/mrqwer/gateway-mesh/migrations/audit"
	"github.com/mrqwer/gateway-mesh/pkg/db"
	"github.com/mrqwer/gateway-mesh/pkg/events"
	auditpb "github.com/mrqwer/gateway-mesh/proto/audit"
)

// Needs a Postgres superuser URL (it disables the append-only trigger to
// simulate tampering), e.g. TEST_POSTGRES_URL=postgres://postgres:password@localhost:5432
func TestChain_DetectsTampering(t *testing.T) {
	base := os.Getenv("TEST_POSTGRES_URL")
	if base == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	name := "audit_test_" + uuid.NewString()[:8]
	url := base + "/" + name + "?sslmode=disable"
	ctx := context.Background()
	t.Cleanup(func() {
		if admin, err := pgx.Connect(ctx, base+"/postgres?sslmode=disable"); err == nil {
			_, _ = admin.Exec(ctx, "DROP DATABASE IF EXISTS "+name+" WITH (FORCE)")
			_ = admin.Close(ctx)
		}
	})
	if err := db.EnsureDatabase(ctx, url); err != nil {
		t.Fatal(err)
	}
	if err := db.Migrate(url, migrations.FS); err != nil {
		t.Fatal(err)
	}
	pool, err := db.Connect(ctx, url, 4)
	if err != nil {
		t.Fatal(err)
	}
	defer pool.Close()
	l := New(pool, zap.NewNop())

	for i := 0; i < 3; i++ {
		env, _ := events.New(uuid.NewString(), events.TypeWalletTxCompleted, "wallet-service", "w1", "", map[string]int{"amount_cents": 100 * (i + 1)})
		if err := l.HandleEvent(ctx, env); err != nil {
			t.Fatal(err)
		}
		if err := l.HandleEvent(ctx, env); err != nil { // redelivery
			t.Fatal(err)
		}
	}

	// Batched appends extend the same chain: 50 new events plus redelivered
	// ones (already logged, and twice within the batch) -> 50 rows, valid.
	var batch []events.Envelope
	for i := 0; i < 50; i++ {
		env, _ := events.New(uuid.NewString(), events.TypeWalletTxCompleted, "wallet-service", "w2", "", map[string]int{"i": i})
		batch = append(batch, env)
		if i%10 == 0 {
			batch = append(batch, env)
		}
	}
	first, _ := events.New(uuid.NewString(), events.TypeUserRegistered, "user-service", "u1", "", map[string]int{})
	if err := l.HandleEvent(ctx, first); err != nil {
		t.Fatal(err)
	}
	batch = append([]events.Envelope{first}, batch...)
	if err := l.HandleBatch(ctx, batch); err != nil {
		t.Fatal(err)
	}
	if err := l.HandleBatch(ctx, batch); err != nil { // whole batch redelivered
		t.Fatal(err)
	}
	v, err := l.Verify(ctx, &auditpb.VerifyRequest{})
	if err != nil || !v.Ok || v.Checked != 3+1+50 {
		t.Fatalf("after batches: %+v, %v (want ok, 54 records)", v, err)
	}

	v, err = l.Verify(ctx, &auditpb.VerifyRequest{})
	if err != nil || !v.Ok || v.Checked != 54 {
		t.Fatalf("intact chain: %+v, %v (want ok, 3 records - duplicates skipped)", v, err)
	}

	// seq has gaps (redeliveries consume sequence values): find the 2nd record.
	var second int64
	if err := pool.QueryRow(ctx, `SELECT seq FROM audit_log ORDER BY seq OFFSET 1 LIMIT 1`).Scan(&second); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE audit_log SET record = replace(record, '200', '999') WHERE seq = $1`, second); err == nil {
		t.Fatal("UPDATE allowed on append-only audit_log")
	}

	// A superuser can bypass the trigger; the chain must still catch it.
	if _, err := pool.Exec(ctx, `ALTER TABLE audit_log DISABLE TRIGGER audit_log_append_only`); err != nil {
		t.Fatal(err)
	}
	if _, err := pool.Exec(ctx, `UPDATE audit_log SET record = replace(record, '200', '999') WHERE seq = $1`, second); err != nil {
		t.Fatal(err)
	}
	v, err = l.Verify(ctx, &auditpb.VerifyRequest{})
	if err != nil || v.Ok || v.BrokenAtSeq != second {
		t.Fatalf("tampered chain: %+v, %v (want broken at seq %d)", v, err, second)
	}
}
