package repository

import (
	"context"
	"errors"
	"os"
	"testing"

	"github.com/google/uuid"
	"github.com/jackc/pgx/v5"

	migrations "github.com/mrqwer/gateway-mesh/migrations/wallet"
	"github.com/mrqwer/gateway-mesh/pkg/db"
)

// TEST_POSTGRES_URL=postgres://postgres:password@localhost:5432 (superuser)
func TestIdempotencyKeyCannotBeReplayedAsAnotherOperation(t *testing.T) {
	base := os.Getenv("TEST_POSTGRES_URL")
	if base == "" {
		t.Skip("TEST_POSTGRES_URL not set")
	}
	ctx := context.Background()
	name := "wallet_test_" + uuid.NewString()[:8]
	url := base + "/" + name + "?sslmode=disable"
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
	r := NewWalletRepository(pool)

	user := uuid.NewString()
	usd, err := r.Create(ctx, user, "USD")
	if err != nil {
		t.Fatal(err)
	}
	kzt, err := r.Create(ctx, user, "KZT")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Deposit(ctx, usd.ID, 5000, "seed"); err != nil {
		t.Fatal(err)
	}

	// Someone else's 1-cent withdraw under the key fx-service will use.
	first, err := r.Withdraw(ctx, usd.ID, 1, "fx:q1")
	if err != nil {
		t.Fatal(err)
	}
	if _, err := r.Exchange(ctx, usd.ID, kzt.ID, user, "USD", "KZT", 1000, 467650, "fx:q1"); !errors.Is(err, ErrIdempotencyReuse) {
		t.Fatalf("exchange replayed onto a withdraw: err = %v, want ErrIdempotencyReuse", err)
	}
	if _, err := r.Withdraw(ctx, usd.ID, 2, "fx:q1"); !errors.Is(err, ErrIdempotencyReuse) {
		t.Fatalf("same key, other amount: err = %v, want ErrIdempotencyReuse", err)
	}
	again, err := r.Withdraw(ctx, usd.ID, 1, "fx:q1")
	if err != nil || again.ID != first.ID {
		t.Fatalf("genuine replay = %v, %v; want the original transaction %s", again.ID, err, first.ID)
	}
	if _, err := r.Transfer(ctx, usd.ID, kzt.ID, 100, "t1"); !errors.Is(err, ErrCurrencyMismatch) {
		t.Fatalf("cross-currency transfer: err = %v, want ErrCurrencyMismatch", err)
	}
	w, _ := r.GetByID(ctx, usd.ID)
	if w.BalanceCents != 4999 {
		t.Fatalf("balance %d, want 4999 (only the one real withdraw)", w.BalanceCents)
	}

	// Concurrent requests with one key: every caller gets the same
	// transaction, none an error, and the money moves once.
	const n = 8
	ids, errs := make(chan string, n), make(chan error, n)
	for i := 0; i < n; i++ {
		go func() {
			tx, err := r.Deposit(ctx, kzt.ID, 300, "concurrent")
			ids <- tx.ID
			errs <- err
		}()
	}
	seen := map[string]bool{}
	for i := 0; i < n; i++ {
		if err := <-errs; err != nil {
			t.Fatalf("concurrent replay failed: %v", err)
		}
		seen[<-ids] = true
	}
	if k, _ := r.GetByID(ctx, kzt.ID); len(seen) != 1 || k.BalanceCents != 300 {
		t.Fatalf("%d distinct transactions, balance %d; want 1 and 300", len(seen), k.BalanceCents)
	}
}
